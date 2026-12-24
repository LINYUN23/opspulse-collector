#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
P4-B Listing 状态采集器（契约 §8）
================================================================================
链路：SP-API Listings Items 2021-08-01 searchListingsItems（全量搜索，不传 SKU）
      GET /listings/2021-08-01/items/{sellerId}?marketplaceIds=ATVPDKIKX0DER
          &includedData=summaries,issues&pageSize=20
      全部走 auth.py 的 sp_get（SigV4 + LWA，env="na"）。

【口径说明 —— 契约 §8.1】
  SP-API 无官方 Listing 质量评分/看板接口；本采集器用 summaries.status + issues 近似：
  - status：summaries[].status 枚举只有 BUYABLE / DISCOVERABLE（字符串数组，可空），
    多个状态逗号连接；不存在 ACTIVE/INACTIVE/SUPPRESSED 状态值。
  - suppressed 判定：issues[].enforcements[].actions[].action 命中
    SEARCH_SUPPRESSED / LISTING_SUPPRESSED / ATTRIBUTE_SUPPRESSED（含 SUPPRESSED 字样）。
  - issue_error_count / issue_warning_count 按 severity=ERROR / WARNING 计数（INFO 不计）。
  - App 展示时不得声称这是官方质量分。

【sellerId 来源 —— 契约 §8.1】
  1. 优先读 .env 的 SELLER_ID；
  2. 为空则尝试 GET /sellers/v1/marketplaceParticipations 响应中提取 sellerId/merchantId
     （实测该响应仅含 marketplace / storeName / participation，不返回 sellerId，2026-10-29 已验证）；
  3. 仍取不到：跳过采集并打印提示，不编造 sellerId。
  sellerId = Seller Central「设置 → 账户信息 → Merchant Token」（12 位），填入 .env 后即可运行。

【限流与上限】searchListingsItems 5 rps / burst 5；pageSize ≤ 20；单轮上限 1000 条
  （50 页）；超出需分轮按 lastUpdatedAfter 增量（本轮先到 1000 上限并记录日志）。
落盘目录：/opt/opspulse/data/listing_status/<YYYYMMDD>/<ts>.jsonl
================================================================================
"""
import json
import os
import sys
import time
import traceback
import urllib.parse

import auth

MARKETPLACE_US = "ATVPDKIKX0DER"
DATA_ROOT = "/opt/opspulse/data"
API_DIR = "listing_status"
MAX_ITEMS_PER_ROUND = 1000
PAGE_SIZE = 20
PAGE_SLEEP = 0.3  # 5 rps 限流留余量

ENV_PATH = "/opt/opspulse/collector/.env"


def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _append(records):
    d = os.path.join(DATA_ROOT, API_DIR, _today())
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


def load_env_file():
    env = {}
    if os.path.exists(ENV_PATH):
        with open(ENV_PATH, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def probe_seller_id_from_marketplace():
    """尝试从 marketplaceParticipations 响应递归提取 sellerId/merchantId（实测无此字段）。"""
    try:
        st, body = auth.sp_get("/sellers/v1/marketplaceParticipations", env="na")
        if st != 200:
            print("[WARN] marketplaceParticipations HTTP %s，无法自动取 sellerId" % st)
            return None
        data = json.loads(body)
        payload = data.get("payload")
        found = []

        def walk(node):
            if isinstance(node, dict):
                for k, v in node.items():
                    kl = k.lower()
                    if ("seller" in kl or "merchant" in kl) and "id" in kl and not isinstance(v, (dict, list)):
                        found.append(str(v))
                    walk(v)
            elif isinstance(node, list):
                for v in node:
                    walk(v)

        walk(payload)
        return found[0] if found else None
    except Exception as e:
        print("[WARN] 自动探测 sellerId 失败: %s" % e)
        return None


def collect_local_sku_set():
    """扫描 pricing / catalog 最新 JSONL 去重 SKU，仅用于对照日志（searchListingsItems 全量搜索，不传 SKU）。"""
    skus = set()
    for api in ("pricing", "catalog"):
        base = os.path.join(DATA_ROOT, api)
        if not os.path.isdir(base):
            continue
        days = sorted(os.listdir(base))
        for d in reversed(days):
            ddir = os.path.join(base, d)
            if not os.path.isdir(ddir):
                continue
            for fname in sorted(os.listdir(ddir), reverse=True):
                fp = os.path.join(ddir, fname)
                if not fname.endswith(".jsonl"):
                    continue
                try:
                    with open(fp, encoding="utf-8") as f:
                        for ln in f:
                            ln = ln.strip()
                            if not ln:
                                continue
                            try:
                                r = json.loads(ln)
                            except Exception:
                                continue
                            sku = r.get("sku") or ""
                            if sku:
                                skus.add(sku)
                except Exception:
                    continue
            if skus:
                break
    return skus


SUPPRESSED_ACTIONS = ("SEARCH_SUPPRESSED", "LISTING_SUPPRESSED", "ATTRIBUTE_SUPPRESSED")


def parse_item(item):
    """解析单个 listing：status / issues 计数 / suppressed 判定 / suppressed_reason。"""
    sku = item.get("sku") or ""
    summaries = item.get("summaries") or []
    summary = summaries[0] if summaries else {}
    status_list = summary.get("status") or []
    status = ",".join(status_list) if isinstance(status_list, list) else str(status_list)
    asin = summary.get("asin") or ""

    issues = item.get("issues") or []
    err_count = 0
    warn_count = 0
    is_suppressed = False
    suppressed_reason = ""

    for issue in issues:
        if not isinstance(issue, dict):
            continue
        severity = (issue.get("severity") or "").upper()
        if severity == "ERROR":
            err_count += 1
        elif severity == "WARNING":
            warn_count += 1
        # suppressed 判定：enforcements[].actions[].action 命中 SUPPRESSED 系列
        # （SEARCH_SUPPRESSED / LISTING_SUPPRESSED / ATTRIBUTE_SUPPRESSED）；兼容 enforcement 为 dict 或 list。
        # 注意：必须全量遍历所有 issue 完成计数，不能因命中 suppressed 提前跳出循环。
        enforcements = issue.get("enforcements") or []
        if isinstance(enforcements, dict):
            enforcements = [enforcements]
        for enforcement in enforcements:
            if not isinstance(enforcement, dict):
                continue
            actions = enforcement.get("actions") or []
            if isinstance(actions, dict):
                actions = [actions]
            for action in actions:
                if not isinstance(action, dict):
                    continue
                act = action.get("action") or ""
                if "SUPPRESSED" in act:
                    is_suppressed = True
                    if not suppressed_reason:
                        msg = (issue.get("message") or "").strip()
                        suppressed_reason = msg[:200]

    return {
        "sku": sku,
        "asin": asin,
        "status": status,
        "is_suppressed": is_suppressed,
        "suppressed_reason": suppressed_reason,
        "issue_error_count": err_count,
        "issue_warning_count": warn_count,
        "checked_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "raw": item,
    }


def pull_listings(seller_id):
    """searchListingsItems 全量分页。
    响应结构（扁平，无 payload 包装）：
      {numberOfResults, pagination:{nextToken}, items:[{sku, summaries, issues, ...}]}
    翻页参数为 pageToken（不是 nextToken）；token 取自 pagination.nextToken。
    """
    records = []
    next_token = None
    page = 0
    while True:
        page += 1
        path = ("/listings/2021-08-01/items/%s?marketplaceIds=%s&includedData=summaries,issues&pageSize=%d"
                % (urllib.parse.quote(seller_id, safe=""), MARKETPLACE_US, PAGE_SIZE))
        if next_token:
            path += "&pageToken=%s" % urllib.parse.quote(next_token, safe="")
        st, body = auth.sp_get(path, env="na")
        if st != 200:
            raise RuntimeError("searchListingsItems HTTP %s: %s" % (st, body[:300]))
        data = json.loads(body)
        payload = data.get("payload") if isinstance(data.get("payload"), dict) else data
        items = payload.get("items") or []
        pagination = payload.get("pagination") or {}
        for item in items:
            records.append(parse_item(item))
        next_token = pagination.get("nextToken")
        print("[PAGE] 第 %d 页，本页 %d 条，累计 %d 条" % (page, len(items), len(records)))
        if not next_token:
            break
        if len(records) >= MAX_ITEMS_PER_ROUND:
            print("[WARN] 达到单轮上限 %d 条，停止翻页；超出部分需分轮按 lastUpdatedAfter 增量拉取"
                  % MAX_ITEMS_PER_ROUND)
            break
        time.sleep(PAGE_SLEEP)
    return records


def main():
    env = load_env_file()
    seller_id = (env.get("SELLER_ID") or os.environ.get("SELLER_ID") or "").strip()

    if not seller_id:
        seller_id = probe_seller_id_from_marketplace()

    if not seller_id:
        print("[SKIP] 未配置 SELLER_ID，且 marketplaceParticipations 响应不含 sellerId/merchantId。")
        print("[SKIP] 请在 /opt/opspulse/collector/.env 追加：SELLER_ID=<12 位卖家 ID>")
        print("[SKIP] 获取路径：Seller Central → 设置 → 账户信息 → Merchant Token（或 SP-API 授权页可见）。")
        print("[SKIP] 本次跳过 Listing 状态采集，不编造 sellerId。")
        return 0

    print("[INFO] sellerId=%s，开始 searchListingsItems 全量快照" % seller_id)
    local_skus = collect_local_sku_set()
    print("[INFO] 本地 pricing/catalog 对照 SKU 数：%d" % len(local_skus))

    records = pull_listings(seller_id)
    if not records:
        print("[WARN] 未拉取到任何 listing，本次不落盘。")
        return 0
    path, n = _append(records)
    suppressed = sum(1 for r in records if r["is_suppressed"])
    print("[OK] Listing 状态 %d 条（其中 suppressed %d 条）-> %s" % (n, suppressed, path))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        traceback.print_exc()
        sys.exit(1)
