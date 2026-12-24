#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse P2-B 促销采集器（Promotions API 2025-12-01）
- GET /promotions/2025-12-01/promotions（auth.sp_get, env="na"）
  参数 marketplaceIds=ATVPDKIKX0DER&locale=en_US&statuses=RUNNING,UPCOMING,PROCESSING
- 分页 token 翻页；限流 0.1 rps：两次请求之间 sleep >=12s
- 403（缺 Pricing / Product Listing 角色）或 404：如实记录响应，链路降级为
  「空表 + 说明文档」，绝不编造促销数据
- 落盘：/opt/opspulse/data/promos/<YYYYMMDD>/<ts>.jsonl
"""
import json
import os
import sys
import time
import urllib.parse
import traceback

import auth

MARKETPLACE_US = "ATVPDKIKX0DER"
DATA_ROOT = "/opt/opspulse/data"
PROMO_DIR = os.path.join(DATA_ROOT, "promos")
STATUSES = ["RUNNING", "UPCOMING", "PROCESSING"]
PAGE_SLEEP = 12.0          # 两次请求间 >=12s（0.1 rps）
MAX_RETRY = 3              # 非 403/404 的其他错误整轮重试上限
RETRY_BACKOFF = 15


def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _num(v):
    try:
        if v in (None, "", "None"):
            return None
        return float(v)
    except (TypeError, ValueError):
        return None


def _extract_budget_amount(budget):
    """从 budget 结构防御性提取预算金额（USD 数值）。"""
    if not isinstance(budget, dict):
        return None
    # 形态 1: budget.amount = {"currencyCode","amount"}
    inner = budget.get("amount")
    if isinstance(inner, dict):
        v = _num(inner.get("amount"))
        if v is None:
            v = _num(inner.get("Amount"))
        return v
    # 形态 2: budget 直接带 amount / Amount
    for key in ("amount", "Amount", "budgetAmount"):
        v = _num(budget.get(key))
        if v is not None:
            return v
    # 形态 3: budget.amountAmount
    v = _num(budget.get("amountAmount"))
    return v


def parse_promotion(p):
    schedule = p.get("schedule") or {}
    if not isinstance(schedule, dict):
        schedule = {}
    revision = p.get("latestRevision") or {}
    if not isinstance(revision, dict):
        revision = {}
    last_updated = (
        p.get("lastUpdatedDate")
        or revision.get("lastModifiedDate")
        or revision.get("lastUpdatedDate")
    )
    record = {
        "promotion_id": p.get("promotionId"),
        "tracking_id": p.get("trackingId"),
        "marketplace_id": p.get("marketplaceId") or MARKETPLACE_US,
        "status": p.get("status"),
        "promotion_type": p.get("promotionType"),
        "coupon_type": p.get("couponType"),
        "title": p.get("promotionTitle"),
        "start_date": schedule.get("startDate"),
        "end_date": schedule.get("endDate"),
        "budget_amount": _extract_budget_amount(p.get("budget")),
        "benefit": p.get("benefit"),
        "selection": p.get("selection"),
        "issues": p.get("issues") or [],
        "last_updated": last_updated,
        "fetched_at": _now_iso(),
        "data": p,
    }
    return record


def write_degradation_note(status, body, reason):
    os.makedirs(PROMO_DIR, exist_ok=True)
    note_path = os.path.join(PROMO_DIR, "DEGRADED.md")
    snippet = (body or "")[:1500]
    content = (
        "# OpsPulse 促销链路降级说明\n\n"
        "- 记录时间（UTC）: %s\n"
        "- 接口: GET https://sellingpartnerapi-na.amazon.com/promotions/2025-12-01/promotions\n"
        "- HTTP 状态: %s\n"
        "- 降级原因: %s\n\n"
        "## 响应原文摘录\n\n```\n%s\n```\n\n"
        "## 处置\n"
        "本次未写入任何促销记录（不编造数据）；ops_promos 保持空表。\n"
        "排查方向：检查 LWA 应用是否已获得 Pricing 或 Product Listing 角色授权；\n"
        "授权完成后重跑 collectors_promo.py 即可自动恢复采集。\n"
        % (_now_iso(), status, reason, snippet)
    )
    with open(note_path, "w", encoding="utf-8") as f:
        f.write(content)
    return note_path


def append_records(records):
    os.makedirs(PROMO_DIR, exist_ok=True)
    day_dir = os.path.join(PROMO_DIR, _today())
    os.makedirs(day_dir, exist_ok=True)
    path = os.path.join(day_dir, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


def fetch_all():
    """分页拉取全部促销；返回 (records, degraded, status, body_snippet)。"""
    records = []
    next_token = None
    page = 0
    status = None
    body_text = None

    while True:
        page += 1
        params = {
            "marketplaceIds": MARKETPLACE_US,
            "locale": "en_US",
            "statuses": ",".join(STATUSES),
        }
        if next_token:
            params["paginationToken"] = next_token
        path = "/promotions/2025-12-01/promotions?" + urllib.parse.urlencode(params)

        attempts = 0
        ok = False
        while attempts < MAX_RETRY:
            attempts += 1
            try:
                status, body_text = auth.sp_get(path, env="na")
            except Exception as e:
                print("[WARN] 第 %d 页第 %d 次调用异常: %s" % (page, attempts, str(e)[:300]))
                time.sleep(RETRY_BACKOFF * attempts)
                continue

            if status in (403, 404):
                # 权限缺失 / 接口不可用：按契约降级，不重试、不编造
                return records, True, status, body_text or ""

            if status != 200:
                print("[WARN] 第 %d 页 HTTP %s（第 %d 次）: %s" % (page, status, attempts, (body_text or "")[:300]))
                time.sleep(RETRY_BACKOFF * attempts)
                continue
            ok = True
            break

        if not ok:
            print("[ERROR] 第 %d 页重试 %d 次后仍失败，本轮终止（已获取 %d 条）。" % (page, MAX_RETRY, len(records)))
            return records, False, status, body_text or ""

        try:
            data = json.loads(body_text)
        except json.JSONDecodeError as e:
            print("[ERROR] 第 %d 页响应解析失败: %s" % (page, e))
            return records, False, status, body_text or ""

        promotions = data.get("promotions") or data.get("items") or []
        if not isinstance(promotions, list):
            promotions = []
        for p in promotions:
            if isinstance(p, dict):
                records.append(parse_promotion(p))
        print("[INFO] 第 %d 页拉取 %d 条，累计 %d 条" % (page, len(promotions), len(records)))

        # 兼容两种分页响应结构
        pagination = data.get("pagination") or {}
        next_token = None
        if isinstance(pagination, dict):
            next_token = pagination.get("nextToken")
        if not next_token:
            next_token = data.get("nextToken") or data.get("paginationToken")

        if not next_token:
            break
        time.sleep(PAGE_SLEEP)  # 翻页前 >=12s

    return records, False, status, body_text or ""


def main():
    records, degraded, status, body = fetch_all()

    if degraded:
        reason = {
            403: "SP-API 角色缺失：LWA 应用未获得 Pricing 或 Product Listing 权限，Promotions API 拒绝访问（403）。",
            404: "Promotions API 路径不可用（404），接口未对当前账户开放或路径已变更。",
        }.get(status, "Promotions API 不可用。")
        note = write_degradation_note(status, body, reason)
        print("[DEGRADED] HTTP %s -> 链路降级为空表 + 说明文档: %s" % (status, note))
        print("[DEGRADED] 响应摘录: %s" % (body or "")[:500])
        return 0

    if records:
        path, n = append_records(records)
        print("[OK] 落盘 %s（%d 条促销）" % (path, n))
    else:
        print("[INFO] API 正常返回，但当前无 RUNNING/UPCOMING/PROCESSING 状态促销（0 条，属真实结果）。")

    print("[SUMMARY] 促销记录=%d" % len(records))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        traceback.print_exc()
        sys.exit(1)
