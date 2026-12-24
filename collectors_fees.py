#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse P2-A 毛利实账采集器（Product Fees API v0 - feesEstimate）
- SKU + 售价来源：本地 /opt/opspulse/data/pricing 与 /opt/opspulse/data/catalog 最新一天 JSONL
  （pricing 优先；取不到售价的 SKU 跳过并计数；两目录都空 => 如实报告，不编造）
- 每批 <=20 件，POST /products/fees/v0/feesEstimate（auth.sp_post, env="na"）
- 限流 0.5 rps / burst 1：批间 sleep >=3s；429 由 auth 按 Retry-After 退避；
  单批失败整批重试 <=3 次后跳过并记录
- 落盘：/opt/opspulse/data/fees/<YYYYMMDD>/<ts>.jsonl
只读调用 SP-API；不修改任何现有采集/同步脚本。
"""
import json
import os
import sys
import time
import datetime

import auth

MARKETPLACE_US = "ATVPDKIKX0DER"
CURRENCY = "USD"
DATA_ROOT = "/opt/opspulse/data"
FEES_DIR = os.path.join(DATA_ROOT, "fees")
BATCH_SIZE = 20
BATCH_SLEEP = 3.0          # 批间间隔（>=3s，满足 0.5 rps / burst 1）
BATCH_MAX_RETRY = 3        # 单批整批重试上限
BATCH_RETRY_BACKOFF = 10   # 整批重试基础退避（秒）


def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _to_float(v):
    try:
        if v in (None, "", "None"):
            return None
        return float(v)
    except (TypeError, ValueError):
        return None


def _latest_day_files(api):
    """返回指定数据目录最新一天目录下排序后的全部 jsonl 路径；目录不存在/为空返回 []。"""
    base = os.path.join(DATA_ROOT, api)
    if not os.path.isdir(base):
        return []
    days = sorted(d for d in os.listdir(base) if os.path.isdir(os.path.join(base, d)))
    for day in reversed(days):  # 从最新一天往前找，直到找到非空目录
        ddir = os.path.join(base, day)
        files = sorted(
            os.path.join(ddir, f) for f in os.listdir(ddir)
            if f.endswith(".jsonl") and os.path.isfile(os.path.join(ddir, f))
        )
        if files:
            return files
    return []


def load_sku_price_map():
    """
    汇总 pricing + catalog 最新一天 JSONL，得到 {sku: {"asin":..., "price": float}}。
    pricing 优先：先放 catalog，再用 pricing 覆盖价格与 ASIN。
    返回 (sku_map, stats)。
    """
    sku_map = {}

    def _feed(paths, price_fields, source):
        n_records = 0
        for fp in paths:
            with open(fp, encoding="utf-8") as f:
                for ln in f:
                    ln = ln.strip()
                    if not ln:
                        continue
                    try:
                        rec = json.loads(ln)
                    except json.JSONDecodeError:
                        continue
                    sku = (rec.get("sku") or "").strip()
                    if not sku:
                        continue
                    n_records += 1
                    price = None
                    for pf in price_fields:
                        price = _to_float(rec.get(pf))
                        if price is not None:
                            break
                    asin = (rec.get("asin") or "").strip()
                    entry = sku_map.get(sku)
                    if entry is None:
                        sku_map[sku] = {"asin": asin, "price": price}
                    else:
                        if price is not None:
                            entry["price"] = price
                        if asin and not entry["asin"]:
                            entry["asin"] = asin
        return n_records

    catalog_files = _latest_day_files("catalog")
    pricing_files = _latest_day_files("pricing")
    n_catalog = _feed(catalog_files, ["price"], "catalog")
    n_pricing = _feed(pricing_files, ["price", "buybox_price", "list_price"], "pricing")

    stats = {
        "catalog_files": len(catalog_files),
        "pricing_files": len(pricing_files),
        "catalog_records": n_catalog,
        "pricing_records": n_pricing,
    }
    return sku_map, stats


def build_batch_payload(sku_entries):
    """官方模型：根为 FeesEstimateByIdRequest[] 裸数组；价格嵌套在 FeesEstimateRequest 内。
    IdType=SellerSKU（官方枚举，非 "SKU"）。"""
    reqs = []
    for sku, info in sku_entries:
        reqs.append({
            "IdType": "SellerSKU",
            "IdValue": sku,
            "FeesEstimateRequest": {
                "MarketplaceId": MARKETPLACE_US,
                "IsAmazonFulfilled": True,
                "PriceToEstimateFees": {
                    "ListingPrice": {
                        "CurrencyCode": CURRENCY,
                        "Amount": round(float(info["price"]), 2),
                    }
                },
                "Identifier": sku,
            },
        })
    return reqs


def _money(amount_obj):
    if not isinstance(amount_obj, dict):
        return None, None
    amt = _to_float(amount_obj.get("Amount"))
    return amt, amount_obj.get("CurrencyCode")


def classify_fee(fee_type):
    t = (fee_type or "").lower()
    if "referral" in t:
        return "commission"
    # 官方文本可能是 "FBAFees"（缩写）或 "Fulfillment Fee"，两者都归 FBA 配送费
    if "fulfillment" in t or "fba" in t:
        return "fba_fee"
    if "shipping" in t:
        return "shipping_fee"
    return "other_fee"


def parse_fee_result(result, sku_map):
    """解析单个 FeesEstimateResult；返回 (record, error_note)。失败返回 (None, note)。"""
    ident = result.get("FeesEstimateIdentifier") or {}
    sku = ident.get("SellerInputIdentifier") or result.get("SellerInputIdentifier") or ""
    status = result.get("Status")
    if status != "Success":
        err = result.get("Error") or {}
        return None, "Status=%s sku=%s error=%s" % (status, sku, json.dumps(err, ensure_ascii=False)[:200])

    fees = result.get("FeesEstimate") or {}
    total_amt, total_ccy = _money(fees.get("TotalFeesEstimate"))
    buckets = {"commission": 0.0, "fba_fee": 0.0, "shipping_fee": 0.0, "other_fee": 0.0}
    used_ccy = total_ccy or CURRENCY
    detail_list = fees.get("FeeDetailList") or []
    for detail in detail_list:
        if not isinstance(detail, dict):
            continue
        fee_type = detail.get("FeeType") or ""
        final_amt, ccy = _money(detail.get("FinalFee"))
        if final_amt is None:
            final_amt, ccy = _money(detail.get("FeeAmount"))
        if final_amt is None:
            continue
        if ccy:
            used_ccy = ccy
        buckets[classify_fee(fee_type)] += final_amt

    info = sku_map.get(sku, {})
    record = {
        "asin": info.get("asin") or "",
        "sku": sku,
        "marketplace_id": MARKETPLACE_US,
        "item_price": _to_float(info.get("price")),
        "commission": round(buckets["commission"], 2),
        "fba_fee": round(buckets["fba_fee"], 2),
        "shipping_fee": round(buckets["shipping_fee"], 2),
        "other_fee": round(buckets["other_fee"], 2),
        "total_fees": round(total_amt, 2) if total_amt is not None else None,
        "currency": used_ccy,
        "fetched_at": _now_iso(),
        "data": result,
    }
    return record, None


def append_records(records):
    os.makedirs(FEES_DIR, exist_ok=True)
    day_dir = os.path.join(FEES_DIR, _today())
    os.makedirs(day_dir, exist_ok=True)
    path = os.path.join(day_dir, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


def main():
    sku_map, stats = load_sku_price_map()
    print("[INFO] 源数据统计: %s" % json.dumps(stats, ensure_ascii=False))

    if not sku_map:
        print("[SKIP] 无源数据（pricing/catalog 均为空），本次采集跳过，不编造数据。")
        return 0

    # 过滤：必须有正售价
    eligible = []
    skipped_no_price = 0
    for sku, info in sku_map.items():
        price = _to_float(info.get("price"))
        if price is None or price <= 0:
            skipped_no_price += 1
            continue
        info["price"] = price
        eligible.append((sku, info))

    print("[INFO] 候选 SKU=%d；无有效售价跳过=%d" % (len(eligible), skipped_no_price))
    if not eligible:
        print("[SKIP] 没有带有效售价的 SKU，本次采集跳过。")
        return 0

    all_records = []
    n_success = 0
    n_failed_items = 0
    n_failed_batches = 0
    batches = [eligible[i:i + BATCH_SIZE] for i in range(0, len(eligible), BATCH_SIZE)]
    print("[INFO] 共 %d 批（每批 <=%d）" % (len(batches), BATCH_SIZE))

    for idx, batch in enumerate(batches, start=1):
        payload = build_batch_payload(batch)
        body_text = None
        attempts = 0
        ok = False
        while attempts < BATCH_MAX_RETRY:
            attempts += 1
            try:
                st, body_text = auth.sp_post(
                    "/products/fees/v0/feesEstimate", env="na", payload=payload)
            except Exception as e:
                print("[WARN] 批次 %d 第 %d 次调用异常: %s" % (idx, attempts, str(e)[:300]))
                time.sleep(BATCH_RETRY_BACKOFF * attempts)
                continue
            if st != 200:
                print("[WARN] 批次 %d HTTP %s（第 %d 次）: %s" % (idx, st, attempts, (body_text or "")[:300]))
                # 429 已由 auth 内部退避；这里整批再退避后重试
                time.sleep(BATCH_RETRY_BACKOFF * attempts)
                continue
            ok = True
            break

        if not ok:
            n_failed_batches += 1
            print("[ERROR] 批次 %d 重试 %d 次后仍失败，整批跳过（%d 件）。" % (idx, BATCH_MAX_RETRY, len(batch)))
            # 批间仍需休眠，避免积压
            if idx < len(batches):
                time.sleep(BATCH_SLEEP)
            continue

        try:
            data = json.loads(body_text)
        except json.JSONDecodeError as e:
            n_failed_batches += 1
            print("[ERROR] 批次 %d 响应解析失败: %s；整批跳过。" % (idx, e))
            if idx < len(batches):
                time.sleep(BATCH_SLEEP)
            continue

        # 官方响应为裸数组 []FeesEstimateResult；兼容旧 payload 包裹形态
        if isinstance(data, list):
            results = data
        else:
            results = (data.get("payload") or {}).get("FeesEstimateResult") or data.get("FeesEstimateResult") or []
        for result in results:
            record, note = parse_fee_result(result, sku_map)
            if record is None:
                n_failed_items += 1
                print("[WARN] 单项失败: %s" % note)
                continue
            all_records.append(record)
            n_success += 1

        print("[INFO] 批次 %d/%d 完成，累计成功=%d，失败项=%d" % (idx, len(batches), n_success, n_failed_items))
        if idx < len(batches):
            time.sleep(BATCH_SLEEP)  # 批间 >=3s

    if all_records:
        path, n = append_records(all_records)
        print("[OK] 落盘 %s（%d 行）" % (path, n))
    else:
        print("[WARN] 没有可落盘的成功记录。")

    print("[SUMMARY] 成功=%d 单项失败=%d 失败批次=%d 无售价跳过=%d 源目录(pricing/catalog)=%d/%d"
          % (n_success, n_failed_items, n_failed_batches, skipped_no_price,
             stats["pricing_files"], stats["catalog_files"]))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        import traceback
        traceback.print_exc()
        sys.exit(1)
