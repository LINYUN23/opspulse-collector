#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 货件采集器（新版 Fulfillment Inbound 2024-03-20 + v0 items）

数据来源（混合）：
- 新版 2024-03-20（应用有权限的端点）：
  GET /inbound/fba/2024-03-20/inboundPlans                 全量列举 plan（status 三态分别拉）
  GET /inbound/fba/2024-03-20/inboundPlans/{planId}        取 shipments（shipmentId/status）
  GET /inbound/fba/2024-03-20/inboundPlans/{planId}/shipments/{shipmentId}
        取详情：shipmentConfirmationId（=v0 FBA 货件号）、status、destination.warehouseId、
        name、selectedDeliveryWindow、amazonReferenceId
  （items/boxes 端点应用无权限，返回 403，故明细走 v0）
- v0（仅用于取每个 SKU 发货/接收数量）：
  GET /fba/inbound/v0/shipments/{shipmentConfirmationId}/items

全量快照式：listInboundPlans 无时间过滤参数，每次拉全部 plan 落一份完整快照。
落盘：/opt/opspulse/data/shipments/<YYYYMMDD>/<ts>.jsonl，记录注入 _store_id。
单 plan / 单 shipment / 单货件明细失败不中断整体，失败处留空并如实打印。
"""
import json
import os
import sys
import time
import traceback
import urllib.parse
from datetime import datetime, timezone

import auth
import store_creds

BASE = "/inbound/fba/2024-03-20"
V0 = "/fba/inbound/v0"
DATA_ROOT = "/opt/opspulse/data"

# 多店铺上下文
_CURRENT_STORE = 1

# plan 状态三态（plan 级）；shipment 级状态为 RECEIVING/SHIPPED/CLOSED/CANCELLED 等
PLAN_STATUSES = ("ACTIVE", "SHIPPED", "VOIDED")


def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _append(records):
    d = os.path.join(DATA_ROOT, "shipments", _today())
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            r["_store_id"] = _CURRENT_STORE
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


def _get(path):
    return auth.sp_get(path)


def list_plans(status):
    """全量列举某状态的 plan（翻页）。"""
    out, token = [], None
    while True:
        path = "%s/inboundPlans?pageSize=30&status=%s" % (BASE, status)
        if token:
            path += "&paginationToken=%s" % urllib.parse.quote(token, safe="")
        st, body = _get(path)
        if st != 200:
            raise RuntimeError("listInboundPlans(%s) HTTP %s: %s" % (status, st, body[:200]))
        d = json.loads(body)
        out.extend(d.get("inboundPlans", []))
        token = (d.get("pagination", {}) or {}).get("nextToken")
        if not token:
            break
        time.sleep(0.3)
    return out


def get_plan(plan_id):
    st, body = _get("%s/inboundPlans/%s" % (BASE, urllib.parse.quote(plan_id, safe="")))
    if st != 200:
        raise RuntimeError("getInboundPlan(%s) HTTP %s: %s" % (plan_id, st, body[:200]))
    return json.loads(body)


def get_shipment(plan_id, shipment_id):
    st, body = _get("%s/inboundPlans/%s/shipments/%s" % (
        BASE, urllib.parse.quote(plan_id, safe=""),
        urllib.parse.quote(shipment_id, safe="")))
    if st != 200:
        raise RuntimeError("getShipment(%s/%s) HTTP %s: %s" % (
            plan_id, shipment_id, st, body[:200]))
    return json.loads(body)


def get_v0_items(confirmation_id):
    """v0 取 SKU 明细，按 seller_sku 去重、页数硬上限。"""
    out, seen, token, page = [], set(), None, 0
    while True:
        page += 1
        path = "%s/shipments/%s/items" % (V0, urllib.parse.quote(confirmation_id, safe=""))
        if token:
            path += "?NextToken=%s" % urllib.parse.quote(token, safe="")
        st, body = _get(path)
        if st != 200:
            raise RuntimeError("v0 items(%s) HTTP %s: %s" % (confirmation_id, st, body[:200]))
        payload = json.loads(body).get("payload", {}) or {}
        arr = payload.get("ItemData") or payload.get("ItemDataList") or []
        new = 0
        for it in arr:
            sku = it.get("SellerSKU") or ""
            if sku and sku in seen:
                continue
            if sku:
                seen.add(sku)
                new += 1
            prep = ""
            for pd in (it.get("PrepDetailsList") or [])[:1]:
                inst = pd.get("PrepInstruction") or ""
                owner = pd.get("PrepOwner") or ""
                prep = ("%s/%s" % (inst, owner)) if inst or owner else ""
            out.append({
                "seller_sku": sku,
                "fnsku": it.get("FulfillmentNetworkSKU"),
                "quantity_shipped": it.get("QuantityShipped"),
                "quantity_received": it.get("QuantityReceived"),
                "quantity_in_case": it.get("QuantityInCase"),
                "prep": prep,
            })
        token = payload.get("NextToken")
        if not token or new == 0 or page >= 10:
            break
        time.sleep(0.3)
    return out


def collect_store():
    """单店全量快照。返回落盘记录列表。"""
    records = []
    plan_count = 0
    item_fail = 0
    for status in PLAN_STATUSES:
        try:
            plans = list_plans(status)
        except Exception as e:
            print("[WARN] 列举 %s plans 失败：%s" % (status, e))
            continue
        print("[INFO] %-7s plan %d 个" % (status, len(plans)))
        for plan in plans:
            plan_count += 1
            plan_id = plan.get("inboundPlanId")
            created = plan.get("createdAt")
            updated = plan.get("lastUpdatedAt")
            # 取 plan 下 shipments
            try:
                plan_detail = get_plan(plan_id)
                shipments = plan_detail.get("shipments", []) or []
            except Exception as e:
                print("[WARN] plan %s getInboundPlan 失败：%s" % (plan_id, e))
                shipments = []
            time.sleep(0.3)

            if not shipments:
                # 无 shipment 的 plan 也落一条占位，避免漏计
                records.append(_build_record(plan, None, None, []))
                continue

            for s in shipments:
                shipment_id = s.get("shipmentId")
                try:
                    shp = get_shipment(plan_id, shipment_id)
                except Exception as e:
                    print("[WARN] shipment %s getShipment 失败：%s" % (shipment_id, e))
                    records.append(_build_record(plan, s, None, []))
                    continue
                time.sleep(0.3)

                confirmation = shp.get("shipmentConfirmationId")
                items = []
                if confirmation:
                    try:
                        items = get_v0_items(confirmation)
                        time.sleep(0.4)
                    except Exception as e:
                        item_fail += 1
                        print("[WARN] 货件 %s v0 明细失败：%s" % (confirmation, e))
                records.append(_build_record(plan, s, shp, items))

    print("[INFO] 共处理 plan %d 个，落记录 %d 条，明细失败 %d" % (
        plan_count, len(records), item_fail))
    return records


def _build_record(plan, shipment_ref, shp, items):
    """组装落盘记录；顶层兼容 sync 专门列，新字段一并放入（sync 整体进 data jsonb）。"""
    plan_id = plan.get("inboundPlanId")
    if shp:
        warehouse = ((shp.get("destination") or {}).get("warehouseId"))
        confirmation = shp.get("shipmentConfirmationId")
        rec = {
            "shipment_id": confirmation,
            "shipment_name": shp.get("name"),
            "destination_fc": warehouse,
            "shipment_status": shp.get("status"),
            "label_prep_type": None,
            "shipment_creation_date": plan.get("createdAt"),
            "estimated_arrival": None,
            "last_updated": plan.get("lastUpdatedAt"),
            "items": items,
            "inbound_plan_id": plan_id,
            "new_shipment_id": shp.get("shipmentId"),
            "amazon_reference_id": shp.get("amazonReferenceId"),
            "delivery_window": shp.get("selectedDeliveryWindow"),
            "raw_shipment": shp,
        }
    else:
        # getShipment 失败或无 shipment 的兜底
        rec = {
            "shipment_id": None,
            "shipment_name": plan.get("name"),
            "destination_fc": None,
            "shipment_status": (shipment_ref or {}).get("status") if shipment_ref else plan.get("status"),
            "label_prep_type": None,
            "shipment_creation_date": plan.get("createdAt"),
            "estimated_arrival": None,
            "last_updated": plan.get("lastUpdatedAt"),
            "items": items,
            "inbound_plan_id": plan_id,
            "new_shipment_id": (shipment_ref or {}).get("shipmentId") if shipment_ref else None,
            "amazon_reference_id": None,
            "delivery_window": None,
            "raw_shipment": None,
        }
    return rec


def main():
    global _CURRENT_STORE
    stores = store_creds.list_active_stores("spapi")
    print("[INFO] active 店铺 %d 家：%s" % (len(stores), stores), flush=True)
    ok, fail = 0, 0
    for store_id in stores:
        _CURRENT_STORE = store_id
        try:
            auth.set_store_context(store_id)
            print("[INFO] === 店铺 %s 货件全量采集开始 ===" % store_id, flush=True)
            records = collect_store()
            if records:
                path, n = _append(records)
                print("[OK] %d 条 -> %s" % (n, path))
            else:
                print("[INFO] 本轮无记录")
            ok += 1
        except Exception as e:
            fail += 1
            print("[WARN] 店铺 %s 货件采集失败：%s" % (store_id, e))
            traceback.print_exc()
        finally:
            try:
                auth.clear_store_context()
            except Exception:
                pass
    print("[DONE] 货件采集结束：成功 %d，失败 %d" % (ok, fail), flush=True)


if __name__ == "__main__":
    main()
