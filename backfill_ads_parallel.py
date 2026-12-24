#!/usr/bin/env python3
"""
并发 backfill：一次性创建全部日期×报表类型的异步报表，统一轮询，
COMPLETED 即下载，最后按日期组装落盘。复用 collectors_ads 的鉴权/构建/落盘函数。
用法: python3 backfill_ads_parallel.py 2026-11-20 2026-11-25
"""
import datetime
import gzip
import json
import sys
import time

import collectors_ads as ca

# (reportTypeId, groupBy, columns, 落盘 api 名, 构建函数占位在主流程按 api 分发)
REPORT_SPECS = [
    ("spCampaigns", "campaign", ca.DAILY_COLUMNS, "ads_daily"),
    ("spTargeting", "targeting", ca.KEYWORD_COLUMNS, "ads_keywords"),
    ("spAdvertisedProduct", "advertiser", ca.SKU_COLUMNS, "ads_sku_daily"),
]

CREATE_CT = "application/vnd.createasyncreportrequest.v3+json"


def create_report(report_type_id, group_by, columns, date_str, profile_id):
    run_ts = time.strftime("%Y%m%d%H%M%S", time.gmtime())
    payload = {
        "name": "opspulse-bf-%s-%s-%s" % (report_type_id, date_str.replace("-", ""), run_ts),
        "startDate": date_str,
        "endDate": date_str,
        "configuration": {
            "adProduct": "SPONSORED_PRODUCTS",
            "groupBy": [group_by],
            "columns": columns,
            "reportTypeId": report_type_id,
            "timeUnit": "DAILY",
            "format": "GZIP_JSON",
        },
    }
    r = ca.ads_request("POST", "/reporting/reports", body=payload, profile_id=profile_id,
                       content_type=CREATE_CT, accept=CREATE_CT)
    if r.status_code == 425:
        # 亚马逊幂等保护：detail 形如 "The Request is a duplicate of : <reportId>"
        import re
        m = re.search(r"duplicate of\s*:?\s*([0-9a-fA-F-]{36})", r.text)
        if m:
            return m.group(1), True
        raise RuntimeError("425 但无法解析重复报表 ID: %s" % r.text[:300])
    if r.status_code not in (200, 202):
        raise RuntimeError("create report HTTP %s: %s" % (r.status_code, r.text[:300]))
    rid = r.json().get("reportId")
    if not rid:
        raise RuntimeError("create report 未返回 reportId: %s" % r.text[:300])
    return rid, False


def download_report(rid, profile_id):
    pr = ca.ads_request("GET", "/reporting/reports/%s" % rid, profile_id=profile_id)
    if pr.status_code != 200:
        return None
    d = pr.json()
    status = d.get("status") or d.get("processingStatus")
    if status != "COMPLETED":
        return status
    url = d.get("location") or d.get("fileLocation") or d.get("downloadUrl") or d.get("url")
    if not url:
        return "NO_URL"
    dr = ca.SESSION.get(url, timeout=120)
    if dr.status_code != 200:
        return "DOWNLOAD_HTTP_%s" % dr.status_code
    raw = dr.content
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    obj = json.loads(raw.decode("utf-8"))
    if isinstance(obj, dict):
        return obj.get("reportData") or obj.get("rows") or []
    return obj


def main():
    ca._ENV = ca.load_env()
    for key in ("OPS_LWA_CLIENT_ID", "OPS_LWA_CLIENT_SECRET", "OPS_LWA_REFRESH_TOKEN"):
        if not ca._ENV.get(key):
            print("[ERROR] .env 缺少 %s" % key)
            return 1
    if len(sys.argv) < 3:
        print("[ERROR] 用法: backfill_ads_parallel.py 2026-11-20 2026-11-25")
        return 1
    start = datetime.date.fromisoformat(sys.argv[1])
    end = datetime.date.fromisoformat(sys.argv[2])
    dates = [start + datetime.timedelta(days=n)
             for n in range((end - start).days + 1)]
    date_strs = [d.strftime("%Y-%m-%d") for d in dates]
    print("[INFO] parallel backfill dates=%s" % ",".join(date_strs))

    profiles = ca.pull_profiles()
    us_profiles = [p for p in profiles if p.get("countryCode") == "US"]
    if not us_profiles:
        print("[ERROR] 无 US profile")
        return 1

    for prof in us_profiles:
        pid = prof.get("profileId")
        print("[INFO] profile %s 开始" % pid)
        campaigns = ca.pull_campaigns(pid)
        cp, cn = ca._append("ads_campaigns", campaigns)
        print("[OK] campaigns %d 条 -> %s" % (cn, cp))
        campaign_map = {str(c.get("campaignId")): c for c in campaigns}

        # 1) 批量创建全部报表
        jobs = {}   # rid -> {ds, api}
        for ds in date_strs:
            for rtid, group_by, cols, api in REPORT_SPECS:
                rid, reused = create_report(rtid, group_by, cols, ds, pid)
                jobs[rid] = {"ds": ds, "api": api}
                print("[%s] %s %s %s" % ("REUSE" if reused else "CREATE", rid, api, ds))
                time.sleep(0.5)

        # 2) 统一轮询（15 秒一轮，最多 240 轮 = 60 分钟）
        raw_bucket = {}   # (ds, api) -> 原始行
        failed, timed_out = [], []
        pending = set(jobs)
        for round_no in range(1, 241):
            if not pending:
                break
            time.sleep(15)
            for rid in list(pending):
                res = download_report(rid, pid)
                if res is None:
                    continue
                if isinstance(res, list):
                    job = jobs[rid]
                    raw_bucket.setdefault((job["ds"], job["api"]), []).extend(res)
                    pending.remove(rid)
                    print("[DONE] %s %s %s rows=%d" % (rid, job["api"], job["ds"], len(res)))
                elif res in ("FAILED", "CANCELLED", "NO_URL") or str(res).startswith("DOWNLOAD_"):
                    failed.append((rid, jobs[rid], res))
                    pending.remove(rid)
                    print("[FAIL] %s %s" % (rid, res))
        for rid in pending:
            timed_out.append((rid, jobs[rid]))
            print("[TIMEOUT] %s %s" % (rid, jobs[rid]))

        # 3) 按日期构建并落盘
        for ds in date_strs:
            daily_rows = raw_bucket.get((ds, "ads_daily"), [])
            daily = [x for x in (ca.build_daily(r, pid, campaign_map) for r in daily_rows) if x]
            p1, n1 = ca._append("ads_daily", daily)

            kw_rows = raw_bucket.get((ds, "ads_keywords"), [])
            kws = [x for x in (ca.build_keyword(r, pid) for r in kw_rows) if x]
            p2, n2 = ca._append("ads_keywords", kws)

            sku_rows = raw_bucket.get((ds, "ads_sku_daily"), [])
            skus = [x for x in (ca.build_sku(r, pid) for r in sku_rows) if x]
            p3, n3 = ca._append("ads_sku_daily", skus)

            print("[OK] date %s: daily=%d (%s) | keywords=%d (%s) | sku=%d (%s)"
                  % (ds, n1, p1, n2, p2, n3, p3))

        print("[SUMMARY] failed=%d timed_out=%d" % (len(failed), len(timed_out)))
        if timed_out:
            print("[NOTE] 超时报表: %s" %
                  json.dumps([(r, j) for r, j in timed_out], ensure_ascii=False))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        import traceback
        traceback.print_exc()
        sys.exit(1)
