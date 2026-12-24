#!/usr/bin/env python3
"""
纯轮询已有报表（不创建新报表）。读取同目录 rid_list.txt，每行: <reportId> <api> <date>
完成后按日期组装落盘。用法: python3 poll_existing.py [profile_id]
"""
import datetime
import os
import sys
import time

import collectors_ads as ca

LIST_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "rid_list.txt")
PROFILE_ID = int(sys.argv[1]) if len(sys.argv) > 1 else 3761562131133727


def main():
    ca._ENV = ca.load_env()
    jobs = {}
    with open(LIST_PATH) as f:
        for line in f:
            parts = line.split()
            if len(parts) == 3:
                rid, api, ds = parts
                jobs[rid] = {"ds": ds, "api": api}
    print("[INFO] 待轮询报表 %d 个" % len(jobs))

    # campaign 元数据（build_daily 需要）
    campaigns = ca.pull_campaigns(PROFILE_ID)
    ca._append("ads_campaigns", campaigns)
    campaign_map = {str(c.get("campaignId")): c for c in campaigns}

    raw_bucket, failed = {}, []
    pending = set(jobs)
    for round_no in range(1, 481):  # 15 秒 × 480 = 120 分钟
        if not pending:
            break
        time.sleep(15)
        for rid in list(pending):
            res = ca.download_report if hasattr(ca, "download_report") else None
            # 直接内联下载逻辑
            pr = ca.ads_request("GET", "/reporting/reports/%s" % rid, profile_id=PROFILE_ID)
            if pr.status_code != 200:
                continue
            d = pr.json()
            status = d.get("status") or d.get("processingStatus")
            if status == "COMPLETED":
                url = d.get("location") or d.get("fileLocation") or d.get("downloadUrl") or d.get("url")
                dr = ca.SESSION.get(url, timeout=120)
                raw = dr.content
                import gzip
                if raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                import json
                obj = json.loads(raw.decode("utf-8"))
                rows = obj.get("reportData") or obj.get("rows") or [] if isinstance(obj, dict) else obj
                job = jobs[rid]
                raw_bucket.setdefault((job["ds"], job["api"]), []).extend(rows)
                pending.remove(rid)
                print("[DONE] %s %s %s rows=%d round=%d" % (rid, job["api"], job["ds"], len(rows), round_no))
            elif status in ("FAILED", "CANCELLED"):
                failed.append((rid, jobs[rid], status))
                pending.remove(rid)
                print("[FAIL] %s %s" % (rid, status))

    if pending:
        print("[STILL_PENDING] %d 个: %s" % (len(pending), sorted(pending)))

    date_strs = sorted({j["ds"] for j in jobs.values()})
    for ds in date_strs:
        daily = [x for x in (ca.build_daily(r, PROFILE_ID, campaign_map)
                             for r in raw_bucket.get((ds, "ads_daily"), [])) if x]
        p1, n1 = ca._append("ads_daily", daily)
        kws = [x for x in (ca.build_keyword(r, PROFILE_ID)
                           for r in raw_bucket.get((ds, "ads_keywords"), [])) if x]
        p2, n2 = ca._append("ads_keywords", kws)
        skus = [x for x in (ca.build_sku(r, PROFILE_ID)
                            for r in raw_bucket.get((ds, "ads_sku_daily"), [])) if x]
        p3, n3 = ca._append("ads_sku_daily", skus)
        print("[OK] date %s: daily=%d | keywords=%d | sku=%d" % (ds, n1, n2, n3))

    print("[SUMMARY] failed=%d pending=%d" % (len(failed), len(pending)))
    return 0 if not pending and not failed else 2


if __name__ == "__main__":
    sys.exit(main())
