#!/usr/bin/env python3
# 只拉 SP spCampaigns 报告（含 sales14d/purchases14d），修复 ads_daily 缺销售/订单
import datetime
import time

import ad_channels
import collectors_ads as C

C._ENV = C.load_env()
C.get_token()
PID = C.load_profiles()[0]

START, END = "2026-11-17", "2026-11-30"
spec = next(s for s in ad_channels.REPORT_SPECS["SP"] if s["report_type_id"] == "spCampaigns")
print("columns:", spec["columns"], flush=True)

d0 = datetime.date.fromisoformat(START)
d1 = datetime.date.fromisoformat(END)
dates = [(d0 + datetime.timedelta(days=n)).strftime("%Y-%m-%d")
         for n in range((d1 - d0).days + 1)]

jobs = {}
for ds in dates:
    rid, reused = C.create_report_rid("SP", spec, ds, PID)
    jobs[rid] = ds
    print(("REUSE " if reused else "CREATE ") + ds + " " + rid[:8], flush=True)
    time.sleep(0.5)

bucket, pending = {}, set(jobs)
for round_no in range(1, 121):
    if not pending:
        break
    time.sleep(10)
    for rid in list(pending):
        res = C.fetch_report_rows(rid, PID)
        if res is None:
            continue
        if isinstance(res, list):
            bucket[jobs[rid]] = res
            pending.remove(rid)
            print("[DONE] %s rows=%d round=%d" % (jobs[rid], len(res), round_no), flush=True)
        else:
            pending.remove(rid)
            print("[FAIL] %s %s" % (jobs[rid], res), flush=True)

for ds in dates:
    raws = bucket.get(ds, [])
    recs = [x for x in (C.build_row("SP", spec, r, PID) for r in raws) if x]
    p, n = C._append("ads_daily", recs)
    print("[OK] %s rows=%d -> %s" % (ds, n, p), flush=True)

print("TIMEOUT pending:", len(pending), flush=True)
