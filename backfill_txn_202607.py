#!/usr/bin/env python3
# 补拉指定窗口的 Finance v2024-06-19 事件，落盘到 data/transactions/backfill-<tag>/ 供 sync_rds 写库
import sys, os, json, time, urllib.parse
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import auth
TAG='backfill-202607'
AFTER='2026-07-01T00:00:00Z'; BEFORE='2026-08-01T07:00:00Z'
out_dir='/opt/opspulse/data/transactions/'+TAG
os.makedirs(out_dir, exist_ok=True)
base='/finances/2024-06-19/transactions?postedAfter=%s&postedBefore=%s&maxResults=200'%(AFTER,BEFORE)
recs=[]; tok=None
while True:
    p=base if not tok else '/finances/2024-06-19/transactions?nextToken=%s'%urllib.parse.quote(tok,safe='')
    st,body=auth.sp_get(p)
    if st!=200: raise RuntimeError('HTTP %s %s'%(st,body[:300]))
    pl=json.loads(body).get('payload') or {}
    recs.extend(pl.get('transactions') or [])
    tok=pl.get('nextToken')
    if not tok: break
    time.sleep(2)
out=os.path.join(out_dir,'txn.jsonl')
with open(out,'w',encoding='utf-8') as f:
    for r in recs: f.write(json.dumps(r,ensure_ascii=False)+'\n')
print('saved',out,len(recs))
