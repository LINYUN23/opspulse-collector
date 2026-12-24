import sys, os, json
sys.path.insert(0,'/opt/opspulse/collector')
import sync_rds as S
import psycopg2
env=S.load_env()
conn=psycopg2.connect(host=env['RDS_HOST'],port=int(env.get('RDS_PORT','5432')),
    dbname=env['RDS_DB'],user=env['RDS_USER'],password=env['RDS_PASSWORD'],
    connect_timeout=20,options="-c statement_timeout=120000")
cur=conn.cursor()
rel='transactions/backfill-202607/txn.jsonl'
fp='/opt/opspulse/data/'+rel
n=0
for line_no,line in enumerate(open(fp,encoding='utf-8'),1):
    line=line.strip()
    if not line: continue
    rec=json.loads(line)
    row=S.build_row('transactions',rel,line_no,rec)
    cur.execute(S.UPSERT_SQL['transactions'],row)
    n+=1
conn.commit()
print('inserted',n)
cur.close();conn.close()
