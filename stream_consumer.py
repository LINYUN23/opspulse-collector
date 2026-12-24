#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Marketing Stream v2 消费者：SQS 通知 -> S3 下载 Parquet -> JSONL + RDS ops_ads_hourly"""
import io, json, os, time, datetime
import boto3
import pandas as pd
import psycopg2

ENV_PATH = "/opt/opspulse/collector/.env"
DATA_DIR = "/opt/opspulse/data/ads_stream"
REGION = "us-east-1"

def load_env():
    env = {}
    for line in open(ENV_PATH):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip("\"'")
    return env

env = load_env()
dest = json.load(open("/opt/opspulse/collector/.stream_v2_destination.json"))

s3 = boto3.client("s3", region_name=REGION,
                  aws_access_key_id=env["AWS_ACCESS_KEY_ID"],
                  aws_secret_access_key=env["AWS_SECRET_ACCESS_KEY"])
sqs = boto3.client("sqs", region_name=REGION,
                   aws_access_key_id=env["AWS_ACCESS_KEY_ID"],
                   aws_secret_access_key=env["AWS_SECRET_ACCESS_KEY"])
queue_url = sqs.get_queue_url(QueueName="opspulse-stream-notifications")["QueueUrl"]

os.makedirs(DATA_DIR, exist_ok=True)

conn = psycopg2.connect(host=env["RDS_HOST"], port=env["RDS_PORT"], dbname=env["RDS_DB"],
                        user=env["RDS_USER"], password=env["RDS_PASSWORD"])
conn.autocommit = True
cur = conn.cursor()
cur.execute("""
CREATE TABLE IF NOT EXISTS ops_ads_hourly (
  id BIGSERIAL PRIMARY KEY,
  dataset VARCHAR(60) NOT NULL,
  advertiser_id VARCHAR(40),
  ad_product VARCHAR(20),
  campaign_id VARCHAR(40),
  ad_group_id VARCHAR(40),
  ad_id VARCHAR(40),
  target_id VARCHAR(40),
  advertised_asin VARCHAR(20),
  placement VARCHAR(120),
  device VARCHAR(60),
  country VARCHAR(60),
  date_value VARCHAR(10),
  hour_value INT,
  time_zone VARCHAR(60),
  impressions BIGINT DEFAULT 0,
  clicks BIGINT DEFAULT 0,
  cost NUMERIC(14,4) DEFAULT 0,
  purchases BIGINT DEFAULT 0,
  sales NUMERIC(14,2) DEFAULT 0,
  raw JSONB,
  received_at TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_ads_hourly_date ON ops_ads_hourly(dataset, date_value, hour_value);
""")
print("RDS 表就绪")

def fnum(v):
    try:
        return float(v) if v is not None else 0.0
    except (TypeError, ValueError):
        return 0.0

def col(row, *names):
    for n in names:
        if n in row and pd.notna(row[n]):
            return row[n]
    return None

def persist(dataset, row):
    r = row.to_dict()
    rec = {
        "dataset": dataset,
        "advertiser_id": str(col(row, "advertiseraccount.id") or ""),
        "ad_product": str(col(row, "adproduct.value") or ""),
        "campaign_id": str(col(row, "campaign.id") or ""),
        "ad_group_id": str(col(row, "adgroup.id") or ""),
        "ad_id": str(col(row, "ad.id") or ""),
        "target_id": str(col(row, "adgrouptarget.id") or ""),
        "advertised_asin": str(col(row, "advertisedproduct.id") or ""),
        "placement": str(col(row, "placement.name") or ""),
        "device": str(col(row, "devicetype.value") or ""),
        "country": str(col(row, "country.name") or ""),
        "date_value": str(col(row, "date.value") or ""),
        "hour_value": int(col(row, "hour.value") or 0),
        "time_zone": str(col(row, "timezone.value") or ""),
        "impressions": int(fnum(col(row, "metric.impressions"))),
        "clicks": int(fnum(col(row, "metric.clicks"))),
        "cost": fnum(col(row, "metric.cost")),
        "purchases": int(fnum(col(row, "metric.purchases"))),
        "sales": fnum(col(row, "metric.sales")),
        "raw": json.dumps(r, ensure_ascii=False, default=str),
    }
    day = datetime.datetime.utcnow().strftime("%Y%m%d")
    with open("%s/%s_%s.jsonl" % (DATA_DIR, dataset, day), "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    cur.execute("""
      INSERT INTO ops_ads_hourly
        (dataset, advertiser_id, ad_product, campaign_id, ad_group_id, ad_id, target_id,
         advertised_asin, placement, device, country, date_value, hour_value, time_zone,
         impressions, clicks, cost, purchases, sales, raw)
      VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
      ON CONFLICT DO NOTHING
    """, tuple(rec[k] for k in (
        "dataset", "advertiser_id", "ad_product", "campaign_id", "ad_group_id", "ad_id",
        "target_id", "advertised_asin", "placement", "device", "country", "date_value",
        "hour_value", "time_zone", "impressions", "clicks", "cost", "purchases", "sales", "raw")))

def handle_notification(body):
    try:
        msg = json.loads(body)
        payload = msg.get("payload", {})
        batch = payload.get("batchedS3DataUris", {})
        uris = batch.get("s3Uris", [])
        ds = (msg.get("streamDataset") or {}).get("streamDatasetId", "unknown")
        for uri in uris:
            # s3://bucket/key
            path = uri.replace("s3://", "")
            bkt, key = path.split("/", 1)
            obj = s3.get_object(Bucket=bkt, Key=key)
            buf = io.BytesIO(obj["Body"].read())
            df = pd.read_parquet(buf)
            n = 0
            for _, row in df.iterrows():
                persist(ds, row)
                n += 1
            print("[INGEST] %s %s rows=%d" % (ds, key, n))
    except Exception as e:
        print("[ERR] notification parse failed: %s" % e)

def poll_loop():
    print("consumer 启动，监听:", queue_url)
    while True:
        try:
            r = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10,
                                    WaitTimeSeconds=10, VisibilityTimeout=120)
            msgs = r.get("Messages", [])
            if not msgs:
                continue
            for m in msgs:
                handle_notification(m["Body"])
                sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=m["ReceiptHandle"])
        except Exception as e:
            print("[ERR] %s" % e)
            time.sleep(5)

if __name__ == "__main__":
    poll_loop()
