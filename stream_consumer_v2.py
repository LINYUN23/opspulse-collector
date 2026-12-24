#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Marketing Stream v2 消费者（v2 语义）：
SQS 通知 -> 下载 parquet -> 按 57 维度字段做 record key 去重（保留最高 streamBatch.version）
-> RDS ops_ads_stream_hourly upsert；delete 记录（核心指标全 null）标记 deleted。

连接可靠性：TCP keepalive + 每次循环探活，连接失效自动重建，避免 cursor 永久死亡。
"""
import hashlib
import io
import json
import os
import sys
import time
import datetime

import boto3
import psycopg2
import psycopg2.extras
import pyarrow.parquet as pq

ENV_PATH = "/opt/opspulse/collector/.env"
DEST_PATH = "/opt/opspulse/collector/.stream_v2_destination.json"
DATA_DIR = "/opt/opspulse/data/ads_stream"
DEAD_DIR = "/opt/opspulse/data/ads_stream_dead"
REGION = "us-east-1"

# ads-performance-v1 的 57 个维度字段（官方 schema，parquet 真实列名为驼峰）
KEY_COLS = [
    "date.value", "hour.value", "timeZone.value", "ad.id", "adBreakPosition.value",
    "adGroup.id", "adGroupTarget.id", "adProduct.value", "advertisedProduct.id",
    "advertisedProductMarketplace.value", "advertisedProductSku.value", "advertiserAccount.id",
    "advertiserAccountAlternateDspAdvertiserId.value", "advertiserAccountAlternateProfileId.value",
    "browserName.value", "browserVersion.value", "budgetCurrency.value", "campaign.id",
    "city.name", "contentCreator.name", "contentGenre.value", "contentRating.value",
    "contentTitle.value", "contentType.value", "conversionSource.name", "conversionSource.owner",
    "conversionSource.scaled", "conversionSourceAttributionType.value",
    "conversionSourceEnvironment.value", "country.code", "country.name", "deal.id",
    "deviceType.value", "dma.id", "dma.name", "environment.value", "flight.id",
    "insertionOrder.id", "liveEvent.id", "liveEvent.name", "liveEventAdBreak.order",
    "liveEventAdSlot.type", "liveEventInventoryType.value",
    "liveEventProperty.value", "matchedTarget.value", "operatingSystem.value", "placement.name",
    "placementClassification.value", "placementSize.value", "postalCode.value", "region.name",
    "searchTerm.value", "siteApp.value", "supplySource.name", "videoPlacementType.value",
    "videoPlayerSize.value",
]
# 核心指标列（成本字段为 metric.totalcost；Stream 不提供单独的 metric.cost）
METRIC_COLS = {
    "impressions": "metric.impressions",
    "clicks": "metric.clicks",
    "cost": "metric.totalCost",
    "purchases": "metric.purchases",
    "sales": "metric.sales",
    "units_sold": "metric.unitsSold",
}
VERSION_COL = "streamBatch.version"

DDL = """
CREATE TABLE IF NOT EXISTS ops_ads_stream_hourly (
  dim_key              CHAR(32) PRIMARY KEY,
  stream_batch_version BIGINT NOT NULL DEFAULT 0,
  advertiser_id        VARCHAR(128),
  campaign_id          VARCHAR(128),
  ad_group_id          VARCHAR(128),
  ad_id                VARCHAR(128),
  target_id            VARCHAR(128),
  ad_product           VARCHAR(20),
  sku                  VARCHAR(128),
  asin                 VARCHAR(128),
  placement            VARCHAR(120),
  device               VARCHAR(60),
  country_code         VARCHAR(10),
  country              VARCHAR(60),
  date_value           VARCHAR(10),
  hour_value           INT,
  time_zone            VARCHAR(60),
  impressions          BIGINT,
  clicks               BIGINT,
  cost                 NUMERIC(14,4),
  purchases            BIGINT,
  sales                NUMERIC(14,2),
  units_sold           BIGINT,
  deleted              BOOLEAN NOT NULL DEFAULT FALSE,
  raw                  JSONB,
  received_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_stream_date_hour ON ops_ads_stream_hourly(date_value, hour_value);
CREATE INDEX IF NOT EXISTS idx_stream_campaign ON ops_ads_stream_hourly(campaign_id, date_value);
CREATE INDEX IF NOT EXISTS idx_stream_sku ON ops_ads_stream_hourly(sku, date_value);
"""

UPSERT_SQL = """
INSERT INTO ops_ads_stream_hourly
  (dim_key, stream_batch_version, advertiser_id, campaign_id, ad_group_id, ad_id, target_id,
   ad_product, sku, asin, placement, device, country_code, country, date_value, hour_value,
   time_zone, impressions, clicks, cost, purchases, sales, units_sold, deleted, raw)
VALUES %s
ON CONFLICT (dim_key) DO UPDATE SET
  stream_batch_version = EXCLUDED.stream_batch_version,
  advertiser_id = EXCLUDED.advertiser_id,
  campaign_id = EXCLUDED.campaign_id,
  ad_group_id = EXCLUDED.ad_group_id,
  ad_id = EXCLUDED.ad_id,
  target_id = EXCLUDED.target_id,
  ad_product = EXCLUDED.ad_product,
  sku = EXCLUDED.sku,
  asin = EXCLUDED.asin,
  placement = EXCLUDED.placement,
  device = EXCLUDED.device,
  country_code = EXCLUDED.country_code,
  country = EXCLUDED.country,
  date_value = EXCLUDED.date_value,
  hour_value = EXCLUDED.hour_value,
  time_zone = EXCLUDED.time_zone,
  impressions = EXCLUDED.impressions,
  clicks = EXCLUDED.clicks,
  cost = EXCLUDED.cost,
  purchases = EXCLUDED.purchases,
  sales = EXCLUDED.sales,
  units_sold = EXCLUDED.units_sold,
  deleted = EXCLUDED.deleted,
  raw = EXCLUDED.raw,
  updated_at = now()
WHERE EXCLUDED.stream_batch_version >= ops_ads_stream_hourly.stream_batch_version
"""


BUDGET_UPSERT_SQL = """
INSERT INTO ops_ads_budget_events
  (profile_id, advertiser_id, marketplace_id, usage_updated_at, budget_scope_id,
   budget_scope_type, advertising_product_type, budget, budget_usage_percentage,
   estimated_spend, raw)
VALUES %s
ON CONFLICT (budget_scope_id, advertising_product_type, usage_updated_at) DO UPDATE SET
  profile_id = EXCLUDED.profile_id,
  advertiser_id = EXCLUDED.advertiser_id,
  marketplace_id = EXCLUDED.marketplace_id,
  budget = EXCLUDED.budget,
  budget_usage_percentage = EXCLUDED.budget_usage_percentage,
  estimated_spend = EXCLUDED.estimated_spend,
  raw = EXCLUDED.raw,
  received_at = now()
"""


def load_env():
    env = {}
    for line in open(ENV_PATH):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip("\"'")
    return env


def pick(d, *keys):
    """按候选键顺序取第一个非 None 值。"""
    if isinstance(d, dict):
        for k in keys:
            if d.get(k) is not None:
                return d.get(k)
    return None


def norm_product(v):
    """广告产品归一化为 sp / sb / sd。"""
    if v is None:
        return None
    s = str(v).strip().lower()
    if s.startswith("sp") or "products" in s:
        return "sp"
    if s.startswith("sb") or "brands" in s:
        return "sb"
    if s.startswith("sd") or "display" in s:
        return "sd"
    return s[:8]


def parse_ts(v):
    """ISO8601 字符串 -> datetime（处理 Z 后缀）；无法解析返回 None。"""
    if v is None:
        return None
    if isinstance(v, (int, float)):
        # 毫秒级时间戳
        try:
            return datetime.datetime.fromtimestamp(v / 1000.0 if v > 1e12 else v,
                                                   tz=datetime.timezone.utc)
        except Exception:
            return None
    s = str(v).strip().replace("Z", "+00:00")
    try:
        dt = datetime.datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        return dt
    except Exception:
        return None


def parse_budget_event(inner, profile_hint=None):
    """解析 budget-usage 数据对象为一行 tuple；无法识别返回 None。"""
    if not isinstance(inner, dict):
        return None
    pct = pick(inner, "budgetUsagePercentage", "budget_usage_percentage", "usagePercentage")
    budget = pick(inner, "budget", "budgetAmount", "dailyBudget")
    scope_id = pick(inner, "budgetScopeId", "budget_scope_id",
                    "campaignId", "campaign_id", "portfolioId", "portfolio_id", "scopeId")
    if scope_id is None or pct is None or budget is None:
        return None
    try:
        pct_f = float(pct)
        budget_f = float(budget)
    except (TypeError, ValueError):
        return None
    # 百分比兼容：0-1 小数转成 0-100
    if pct_f <= 1.0:
        pct_f = pct_f * 100.0
    est_spend = round(budget_f * pct_f / 100.0, 4)
    product = norm_product(pick(inner, "advertisingProductType", "advertising_product_type",
                                "adProduct", "product"))
    scope_type = pick(inner, "budgetScopeType", "budget_scope_type", "scopeType")
    scope_type = str(scope_type).strip().upper() if scope_type is not None else None
    row = (
        str(pick(inner, "profileId", "profile_id") or profile_hint or ""),
        pick(inner, "advertiserId", "advertiser_id"),
        pick(inner, "marketplaceId", "marketplace_id"),
        parse_ts(pick(inner, "usageUpdatedTimestamp", "usage_updated_timestamp",
                      "eventTimestamp", "timestamp", "time")),
        str(scope_id),
        scope_type,
        product,
        budget_f,
        round(pct_f, 4),
        est_spend,
        json.dumps(inner, ensure_ascii=False, default=str),
    )
    return row


def queue_url_from_arn(arn):
    # arn:aws:sqs:region:acct:name -> https://sqs.region.amazonaws.com/acct/name
    parts = arn.split(":")
    return "https://sqs.%s.amazonaws.com/%s/%s" % (parts[3], parts[4], parts[5])


def norm(v):
    """None / NaN -> None；numpy 标量转 python 原生。"""
    if v is None:
        return None
    try:
        import math
        if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
            return None
    except TypeError:
        pass
    if hasattr(v, "item"):
        try:
            return v.item()
        except (ValueError, AttributeError):
            pass
    return v


def dim_key_of(dims):
    canon = json.dumps(dims, sort_keys=True, default=str, ensure_ascii=False)
    return hashlib.md5(canon.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------- DB 连接管理

class DB:
    conn = None
    cur = None
    cur2 = None


def connect_db(env):
    conn = psycopg2.connect(
        host=env["RDS_HOST"], port=int(env.get("RDS_PORT", "5432")),
        dbname=env["RDS_DB"], user=env["RDS_USER"], password=env["RDS_PASSWORD"],
        connect_timeout=20,
        keepalives=1, keepalives_idle=60, keepalives_interval=30, keepalives_count=3,
    )
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(DDL)
    cur2 = conn.cursor()
    return conn, cur, cur2


def ensure_db(env):
    """连接关闭或探活失败时重建；返回可用的 (cur, cur2)。"""
    need_rebuild = DB.conn is None or bool(DB.conn.closed)
    if not need_rebuild:
        try:
            DB.cur.execute("SELECT 1")
        except Exception:
            need_rebuild = True
    if need_rebuild:
        if DB.conn is not None and not DB.conn.closed:
            try:
                DB.conn.close()
            except Exception:
                pass
        DB.conn, DB.cur, DB.cur2 = connect_db(env)
        print("[OK] DB (re)connected at %s"
              % datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
              flush=True)
    return DB.cur, DB.cur2


def process_object(s3, bucket, key, cur2):
    """下载并解析单个 parquet，按 57 维 dim_key 去重后 upsert，返回 (rows, n_del)。"""
    obj = s3.get_object(Bucket=bucket, Key=key)
    body = obj["Body"].read()
    pf = pq.ParquetFile(io.BytesIO(body))
    avail = [c for c in (KEY_COLS + list(METRIC_COLS.values()) + [VERSION_COL])
             if c in pf.schema_arrow.names]
    table = pf.read(columns=avail)
    df = table.to_pandas()
    rows = []
    n_del = 0
    for _, row in df.iterrows():
        dims = {}
        for c in KEY_COLS:
            dims[c] = norm(row[c]) if c in df.columns else None
        version = norm(row[VERSION_COL]) if VERSION_COL in df.columns else None
        version = int(version) if version is not None else 0
        metrics = {}
        for short, colname in METRIC_COLS.items():
            metrics[short] = norm(row[colname]) if colname in df.columns else None
        # delete 判定：核心指标全 null
        deleted = all(metrics[k] is None for k in metrics)
        raw = {"dims": dims, "metrics": {k: v for k, v in metrics.items() if v is not None},
               "streamBatchVersion": version}
        dk = dim_key_of(dims)
        rec = (
            dk, version,
            str(dims.get("advertiserAccount.id") or "") or None,
            str(dims.get("campaign.id") or "") or None,
            str(dims.get("adGroup.id") or "") or None,
            str(dims.get("ad.id") or "") or None,
            str(dims.get("adGroupTarget.id") or "") or None,
            str(dims.get("adProduct.value") or "") or None,
            str(dims.get("advertisedProductSku.value") or "") or None,
            str(dims.get("advertisedProduct.id") or "") or None,
            str(dims.get("placement.name") or "") or None,
            str(dims.get("deviceType.value") or "") or None,
            str(dims.get("country.code") or "") or None,
            str(dims.get("country.name") or "") or None,
            str(dims.get("date.value") or "") or None,
            int(dims["hour.value"]) if dims.get("hour.value") is not None else None,
            str(dims.get("timeZone.value") or "") or None,
            int(metrics["impressions"]) if metrics["impressions"] is not None else None,
            int(metrics["clicks"]) if metrics["clicks"] is not None else None,
            float(metrics["cost"]) if metrics["cost"] is not None else None,
            int(metrics["purchases"]) if metrics["purchases"] is not None else None,
            float(metrics["sales"]) if metrics["sales"] is not None else None,
            int(metrics["units_sold"]) if metrics["units_sold"] is not None else None,
            deleted,
            json.dumps(raw, ensure_ascii=False, default=str),
        )
        rows.append(rec)
        if deleted:
            n_del += 1
    if rows:
        # 批内去重：同 dim_key 保留 stream_batch_version 最大的一行（避免同批 ON CONFLICT 二次命中）
        best = {}
        for rec in rows:
            dk, ver = rec[0], rec[1]
            if dk not in best or ver > best[dk][1]:
                best[dk] = rec
        rows = list(best.values())
        psycopg2.extras.execute_values(cur2, UPSERT_SQL, rows, page_size=500)
    return len(rows), n_del


def main():
    env = load_env()
    dest = json.load(open(DEST_PATH))
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(DEAD_DIR, exist_ok=True)

    aws_kw = dict(region_name=REGION,
                  aws_access_key_id=env["AWS_ACCESS_KEY_ID"],
                  aws_secret_access_key=env["AWS_SECRET_ACCESS_KEY"])
    s3 = boto3.client("s3", **aws_kw)
    sqs = boto3.client("sqs", **aws_kw)
    sns = boto3.client("sns", **aws_kw)
    qurl = queue_url_from_arn(dest["queueArn"])
    profile_hint = env.get("STREAM_PROFILE_ID")

    ensure_db(env)
    failed = {}

    def handle_v2_notification(msg):
        """现有 v2 语义：SQS 通知 -> 下载 parquet -> upsert hourly。"""
        ds = (msg.get("streamDataset") or {}).get("streamDatasetId", "unknown")
        payload = msg.get("payload", {})
        batch = payload.get("batchedS3DataUris", {})
        uris = batch.get("s3Uris", [])
        total = 0
        _, cur2 = ensure_db(env)
        for uri in uris:
            path = uri.replace("s3://", "")
            bkt, key = path.split("/", 1)
            n, n_del = process_object(s3, bkt, key, cur2)
            total += n
            print("[INGEST] %s %s rows=%d deleted=%d" % (ds, key, n, n_del), flush=True)
        return total

    def handle_budget(inner):
        """budget-usage 事件落库，返回写入行数（0/1）。"""
        row = parse_budget_event(inner, profile_hint=profile_hint)
        if row is None:
            return 0
        _, cur2 = ensure_db(env)
        psycopg2.extras.execute_values(cur2, BUDGET_UPSERT_SQL, [row])
        print("[BUDGET] scope=%s product=%s pct=%s spend=%s" % (
            row[4], row[6], row[8], row[9]), flush=True)
        return 1

    def handle_message(body):
        msg = json.loads(body)

        # ① SNS 包装（v1 确认 / 数据通知）
        if isinstance(msg, dict) and msg.get("Type"):
            mtype = msg["Type"]
            if mtype == "SubscriptionConfirmation":
                sns.confirm_subscription(TopicArn=msg["TopicArn"], Token=msg["Token"])
                print("[CONFIRMED] subscription", msg.get("TopicArn"), flush=True)
                return 0
            if mtype == "Notification":
                inner = json.loads(msg.get("Message", "{}"))
                # budget-usage 数据；其它未知通知按 0 处理
                return handle_budget(inner)
            print("[SNS] unhandled type=%s" % mtype, flush=True)
            return 0

        # ② 现有 v2 S3 通知
        if isinstance(msg, dict) and msg.get("streamDataset"):
            return handle_v2_notification(msg)

        # ③ 直接投递的 budget JSON（无 SNS 包装的兜底）
        if isinstance(msg, dict):
            n = handle_budget(msg)
            if n:
                return n
        return 0

    print("[OK] consumer started, queue:", qurl, flush=True)
    while True:
        try:
            ensure_db(env)
            r = sqs.receive_message(QueueUrl=qurl, MaxNumberOfMessages=10,
                                    WaitTimeSeconds=10, VisibilityTimeout=900)
            msgs = r.get("Messages", [])
            for m in msgs:
                mid = m["MessageId"]
                try:
                    n = handle_message(m["Body"])
                    sqs.delete_message(QueueUrl=qurl, ReceiptHandle=m["ReceiptHandle"])
                    print("[DONE] message %s rows=%d" % (mid, n), flush=True)
                    failed.pop(mid, None)
                except (psycopg2.InterfaceError, psycopg2.OperationalError) as e:
                    # 连接层故障：强制下次循环重建，消息不删，重新可见后重试
                    print("[RECONNECT] message %s: %s" % (mid, e), flush=True)
                    if DB.conn is not None:
                        try:
                            DB.conn.close()
                        except Exception:
                            pass
                    time.sleep(5)
                except Exception as e:
                    cnt = failed.get(mid, 0) + 1
                    failed[mid] = cnt
                    print("[ERR] message %s attempt %d: %s" % (mid, cnt, e), flush=True)
                    if cnt >= 3:
                        # 连续失败 3 次：存档后删除，避免无限循环
                        fname = os.path.join(DEAD_DIR, "%s_%s.json" % (
                            datetime.datetime.now(datetime.timezone.utc)
                            .strftime("%Y%m%d%H%M%S"), mid))
                        with open(fname, "w") as f:
                            f.write(m["Body"])
                        sqs.delete_message(QueueUrl=qurl, ReceiptHandle=m["ReceiptHandle"])
                        failed.pop(mid, None)
                        print("[DEAD] saved %s" % fname, flush=True)
        except Exception as e:
            print("[ERR] loop: %s" % e, flush=True)
            time.sleep(5)


if __name__ == "__main__":
    main()
