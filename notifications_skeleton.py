#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
P4-C 事件订阅代码骨架（契约 §7）—— 不采集真实数据
================================================================================
本模块可导入、可编译、不依赖真实 SQS；所有函数在默认配置下只打日志（dry-run），
不发起任何真实 API / SQS 调用。真实联调步骤见同目录 NOTIFICATIONS_SETUP.md：

  1. 在 AWS 创建 SQS 标准队列（仅标准队列，不支持 FIFO），配好队列策略授权；
  2. 调 create_destination(sqs_arn) 注册 Notifications 目标；
  3. 调 create_subscription(notification_type, destination_id) 订阅事件；
  4. 将下方 LIVE_CALLS 置 True，consume_sqs(queue_url) 即可真实消费。

SP-API Notifications 链路（grantless，na 区，1 rps / burst 5）：
  POST /notifications/v1/destinations
  POST /notifications/v1/subscriptions/{notificationType}
  GET  /notifications/v1/subscriptions
  事件投递：Amazon -> SQS 队列；本地只能 ReceiveMessage 拉取，SP-API 无主动推送/主动拉取端点。

消息信封（NotificationVersion 1.0）：
  {
    "NotificationVersion": "1.0",
    "NotificationType": "ORDER_CHANGE",
    "EventTime": "2026-10-29T08:00:00Z",
    "Payload": { ... 事件业务体 ... },
    "NotificationMetadata": { "NotificationId": "唯一 ID，用于去重" }
  }
================================================================================
"""
import json
import logging
import os
import sys

logger = logging.getLogger("opspulse.notifications")
if not logger.handlers:
    _h = logging.StreamHandler(sys.stdout)
    _h.setFormatter(logging.Formatter("[%(name)s] %(levelname)s %(message)s"))
    logger.addHandler(_h)
    logger.setLevel(logging.INFO)

# True 前必须先建好 SQS 标准队列并完成队列策略授权（见 NOTIFICATIONS_SETUP.md）；
# 默认 False：所有函数只记录计划动作，不真实调用。
LIVE_CALLS = False

# 进程内 NotificationId 去重集合；跨进程/重启的持久化去重应落库 ops_notifications。
_CONSUMED_NOTIFICATION_IDS = set()

NA_HOST = "https://sellingpartnerapi-na.amazon.com"
REGION = "us-east-1"


def create_destination(sqs_arn):
    """注册 SQS 目标到 Notifications API。

    计划调用：POST /notifications/v1/destinations
    body: {"name": "opspulse-sqs",
           "resourceSpecification": {"sqs": {"arn": sqs_arn}}}
    成功返回 destinationId（后续 create_subscription 需要）。
    """
    planned = {
        "method": "POST",
        "url": NA_HOST + "/notifications/v1/destinations",
        "payload": {
            "name": "opspulse-sqs",
            "resourceSpecification": {"sqs": {"arn": sqs_arn}},
        },
    }
    logger.info("[DRY-RUN] create_destination(sqs_arn=%s) 计划调用: %s",
                sqs_arn, json.dumps(planned, ensure_ascii=False))

    if not LIVE_CALLS:
        return {"dry_run": True, "planned": planned}

    # ---- 真实调用（LIVE_CALLS=True 后启用；需先完成 SQS 队列策略授权）----
    import auth  # 复用现有 SigV4 + LWA 认证
    st, body = auth.sp_post(
        "/notifications/v1/destinations", env="na",
        payload=planned["payload"],
    )
    if st != 200:
        raise RuntimeError("createDestination HTTP %s: %s" % (st, body[:300]))
    return json.loads(body)


def create_subscription(notification_type, destination_id):
    """订阅指定通知类型到已注册目标。

    计划调用：POST /notifications/v1/subscriptions/{notificationType}
    body: {"payloadVersion": "1.0", "destinationId": destination_id}
    缺 destinationId 会被 SP-API 返回 400。
    """
    planned = {
        "method": "POST",
        "url": NA_HOST + "/notifications/v1/subscriptions/" + notification_type,
        "payload": {"payloadVersion": "1.0", "destinationId": destination_id},
    }
    logger.info("[DRY-RUN] create_subscription(type=%s, destination=%s) 计划调用: %s",
                notification_type, destination_id, json.dumps(planned, ensure_ascii=False))

    if not LIVE_CALLS:
        return {"dry_run": True, "planned": planned}

    import auth
    st, body = auth.sp_post(
        "/notifications/v1/subscriptions/%s" % notification_type,
        env="na", payload=planned["payload"],
    )
    if st not in (200, 201):
        raise RuntimeError("createSubscription HTTP %s: %s" % (st, body[:300]))
    return json.loads(body)


def list_subscriptions():
    """列出当前账户已订阅的通知类型与目标（骨架只记录，不真实调用）。

    计划调用：GET /notifications/v1/subscriptions
    """
    planned = {"method": "GET", "url": NA_HOST + "/notifications/v1/subscriptions"}
    logger.info("[DRY-RUN] list_subscriptions() 计划调用: %s", json.dumps(planned, ensure_ascii=False))

    if not LIVE_CALLS:
        return {"dry_run": True, "planned": planned}

    import auth
    st, body = auth.sp_get("/notifications/v1/subscriptions", env="na")
    if st != 200:
        raise RuntimeError("listSubscriptions HTTP %s: %s" % (st, body[:300]))
    return json.loads(body)


def _parse_envelope(raw_body):
    """解析 SQS 消息 Body 为 NotificationVersion 信封。

    直投场景 Body 即信封 JSON；若被 SNS / Lambda 包装，外层 Message 字段为字符串信封，
    需要二次 JSON 解析。返回 (envelope, notification_id)。
    """
    envelope = raw_body
    if isinstance(envelope, str):
        envelope = json.loads(envelope)
    if "Message" in envelope and isinstance(envelope["Message"], str):
        # SNS 包装：内层 Message 才是 Notifications 信封
        try:
            envelope = json.loads(envelope["Message"])
        except json.JSONDecodeError:
            pass
    nid = ((envelope.get("NotificationMetadata") or {}).get("NotificationId"))
    return envelope, nid


def consume_sqs(queue_url, max_messages=10, wait_time=10):
    """从 SQS 标准队列消费 Notifications 消息（boto3 标准流程）。

    流程：ReceiveMessage -> 解析 NotificationVersion 信封 -> NotificationId 去重
          -> 处理 Payload -> DeleteMessage（处理成功后才删，失败可重投）。

    默认 LIVE_CALLS=False：只打日志，不连 SQS。
    """
    logger.info("[DRY-RUN] consume_sqs(queue_url=%s) 待真实联调；建队列并将 LIVE_CALLS 置 True 后启用",
                queue_url)
    if not LIVE_CALLS:
        return []

    import boto3
    sqs = boto3.client("sqs", region_name=REGION)
    resp = sqs.receive_message(
        QueueUrl=queue_url,
        MaxNumberOfMessages=max_messages,
        WaitTimeSeconds=wait_time,
        AttributeNames=["SentTimestamp"],
    )
    messages = resp.get("Messages") or []
    handled = []

    for msg in messages:
        receipt = msg["ReceiptHandle"]
        try:
            envelope, nid = _parse_envelope(json.loads(msg["Body"]))
        except Exception as e:
            logger.error("消息解析失败，跳过删除等待重投: %s", e)
            continue

        # NotificationId 幂等去重：重复消息不重复处理
        if nid and nid in _CONSUMED_NOTIFICATION_IDS:
            logger.info("重复通知，跳过处理 NotificationId=%s", nid)
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt)
            continue
        if nid:
            _CONSUMED_NOTIFICATION_IDS.add(nid)

        notification_type = envelope.get("NotificationType")
        event_time = envelope.get("EventTime")
        payload = envelope.get("Payload")
        logger.info("收到通知 type=%s eventTime=%s NotificationId=%s",
                    notification_type, event_time, nid)

        # TODO: 按 notification_type 分发处理；处理结果落 ops_notifications 表留痕。
        handled.append(envelope)

        # 处理成功后删除消息；抛异常则不删除，等待 SQS 重投
        sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt)

    return handled


# ----------------------------------------------------------------------------
# 表结构（契约 §7.2）：空表，仅由 ensure_ops_notifications_table() 幂等创建一次；
# 本模块 import 时不执行任何数据库操作。
# ----------------------------------------------------------------------------
NOTIFICATIONS_DDL = """
CREATE TABLE IF NOT EXISTS ops_notifications (
    source_file     TEXT NOT NULL,
    line_no         INT  NOT NULL,
    data            JSONB NOT NULL,
    notification_type TEXT,
    destination_id  TEXT,
    sqs_queue_url   TEXT,
    status          TEXT,
    subscribed_at   TEXT,
    last_updated   TEXT,
    ingested_at     TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (source_file, line_no)
);
CREATE INDEX IF NOT EXISTS idx_ops_notifications_type ON ops_notifications(notification_type);
"""

NOTIFICATIONS_GRANT_SQL = "GRANT SELECT ON ops_notifications TO app_reader;"


def ensure_ops_notifications_table(conn=None):
    """幂等创建 ops_notifications 空表并授权 app_reader（可独立调用一次）。

    传入已有 psycopg2 连接则复用；未传入时按 .env RDS 写账号自建连接。
    本函数不采集任何数据，不写业务行。
    """
    own_conn = False
    if conn is None:
        env_path = "/opt/opspulse/collector/.env"
        env = {}
        with open(env_path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    env[k.strip()] = v.strip().strip('"').strip("'")
        import psycopg2
        conn = psycopg2.connect(
            host=env["RDS_HOST"], port=int(env.get("RDS_PORT", "5432")),
            dbname=env["RDS_DB"], user=env["RDS_USER"], password=env["RDS_PASSWORD"],
            connect_timeout=20,
        )
        own_conn = True

    cur = conn.cursor()
    cur.execute(NOTIFICATIONS_DDL)
    try:
        cur.execute(NOTIFICATIONS_GRANT_SQL)
    except Exception as e:
        logger.warning("GRANT app_reader 跳过: %s", str(e)[:200])
    conn.commit()
    cur.close()
    if own_conn:
        conn.close()
    logger.info("ops_notifications 表已就绪（空表，count=0）")


if __name__ == "__main__":
    # 手动初始化空表：python3 notifications_skeleton.py init-table
    if len(sys.argv) > 1 and sys.argv[1] == "init-table":
        ensure_ops_notifications_table()
    else:
        logger.info("骨架已加载；LIVE_CALLS=%s；命令: python3 notifications_skeleton.py init-table", LIVE_CALLS)
