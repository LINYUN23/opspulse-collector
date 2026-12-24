#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
entity_events.py — 实体变更事件层公共模块（Marketing Stream v1 messaging）

数据集（5 个，均 POST /streams/subscriptions，SQS 直接 JSON 通知）：
- 4 个 campaign-management：campaigns/adgroups/ads/targets
- budget-usage：预算消耗（每变化 5% 通知）

包含：数据集定义、事件队列创建/订阅、事件表/自我变更表/冷静期表 DDL。
认证复用 collectors_ads.ads_request（refresh_token 换 access_token）。
"""
import json
import uuid

import boto3

import collectors_ads as cads

REGION = "us-east-1"
QUEUE_NAME = "opspulse-entity-events"

# Stream 投递服务角色（与现有队列一致）
PUBLISHER_ROLE = "arn:aws:iam::926844853897:role/PublisherRole"
REVIEWER_ROLE = "arn:aws:iam::926844853897:role/ReviewerRole"

# 数据集 -> 实体类型
DATASET_ENTITY = {
    "ads-campaign-management-campaigns": "campaign",
    "ads-campaign-management-adgroups": "adgroup",
    "ads-campaign-management-ads": "ad",
    "ads-campaign-management-targets": "target",
    "budget-usage": "budget",
}
ALL_DATASETS = list(DATASET_ENTITY.keys())

# 人工变更冷静期（分钟）
COOLDOWN_MINUTES = 30
# 自我变更意图匹配窗口（分钟）：执行器写 API 后，事件应在此窗口内到达
SELF_MATCH_MINUTES = 10


# ---------------------------------------------------------------- 表结构

DDL_EVENTS = """
CREATE TABLE IF NOT EXISTS ops_ads_entity_change_events (
  event_key      CHAR(32) PRIMARY KEY,
  profile_id     BIGINT,
  ad_channel     TEXT,
  entity_type    TEXT,
  entity_id      TEXT,
  campaign_id    TEXT,
  ad_group_id    TEXT,
  change_type    TEXT,
  source         TEXT NOT NULL DEFAULT 'MANUAL',
  new_value      TEXT,
  previous_value TEXT,
  event_time     TIMESTAMPTZ,
  raw            JSONB,
  received_at    TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_ece_entity ON ops_ads_entity_change_events(entity_id, event_time);
CREATE INDEX IF NOT EXISTS idx_ece_profile ON ops_ads_entity_change_events(profile_id, ad_channel);
CREATE INDEX IF NOT EXISTS idx_ece_source ON ops_ads_entity_change_events(source, event_time);
"""

DDL_SELF = """
CREATE TABLE IF NOT EXISTS ops_ads_self_action_log (
  id           BIGSERIAL PRIMARY KEY,
  profile_id   BIGINT,
  ad_channel   TEXT,
  entity_type  TEXT,
  entity_id    TEXT,
  change_type  TEXT,
  new_value    TEXT,
  action_at    TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_self_entity ON ops_ads_self_action_log(entity_id, action_at);
CREATE INDEX IF NOT EXISTS idx_self_match ON ops_ads_self_action_log(entity_id, change_type, action_at);
"""

DDL_COOLDOWN = """
CREATE TABLE IF NOT EXISTS ops_ads_entity_cooldown (
  profile_id     BIGINT NOT NULL,
  ad_channel     TEXT NOT NULL,
  entity_type    TEXT NOT NULL,
  entity_id      TEXT NOT NULL,
  cooldown_until TIMESTAMPTZ NOT NULL,
  reason         TEXT,
  updated_at     TIMESTAMPTZ DEFAULT now(),
  PRIMARY KEY (profile_id, ad_channel, entity_type, entity_id)
);
"""

ALL_DDL = [DDL_EVENTS, DDL_SELF, DDL_COOLDOWN]


# ---------------------------------------------------------------- AWS 资源

def aws_clients(env):
    kw = dict(region_name=REGION,
              aws_access_key_id=env["AWS_ACCESS_KEY_ID"],
              aws_secret_access_key=env["AWS_SECRET_ACCESS_KEY"])
    return boto3.client("sqs", **kw), boto3.client("sts", **kw)


def ensure_event_queue(env):
    """创建实体事件队列并附加 Stream 投递策略，返回队列 URL/ARN。"""
    sqs, _ = aws_clients(env)
    r = sqs.create_queue(QueueName=QUEUE_NAME,
                         Attributes={"VisibilityTimeout": "300"})
    url = r["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=url,
                                   AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {"Sid": "AllowDeliveryServiceNotifications", "Effect": "Allow",
             "Principal": {"AWS": PUBLISHER_ROLE},
             "Action": "sqs:SendMessage", "Resource": arn},
            {"Sid": "AllowDeliveryServiceValidation", "Effect": "Allow",
             "Principal": {"AWS": REVIEWER_ROLE},
             "Action": ["sqs:GetQueueAttributes", "sqs:GetQueueUrl"], "Resource": arn},
        ],
    }
    sqs.set_queue_attributes(QueueUrl=url, Attributes={"Policy": json.dumps(policy)})
    return url, arn


# 订阅资源的 vendor 媒体类型（onboarding 文档规定）
SUBSCRIPTION_CT = "application/vnd.MarketingStreamSubscriptions.StreamSubscriptionResource.v1.0+json"


def subscribe_dataset(dataset_id, queue_arn, profile_id):
    """POST /streams/subscriptions（v1），clientRequestToken 幂等。返回 (status, text)。

    v1 端点使用扁平 destinationArn 字段（onboarding 标准格式）。
    """
    body = {
        "clientRequestToken": str(uuid.uuid4()),
        "dataSetId": dataset_id,
        "notes": "OpsPulse entity events %s" % dataset_id,
        "destinationArn": queue_arn,
    }
    r = cads.ads_request("POST", "/streams/subscriptions", body=body,
                         profile_id=profile_id, content_type=SUBSCRIPTION_CT,
                         accept=SUBSCRIPTION_CT)
    return r.status_code, r.text
