#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Marketing Stream v2 基础设施：S3 投递桶 + SQS 通知队列（us-east-1）+ 官方 IAM policy"""
import json
import boto3

ENV_PATH = "/opt/opspulse/collector/.env"
REGION = "us-east-1"
BUCKET = "opspulse-stream-968438785585"
QUEUE = "opspulse-stream-notifications"
PUBLISHER_ROLE = "arn:aws:iam::926844853897:role/PublisherRole"
REVIEWER_ROLE = "arn:aws:iam::926844853897:role/ReviewerRole"

def load_env():
    env = {}
    for line in open(ENV_PATH):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip("\"'")
    return env

env = load_env()
ak = env.get("AWS_ACCESS_KEY_ID"); sk = env.get("AWS_SECRET_ACCESS_KEY")
if not ak or not sk:
    print("FATAL: .env 缺 AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY"); raise SystemExit(1)

s3 = boto3.client("s3", region_name=REGION, aws_access_key_id=ak, aws_secret_access_key=sk)
sqs = boto3.client("sqs", region_name=REGION, aws_access_key_id=ak, aws_secret_access_key=sk)

# --- S3 投递桶 ---
try:
    s3.create_bucket(Bucket=BUCKET)
    print("[OK] bucket created:", BUCKET)
except s3.exceptions.BucketAlreadyOwnedByYou:
    print("[OK] bucket exists:", BUCKET)

bucket_arn = "arn:aws:s3:::%s" % BUCKET
policy = {
    "Version": "2012-10-17",
    "Statement": [
        {"Sid": "AllowDeliveryServiceWrite", "Effect": "Allow",
         "Principal": {"AWS": PUBLISHER_ROLE},
         "Action": ["s3:PutObject"], "Resource": bucket_arn + "/*"},
        {"Sid": "AllowDeliveryServiceValidation", "Effect": "Allow",
         "Principal": {"AWS": REVIEWER_ROLE},
         "Action": ["s3:ListBucket"], "Resource": bucket_arn,
         "Condition": {"StringNotLike": {"s3:prefix": ["*"]}}},
    ],
}
s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
print("[OK] bucket policy attached")

# --- SQS 通知队列 ---
r = sqs.create_queue(QueueName=QUEUE, Attributes={"VisibilityTimeout": "300"})
url = r["QueueUrl"]
arn_resp = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])
queue_arn = arn_resp["Attributes"]["QueueArn"]
qpolicy = {
    "Version": "2012-10-17",
    "Statement": [
        {"Sid": "AllowDeliveryServiceNotifications", "Effect": "Allow",
         "Principal": {"AWS": PUBLISHER_ROLE},
         "Action": ["sqs:SendMessage"], "Resource": queue_arn},
        {"Sid": "AllowDeliveryServiceValidation", "Effect": "Allow",
         "Principal": {"AWS": REVIEWER_ROLE},
         "Action": ["sqs:GetQueueAttributes"], "Resource": queue_arn},
    ],
}
sqs.set_queue_attributes(QueueUrl=url, Attributes={"Policy": json.dumps(qpolicy)})
print("[OK] queue:", queue_arn)

out = {"bucket": BUCKET, "bucketArn": bucket_arn, "queueArn": queue_arn, "region": REGION}
with open("/opt/opspulse/collector/.stream_v2_destination.json", "w") as f:
    json.dump(out, f, ensure_ascii=False)
print("saved to .stream_v2_destination.json")
