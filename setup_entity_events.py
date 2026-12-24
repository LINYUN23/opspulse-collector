#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""一次性：创建实体事件队列 + 订阅 5 个数据集（对每个 profile 执行）。"""
import json

import collectors_ads as cads
import entity_events as ee

cads._ENV = cads.load_env()


def main():
    env = cads._ENV
    url, arn = ee.ensure_event_queue(env)
    print("[OK] 事件队列:", url)
    print("     ARN:", arn)

    for profile_id in cads.load_profiles():
        print("=== profile %s ===" % profile_id)
        for ds in ee.ALL_DATASETS:
            status, text = ee.subscribe_dataset(ds, arn, profile_id)
            print("[%s] %s -> %s" % (status, ds, text[:300]))

    # 记录队列定位（供消费者读取）
    with open("/opt/opspulse/collector/.entity_events_queue.json", "w") as f:
        json.dump({"queueName": ee.QUEUE_NAME, "queueUrl": url,
                   "queueArn": arn, "region": ee.REGION}, f)
    print("[OK] 已保存 .entity_events_queue.json")


if __name__ == "__main__":
    main()
