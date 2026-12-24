#!/usr/bin/env python3
"""广告执行队列轮询入口。EXEC_DRY_RUN=1 时仅预演请求路由。"""
import os
import sys
import time
import traceback

import psycopg2

import collectors_ads as cads
import exec_queue
import exec_workflows

ENV_PATH = "/opt/opspulse/collector/.env"
DRY_RUN = os.environ.get("EXEC_DRY_RUN") == "1"


def load_env():
    env = {}
    with open(ENV_PATH, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def open_conn(env):
    conn = psycopg2.connect(
        host=env["AT_HOST"] if env.get("AT_HOST") else env["RDS_HOST"],
        port=env.get("AT_PORT") or env["RDS_PORT"],
        dbname=env["AT_DB"], user=env["AT_USER"], password=env["AT_PASSWORD"],
        connect_timeout=20,
        keepalives=1, keepalives_idle=60, keepalives_interval=15, keepalives_count=4)
    conn.autocommit = True
    return conn, conn.cursor()


def main():
    env = load_env()
    cads._ENV = env
    gate = None if DRY_RUN else exec_workflows.load_action_gate(env)
    conn = None
    while True:
        try:
            if conn is None:
                conn, cur = open_conn(env)
                print("[executor] connected dry_run=%s" % DRY_RUN)
            if DRY_RUN:
                exec_workflows.dry_run_scan(cur)
            else:
                exec_queue.reap_expired(cur)
                while exec_workflows.process_one(conn, cur, env, gate=gate) is not None:
                    pass
            time.sleep(30)
        except Exception:
            traceback.print_exc()
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    traceback.print_exc()
                conn = None
            time.sleep(5)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
