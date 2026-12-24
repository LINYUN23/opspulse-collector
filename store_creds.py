#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
按店铺读取亚马逊授权凭证（sp_amazon_auth），并维护授权状态。
凭证 refresh token 经 token_crypto 解密；连接 amazontracker 用 AT_* 配置。
默认不改变现有单店铺采集流程，仅在显式调用时生效。
"""
import os
import sys

import psycopg2

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import token_crypto  # noqa: E402


def _env(name, default=""):
    v = os.environ.get(name, "").strip()
    return v or default


def _connect():
    return psycopg2.connect(
        host=_env("RDS_HOST", "127.0.0.1"),
        port=int(_env("RDS_PORT", "15432")),
        dbname=_env("AT_DB", "amazontracker"),
        user=_env("AT_USER", "app_writer"),
        password=_env("AT_PASSWORD"),
    )


def get_store_credential(store_id, kind="spapi"):
    """返回凭证 dict；active 带解密 refresh_token，其余状态 refresh_token=None。无记录返回 None。"""
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(
            """SELECT lwa_client_id, refresh_token_cipher, status, key_version
               FROM sp_amazon_auth WHERE store_id=%s AND kind=%s""",
            (store_id, kind))
        row = cur.fetchone()
    finally:
        conn.close()
    if not row:
        return None
    client_id, cipher, status, key_version = row
    out = {"status": status, "client_id": client_id, "refresh_token": None,
           "key_version": key_version}
    if status == "active":
        out["refresh_token"], out["key_version"] = token_crypto.decrypt(cipher)
    return out


def list_active_stores(kind="spapi"):
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(
            """SELECT store_id FROM sp_amazon_auth
               WHERE kind=%s AND status='active' ORDER BY store_id""",
            (kind,))
        return [r[0] for r in cur.fetchall()]
    finally:
        conn.close()


def mark_status(store_id, kind, status, reason=None):
    """更新授权状态：expired（带原因）或 active（清错误、记校验时间）。"""
    conn = _connect()
    try:
        cur = conn.cursor()
        if status == "expired":
            cur.execute(
                """UPDATE sp_amazon_auth SET status='expired', fail_reason=%s,
                   updated_at=now() WHERE store_id=%s AND kind=%s""",
                (reason, store_id, kind))
        elif status == "active":
            cur.execute(
                """UPDATE sp_amazon_auth SET status='active', fail_reason=NULL,
                   last_verified_at=now(), updated_at=now()
                   WHERE store_id=%s AND kind=%s""",
                (store_id, kind))
        conn.commit()
    finally:
        conn.close()
