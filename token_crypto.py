#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
亚马逊 refresh token 对称加密（AES-256-GCM）。
密文二进制布局（与 Node 端 token-crypto.js 完全一致）：
  FORMAT_V(1) | KEY_V(1) | IV(12) | TAG(16) | CIPHERTEXT(...)
整体 base64 输出。密钥来自环境变量 AUTH_TOKEN_KEY（base64，32 字节）。
"""
import base64
import os

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

FORMAT_V = 1
IV_LEN = 12
TAG_LEN = 16


def _load_env_once():
    if os.environ.get("AUTH_TOKEN_KEY"):
        return
    p = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    try:
        for line in open(p, encoding="utf-8"):
            line = line.strip()
            if line.startswith("AUTH_TOKEN_KEY="):
                os.environ["AUTH_TOKEN_KEY"] = line.split("=", 1)[1].strip().strip('"').strip("'")
    except FileNotFoundError:
        pass


def _key():
    _load_env_once()
    raw = base64.b64decode(os.environ["AUTH_TOKEN_KEY"])
    if len(raw) != 32:
        raise ValueError("AUTH_TOKEN_KEY must decode to 32 bytes")
    return raw


def encrypt(plaintext, key_version=1):
    if isinstance(plaintext, str):
        plaintext = plaintext.encode("utf-8")
    iv = os.urandom(IV_LEN)
    sealed = AESGCM(_key()).encrypt(iv, plaintext, None)  # ciphertext || tag
    body, tag = sealed[:-TAG_LEN], sealed[-TAG_LEN:]
    blob = bytes([FORMAT_V, key_version]) + iv + tag + body
    return base64.b64encode(blob).decode("ascii")


def decrypt(cipher_b64):
    blob = base64.b64decode(cipher_b64)
    if blob[0] != FORMAT_V:
        raise ValueError("unsupported token cipher format %d" % blob[0])
    key_version = blob[1]
    iv = blob[2:2 + IV_LEN]
    tag = blob[2 + IV_LEN:2 + IV_LEN + TAG_LEN]
    body = blob[2 + IV_LEN + TAG_LEN:]
    pt = AESGCM(_key()).decrypt(iv, body + tag, None)
    return pt.decode("utf-8"), key_version
