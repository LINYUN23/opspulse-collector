#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 采集器认证模块（基于 Step 8 已验证链路固化）
职责：LWA access_token 缓存 / STS AssumeRole / SigV4 签名 / 统一请求 + 限流退避
凭证从环境变量读取（.env，权限 600），禁止硬编码
"""
import datetime
import hashlib
import hmac as _hmac
import json
import os
import time
import urllib.parse
import urllib.request
import urllib.error

import boto3

def _load_env_file(path):
    """自动加载同目录 .env（一行一条 KEY=value，值可带引号）"""
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip()
                if k and not os.environ.get(k):
                    os.environ[k] = v.strip().strip(chr(34)).strip(chr(39))
    except FileNotFoundError:
        pass

_load_env_file(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

LWA_TOKEN_URL = "https://api.amazon.com/auth/o2/token"
SERVICE = "execute-api"
REGION_BY_ENV = {"na": "us-east-1", "eu": "eu-west-1", "fe": "us-west-2"}
ENDPOINT_BY_ENV = {
    "na": "sellingpartnerapi-na.amazon.com",
    "eu": "sellingpartnerapi-eu.amazon.com",
    "fe": "sellingpartnerapi-fe.amazon.com",
}


def _env(name, required=True):
    v = os.environ.get(name, "").strip()
    if required and not v:
        raise RuntimeError("缺少环境变量 %s" % name)
    return v


class _TokenCache:
    def __init__(self):
        self.access_token = None
        self.expires_at = 0

    def get(self):
        if self.access_token and time.time() < self.expires_at - 60:
            return self.access_token
        return None

    def set(self, token, expires_in):
        self.access_token = token
        self.expires_at = time.time() + int(expires_in)


_token_cache = _TokenCache()

# 多店铺上下文：默认 None（走 .env 单店铺）；set_store_context 后按店铺 refresh token
_store_ctx = None


def set_store_context(store_id):
    """切换到指定店铺的有效授权凭证（从 sp_amazon_auth 读取）。"""
    import store_creds
    cred = store_creds.get_store_credential(store_id, "spapi")
    if not cred or cred.get("status") != "active" or not cred.get("refresh_token"):
        raise RuntimeError("店铺 %s 未完成有效 SP-API 授权，无法采集" % store_id)
    global _store_ctx
    _store_ctx = {"store_id": store_id,
                  "refresh_token": cred["refresh_token"],
                  "client_id": cred["client_id"]}
    _token_cache.access_token = None
    return _store_ctx


def clear_store_context():
    global _store_ctx
    _store_ctx = None
    _token_cache.access_token = None


def get_access_token():
    cached = _token_cache.get()
    if cached:
        return cached
    if _store_ctx:
        refresh = _store_ctx["refresh_token"]
        client_id = _store_ctx["client_id"]
    else:
        refresh = _env("SP_REFRESH_TOKEN")
        client_id = _env("SP_CLIENT_ID")
    data = urllib.parse.urlencode({
        "grant_type": "refresh_token",
        "refresh_token": refresh,
        "client_id": client_id,
        "client_secret": _env("SP_CLIENT_SECRET"),
        "scope": "selling-partner-api",
    }).encode()
    req = urllib.request.Request(LWA_TOKEN_URL, data=data)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            body = json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        err_body = e.read().decode()[:300]
        # refresh token 失效：标记该店 expired，前端提示重新授权
        if _store_ctx and (e.code in (400, 401) or "invalid_grant" in err_body):
            import store_creds
            store_creds.mark_status(_store_ctx["store_id"], "spapi", "expired", err_body)
        raise
    if "access_token" not in body:
        raise RuntimeError("LWA 换 token 失败: %s" % json.dumps(body)[:300])
    _token_cache.set(body["access_token"], body.get("expires_in", 3600))
    return body["access_token"]


def _assume_role():
    sts = boto3.client(
        "sts",
        aws_access_key_id=_env("SP_AWS_ACCESS_KEY"),
        aws_secret_access_key=_env("SP_AWS_SECRET_KEY"),
        region_name=_env("SP_AWS_REGION", required=False) or "us-east-1",
    )
    resp = sts.assume_role(RoleArn=_env("SP_ROLE_ARN"), RoleSessionName="opspulse-collector")
    c = resp["Credentials"]
    return c["AccessKeyId"], c["SecretAccessKey"], c["SessionToken"]


def _hmac_sha256(key, msg):
    return _hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


class _RateLimited(Exception):
    def __init__(self, retry_after):
        super().__init__("429 限流，等待 %ss" % retry_after)
        self.retry_after = retry_after


class _ServerError(Exception):
    def __init__(self, status, detail):
        super().__init__("HTTP %s: %s" % (status, detail[:300]))


def _sign_and_call(method, path, env, headers=None, payload=None):
    region = REGION_BY_ENV[env]
    host = ENDPOINT_BY_ENV[env]
    ak, sk, st = _assume_role()
    token = get_access_token()
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    body = b"" if payload is None else json.dumps(payload).encode()
    payload_hash = hashlib.sha256(body).hexdigest()
    h = {
        "host": host,
        "x-amz-access-token": token,
        "x-amz-date": amz_date,
        "content-type": "application/json",
    }
    if headers:
        h.update(headers)
    ch = "".join("%s:%s\n" % (k.lower(), str(v).strip()) for k, v in sorted(h.items()))
    sh = ";".join(sorted(k.lower() for k in h))
    canonical_request = "%s\n%s\n\n%s\n%s\n%s" % (method, path, ch, sh, payload_hash)
    scope = "%s/%s/%s/aws4_request" % (date_stamp, region, SERVICE)
    sts_str = "AWS4-HMAC-SHA256\n%s\n%s\n%s" % (
        amz_date,
        scope,
        hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
    )
    k_date = _hmac_sha256(("AWS4" + sk).encode("utf-8"), date_stamp)
    k_region = _hmac_sha256(k_date, region)
    k_service = _hmac_sha256(k_region, SERVICE)
    k_signing = _hmac_sha256(k_service, "aws4_request")
    signature = _hmac.new(k_signing, sts_str.encode("utf-8"), hashlib.sha256).hexdigest()
    h["authorization"] = "AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s" % (
        ak, scope, sh, signature)
    h["x-amz-security-token"] = st

    import urllib3
    http = urllib3.PoolManager()
    resp = http.request(method, "https://%s%s" % (host, path), headers=h, body=body, timeout=60)
    if resp.status == 429:
        raise _RateLimited(int(resp.headers.get("Retry-After", "30") or 30))
    if resp.status >= 500:
        raise _ServerError(resp.status, resp.data[:300].decode("utf-8", "ignore"))
    return resp.status, resp.data.decode("utf-8")


def sp_request(method, path, env="na", headers=None, payload=None, max_retries=4):
    """统一入口：自动换 token / 签名 / 限流退避（429 Retry-After、5xx 指数退避）"""
    last_err = None
    for attempt in range(max_retries):
        try:
            return _sign_and_call(method, path, env, headers=headers, payload=payload)
        except _RateLimited as e:
            last_err = e
            time.sleep(e.retry_after)
        except _ServerError as e:
            last_err = e
            time.sleep(2 ** attempt * 5)
    raise last_err


def sp_get(path, env="na", headers=None):
    return sp_request("GET", path, env=env, headers=headers)


def sp_post(path, env="na", headers=None, payload=None):
    return sp_request("POST", path, env=env, headers=headers, payload=payload)
