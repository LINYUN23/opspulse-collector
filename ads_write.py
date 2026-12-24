"""广告写入专用通道。每次调用只发送一次，由上层决定如何落账。"""
from math import isfinite
from urllib.parse import urlsplit

import requests
from requests import exceptions
from requests.adapters import HTTPAdapter
from requests.structures import CaseInsensitiveDict

from exec_models import AWAIT_RESULT, CONNECT, PARSE, SEND, AdsWriteError, WriteResult


def build_write_session():
    session = requests.Session()
    for scheme in ("http://", "https://"):
        session.mount(scheme, HTTPAdapter(max_retries=0))
    return session


WRITE_SESSION = build_write_session()


def build_headers(token, client_id, profile_id, content_type, accept=None):
    headers = {
        "Authorization": f"Bearer {token}",
        "Amazon-Advertising-API-ClientId": client_id,
        "Content-Type": content_type,
        "Accept": accept or content_type,
    }
    if profile_id is not None and str(profile_id).strip():
        headers["Amazon-Advertising-API-Scope"] = str(profile_id)
    return headers


def write_once(*, method, url, headers, body, timeout=(10, 60)):
    """用端点路径标识资源，避免将查询参数写入结果。"""
    resource = urlsplit(url).path
    try:
        resp = WRITE_SESSION.request(
            method, url, headers=headers, json=body, timeout=timeout, allow_redirects=False
        )
    except Exception as exc:
        raise classify_exception(exc, resource) from exc
    return classify_response(resp, resource)


def classify_exception(exc, resource):
    """返回供调用方抛出的结构化异常。"""
    message = type(exc).__name__
    # ConnectTimeout 也是 ConnectionError。按约定，连接、TLS 握手或代理
    # 建连失败视为尚未发到 Amazon，只有这些连接阶段错误允许退避。
    if isinstance(exc, (exceptions.ConnectTimeout, exceptions.SSLError, exceptions.ProxyError)):
        return AdsWriteError(CONNECT, message, resource=resource, is_transient=True)
    # 等待响应超时时写入可能已生效。其余 ConnectionError 可能是发送后
    # 断连，与无法判定阶段的其他异常一样，保守进入 unknown。
    phase = AWAIT_RESULT if isinstance(exc, exceptions.ReadTimeout) else SEND
    return AdsWriteError(phase, message, resource=resource, may_have_applied=True)


def _error_code(item):
    if not isinstance(item, dict):
        return None
    code = item.get("code") or item.get("errorType")
    if code is not None:
        return str(code)
    errors = item.get("errors")
    if isinstance(errors, list) and errors:
        return _error_code(errors[0])
    return None


def _extract_v3(body):
    """提取包装体或裸 success/error，以及旧端点 responses/code 中的结果。"""
    if not isinstance(body, dict):
        return [], []
    blocks = [node for node in (body, *body.values())
              if isinstance(node, dict) and ("success" in node or "error" in node)]
    if blocks:
        successes, errors = [], []
        for block in blocks:
            good, bad = block.get("success", []), block.get("error", [])
            if not isinstance(good, list) or not isinstance(bad, list):
                return [], [block]
            if any(not isinstance(item, dict) for item in good):
                return [], [block]
            successes.extend(good)
            errors.extend(bad)
        return successes, errors

    items = body.get("responses", [body] if "code" in body else [])
    if not isinstance(items, list):
        return [], []
    successes, errors = [], []
    for item in items:
        # 缺少明确的 SUCCESS 也不能确认整批写入完成。
        if isinstance(item, dict) and str(item.get("code")).upper() == "SUCCESS":
            successes.append(item)
        else:
            errors.append(item)
    return successes, errors


def classify_response(resp, resource):
    """仅确认完整成功的结果，其他响应抛出 AdsWriteError。"""
    status = resp.status_code
    headers = CaseInsensitiveDict(resp.headers)
    request_id = headers.get("x-amzn-requestid") or headers.get("x-amz-rid")
    try:
        delay = float(headers.get("Retry-After", ""))
        retry_after = delay if isfinite(delay) and delay >= 0 else None
    except (ValueError, TypeError):
        retry_after = None

    def error(phase, message, code=None, *, applied=True, transient=False):
        return AdsWriteError(
            phase, message, http_status=status, api_code=code, request_id=request_id,
            retry_after=retry_after, resource=resource, may_have_applied=applied,
            is_transient=transient,
        )

    if status in (307, 308):
        # 禁止跟随重定向重提交，需显式只读核对，不能自动重放。
        raise error(SEND, "未跟随重定向", "redirect_not_followed", applied=False)
    if status == 429:
        raise error(SEND, "请求限流", applied=False, transient=True)
    if 400 <= status < 500:
        try:
            code = _error_code(resp.json())
        except ValueError:
            code = None
        raise error(PARSE, "请求被拒绝", code, applied=False)
    if not 200 <= status < 300:
        # 5xx 及其他未约定响应不能证明远端没有写入。
        raise error(AWAIT_RESULT, "无法确认远端执行结果")
    if status == 202:
        raise error(AWAIT_RESULT, "已受理，结果未完成", "accepted_pending")
    try:
        body = resp.json()
    except ValueError as exc:
        raise error(PARSE, "响应不是完整 JSON") from exc
    if status not in (200, 201, 207):
        raise error(PARSE, "无法确认写入完成")
    success, errors = _extract_v3(body)
    if errors:
        raise error(PARSE, "写入结果含错误项", _error_code(errors[0]))
    if not success:
        raise error(PARSE, "没有明确成功项")
    return WriteResult(status, resource, success, request_id, body)
