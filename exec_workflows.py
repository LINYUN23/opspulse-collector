"""单条广告动作编排和只读预演。"""
from __future__ import annotations

from datetime import datetime, timezone

import collectors_ads as cads
import exec_actions
import exec_queue
from exec_models import FAILED, OK, UNKNOWN, AdsWriteError

BEFORE_REQUIRED = {"campaign_budget", "adgroup_bid", "keyword_bid", "target_bid"}


def load_action_gate(env):
    return {name.strip() for name in env.get("EXEC_ACTION_GATE", "").split(",") if name.strip()}


def _record(operation, *args, **kwargs):
    """仅重试一次受认领令牌保护的数据库操作。再次失败交给外层重连。"""
    try:
        operation(*args, **kwargs)
    except RuntimeError:
        # 队列用 RuntimeError 表示已失去认领权。
        raise
    except Exception:
        operation(*args, **kwargs)


def process_one(conn, cur, env, *, gate=None) -> str | None:
    item = exec_queue.claim_one(cur)
    if item is None:
        return None

    claim = {"qid": item["id"], "token": item["claim_token"]}
    action_type, payload = item["action_type"], item["payload"]

    def finish(status, summary, error_kind, http_status=None, result_payload=None):
        _record(exec_queue.persist_outcome, conn, cur, **claim, advice_id=item["advice_id"],
                status=status, summary=summary, error_kind=error_kind, http_status=http_status,
                result_payload=result_payload or {}, step=None)

    def retry(error_kind, summary, http_status=None):
        _record(exec_queue.retry_or_fail, cur, **claim, attempt=item["attempt"],
                error_kind=error_kind, summary=summary, http_status=http_status,
                now=datetime.now(timezone.utc))

    if gate is None:
        gate = load_action_gate(env)
    if action_type not in gate:
        finish(FAILED, "action gate closed", "gate_closed")
        return "gate_closed"
    if action_type in BEFORE_REQUIRED and payload.get("before") is None:
        finish(FAILED, "资金动作缺少 before，PR-1 不放行", "missing_before")
        return "missing_before"

    try:
        access_token = cads.get_token()
        client_id = env["OPS_LWA_CLIENT_ID"]
    except Exception:
        retry("auth_failed", "LWA authentication failed")
        return "auth_retry/failed"

    try:
        result = exec_actions.execute_action(
            action_type=action_type, payload=payload, access_token=access_token,
            client_id=client_id, profile_id=item["profile_id"],
        )
    except AdsWriteError as exc:
        if exc.may_have_applied:
            finish(UNKNOWN, str(exc), exc.api_code or "unresolved", exc.http_status)
            return "unknown"
        if exc.is_transient:
            retry(exc.api_code or "transient", str(exc), exc.http_status)
            return "retry"
        finish(FAILED, str(exc), exc.api_code, exc.http_status)
        return "failed"
    except Exception as exc:
        finish(UNKNOWN, type(exc).__name__, "unexpected")
        return "unknown"

    finish(OK, "ok", None, result.http_status, {"items": result.success})
    return "ok"


def dry_run_scan(cur):
    cur.execute("SELECT id, action_type, payload FROM sp_auto_exec_queue "
                "WHERE status='pending' ORDER BY id LIMIT 20")
    for qid, action_type, payload in cur.fetchall():
        try:
            req = exec_actions.build_request(action_type, payload)
        except Exception:
            print(f"[DRY-RUN] id={qid} action_type={action_type} unsupported")
        else:
            print(f"[DRY-RUN] id={qid} action_type={action_type} path={req['path']}")
