"""广告执行队列。调用方负责连接，落账函数独占一次短事务。"""
from __future__ import annotations

import json
import uuid
from collections.abc import Mapping
from datetime import datetime, timedelta

from exec_models import (
    AUTH, BACKOFF_BASE_SECONDS, CONNECT, DISPATCHED, FAILED, MAX_ATTEMPT,
    OK, PENDING, UNKNOWN,
)


def aggregate_advice_status(statuses: list[str]) -> str | None:
    if not statuses:
        return None
    if UNKNOWN in statuses:
        return UNKNOWN
    if PENDING in statuses or DISPATCHED in statuses:
        return "queued"
    if FAILED in statuses:
        return FAILED
    if all(status == OK for status in statuses):
        return "executed"
    raise ValueError("队列状态无效")


def backoff_seconds(attempt: int) -> float:
    return float(BACKOFF_BASE_SECONDS * 2 ** max(attempt - 1, 0))


def compute_next_run(attempt: int, now: datetime, jitter: float = 0.0) -> datetime:
    return now + timedelta(seconds=backoff_seconds(attempt) + jitter)


def reap_decision(dispatch_phase: str | None, step: str | None) -> str:
    return PENDING if dispatch_phase in (AUTH, CONNECT) and not step else UNKNOWN


CLAIM_SQL = """
WITH picked AS (
  SELECT id FROM sp_auto_exec_queue
  WHERE status='pending' AND next_run_at <= now() AND attempt < %s
  ORDER BY next_run_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
)
UPDATE sp_auto_exec_queue q SET status='dispatched', attempt=q.attempt+1,
       dispatched_at=now(), claim_token=%s, lease_until=now()+interval '300 seconds',
       dispatch_phase='claimed', updated_at=now()
FROM picked WHERE q.id=picked.id AND q.status='pending'
RETURNING q.id, q.owner_user_id, q.store_id, q.advice_id, q.profile_id,
          q.action_type, q.payload, q.attempt, q.claim_token, q.dedup_key
"""

REAP_CANDIDATE_SQL = """
SELECT id, step, dispatch_phase FROM sp_auto_exec_queue
 WHERE status='dispatched' AND lease_until < now()
"""

REAP_UPDATE_SQL = """
UPDATE sp_auto_exec_queue SET status=%s, claim_token=NULL,
       next_run_at = CASE WHEN %s='pending' THEN now() ELSE next_run_at END,
       last_error_kind='lease_expired', updated_at=now()
 WHERE id=%s AND status='dispatched'
"""

OUTCOME_QUEUE_SQL = """
UPDATE sp_auto_exec_queue
   SET status=%s, result_payload=%s::jsonb, api_summary=%s,
       last_error_kind=%s, last_http_status=%s, step=%s,
       executed_at = CASE WHEN %s='ok' THEN now() ELSE executed_at END,
       updated_at=now()
 WHERE id=%s AND status='dispatched' AND claim_token=%s
 RETURNING id
"""

LOCK_ADVICE_SQL = "SELECT id FROM sp_advice_log WHERE id=%s FOR UPDATE"
QUEUE_STATUSES_SQL = "SELECT status FROM sp_auto_exec_queue WHERE advice_id=%s"
UPDATE_ADVICE_SQL = """
UPDATE sp_advice_log SET status=%s,
       executed_at = CASE WHEN %s='executed' THEN now() ELSE executed_at END,
       updated_at=now()
 WHERE id=%s
"""

RETRY_PENDING_SQL = """
UPDATE sp_auto_exec_queue
   SET status='pending', claim_token=NULL, next_run_at=%s, last_error_kind=%s,
       last_http_status=%s, api_summary=%s, updated_at=now()
 WHERE id=%s AND status='dispatched' AND claim_token=%s
"""

_FAILURE_CONTEXT_SQL = """
SELECT advice_id, step FROM sp_auto_exec_queue
 WHERE id=%s AND status='dispatched' AND claim_token=%s
"""

_CLAIM_COLUMNS = (
    "id", "owner_user_id", "store_id", "advice_id", "profile_id",
    "action_type", "payload", "attempt", "claim_token", "dedup_key",
)
_LOST_CLAIM = "丧失认领权，停止落账"


def _row_dict(row, columns):
    # RealDictCursor 按列名取值，普通 cursor 的 tuple 按 SELECT / RETURNING 顺序映射。
    return dict(row) if isinstance(row, Mapping) else dict(zip(columns, row))


def claim_one(cur, max_attempt=MAX_ATTEMPT, token=None) -> dict | None:
    # psycopg2 未注册 UUID 适配器时也可绑定字符串。
    if token is None:
        token = uuid.uuid4()
    cur.execute(CLAIM_SQL, (max_attempt, str(token)))
    row = cur.fetchone()
    return None if row is None else _row_dict(row, _CLAIM_COLUMNS)


def reap_expired(cur) -> dict:
    counts = {"to_unknown": 0, "to_pending": 0}
    cur.execute(REAP_CANDIDATE_SQL)
    for row in cur.fetchall():
        item = _row_dict(row, ("id", "step", "dispatch_phase"))
        target = reap_decision(item["dispatch_phase"], item["step"])
        cur.execute(REAP_UPDATE_SQL, (target, target, item["id"]))
        if cur.rowcount == 1:
            counts["to_" + target] += 1
    return counts


def persist_outcome(conn, cur, *, qid, token, status, result_payload, summary,
                    error_kind, http_status, step, advice_id):
    """锁父行后落账并聚合。失败时只重试落账，调用方应提供无其他工作的连接。"""
    payload = json.dumps(result_payload, ensure_ascii=False) if result_payload is not None else None
    autocommit = conn.autocommit
    if autocommit:
        conn.autocommit = False
    try:
        if advice_id is not None:
            cur.execute(LOCK_ADVICE_SQL, (advice_id,))
        cur.execute(OUTCOME_QUEUE_SQL, (
            status, payload, summary, error_kind, http_status, step, status, qid, str(token),
        ))
        if cur.rowcount != 1:
            raise RuntimeError(_LOST_CLAIM)
        if advice_id is not None:
            cur.execute(QUEUE_STATUSES_SQL, (advice_id,))
            statuses = [_row_dict(row, ("status",))["status"] for row in cur.fetchall()]
            aggregate = aggregate_advice_status(statuses)
            if aggregate is not None:
                cur.execute(UPDATE_ADVICE_SQL, (aggregate, aggregate, advice_id))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        if autocommit:
            conn.autocommit = True


def retry_or_fail(cur, *, qid, token, attempt, error_kind, http_status, summary,
                  now, jitter=0.0):
    """仅用于确定未生效的瞬时错误。"""
    if attempt >= MAX_ATTEMPT:
        # 只读上下文，不提前锁队列行。落账时仍需重新校验所有权。
        cur.execute(_FAILURE_CONTEXT_SQL, (qid, str(token)))
        row = cur.fetchone()
        if row is None:
            raise RuntimeError(_LOST_CLAIM)
        context = _row_dict(row, ("advice_id", "step"))
        return persist_outcome(
            cur.connection, cur, qid=qid, token=token, status=FAILED,
            result_payload=None, summary=summary, error_kind=error_kind,
            http_status=http_status, step=context["step"], advice_id=context["advice_id"],
        )

    cur.execute(RETRY_PENDING_SQL, (
        compute_next_run(attempt, now, jitter), error_kind, http_status, summary, qid, str(token),
    ))
    if cur.rowcount != 1:
        raise RuntimeError(_LOST_CLAIM)
