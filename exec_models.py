"""广告写队列的状态、阶段与结果。"""
from __future__ import annotations

from dataclasses import dataclass

PENDING = "pending"
DISPATCHED = "dispatched"
OK = "ok"
UNKNOWN = "unknown"
FAILED = "failed"

AUTH = "auth"
CONNECT = "connect"
SEND = "send"
AWAIT_RESULT = "await_result"
PARSE = "parse"

MAX_ATTEMPT = 3
REAP_AFTER_SECONDS = 300
BACKOFF_BASE_SECONDS = 60


@dataclass
class AdsWriteError(Exception):
    """may_have_applied 为真时必须落 unknown，禁止重试。
    仅当它为假且 is_transient 为真时可退避重试，其余落 failed。
    """

    phase: str
    message: str
    http_status: int | None = None
    api_code: str | None = None
    retry_after: float | None = None
    request_id: str | None = None
    may_have_applied: bool = False
    is_transient: bool = False
    resource: str | None = None
    step: str | None = None

    def __str__(self):
        return (f"{self.phase} HTTP={self.http_status} code={self.api_code} "
                f"{self.message}")


@dataclass
class WriteResult:
    http_status: int
    resource: str
    success: list
    request_id: str | None = None
    raw: dict | None = None
