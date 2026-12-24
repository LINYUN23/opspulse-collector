"""仅用于本机 execiso 隔离库。每个用例会清空队列和建议表。"""
import json
import unittest
import uuid
from datetime import timedelta
from unittest.mock import patch

try:
    import psycopg2
    from psycopg2.errors import UniqueViolation
except ImportError:
    psycopg2 = None

import exec_queue as queue
from exec_models import (
    AUTH, CONNECT, DISPATCHED, FAILED, MAX_ATTEMPT, OK, PENDING, SEND, UNKNOWN,
    WriteResult,
)

PAYLOAD = {"keywordId": 5, "bid": 1.5, "before": 1}
ITEMS = [{"keywordId": 5}]


def connect():
    return psycopg2.connect(host="localhost", port=55432, dbname="execiso", user="postgres",
                            connect_timeout=2, options="-c search_path=public -c lock_timeout=2s")


def available():
    if psycopg2 is None:
        return False
    try:
        connect().close()
    except psycopg2.OperationalError:
        return False
    return True


@unittest.skipUnless(available(), "需要 psycopg2 和 localhost:55432/execiso 隔离库")
class PgIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.conn = connect()
        self.addCleanup(self.conn.close)
        self.conn.autocommit = True
        self.cur = self.conn.cursor()
        self.addCleanup(self.cur.close)
        self.cur.execute("TRUNCATE public.sp_auto_exec_queue, public.sp_advice_log")
        self.advice_id = self.one("""
            INSERT INTO sp_advice_log
                (owner_user_id, store_id, run_date, run_kind, obj_type, obj_key, rule_no, status)
            VALUES (1, 2, current_date, 'daily', 'skag-term', 'kw5', 'R6.1', 'queued')
            RETURNING id
        """)[0]

    def one(self, sql, *args):
        self.cur.execute(sql, args)
        row = self.cur.fetchone()
        self.assertIsNotNone(row)
        return row

    def enqueue(self, key="kw5", *, attempt=0, status=PENDING, delay=-60):
        return self.one("""
            INSERT INTO sp_auto_exec_queue
                (owner_user_id, store_id, advice_id, profile_id, action_type, payload,
                 dedup_key, attempt, status, next_run_at)
            VALUES (1, 2, %s, 4, 'keyword_bid', %s::jsonb, %s, %s, %s,
                    now() + %s * interval '1 second')
            RETURNING id
        """, self.advice_id, json.dumps(PAYLOAD), key, attempt, status, delay)[0]

    def claim(self, qid):
        item = queue.claim_one(self.cur)
        self.assertIsNotNone(item)
        self.assertEqual(item["id"], qid)
        return item

    def parent(self):
        return self.one("SELECT status, executed_at FROM sp_advice_log WHERE id=%s", self.advice_id)

    def snapshot(self):
        self.cur.execute("SELECT * FROM sp_auto_exec_queue ORDER BY id")
        rows = self.cur.fetchall()
        self.cur.execute("SELECT * FROM sp_advice_log ORDER BY id")
        return rows, self.cur.fetchall()

    def persist(self, item, status=OK):
        queue.persist_outcome(
            self.conn, self.cur, qid=item["id"], token=item["claim_token"], status=status,
            result_payload={"items": ITEMS} if status == OK else {}, summary=status,
            error_kind=None if status == OK else "error", http_status=207, step=None,
            advice_id=item["advice_id"],
        )

    def retry(self, item, now):
        queue.retry_or_fail(self.cur, qid=item["id"], token=item["claim_token"],
                            attempt=item["attempt"], error_kind="limited", http_status=429,
                            summary="later", now=now)

    def expire(self, phase, step=None):
        qid = self.enqueue(phase)
        self.claim(qid)
        self.cur.execute("""
            UPDATE sp_auto_exec_queue SET dispatch_phase=%s, step=%s,
                   lease_until=now()-interval '1 second', next_run_at=now()-interval '1 hour'
             WHERE id=%s
        """, (phase, step, qid))
        return qid

    def test_p01_claim_due(self):
        qid = self.enqueue()
        item = self.claim(qid)
        self.assertTrue(item["claim_token"])
        self.assertEqual(item["attempt"], 1)
        row = self.one("""
            SELECT status, attempt, claim_token, lease_until > now(), dispatch_phase
              FROM sp_auto_exec_queue WHERE id=%s
        """, qid)
        self.assertEqual(row, (DISPATCHED, 1, item["claim_token"], True, "claimed"))

    def test_p02_future(self):
        self.enqueue(delay=3600)
        before = self.snapshot()
        self.assertIsNone(queue.claim_one(self.cur))
        self.assertEqual(self.snapshot(), before)

    def test_p03_exhausted(self):
        self.enqueue(attempt=MAX_ATTEMPT)
        before = self.snapshot()
        self.assertIsNone(queue.claim_one(self.cur))
        self.assertEqual(self.snapshot(), before)

    def test_p04_skip_locked(self):
        first = self.enqueue("first", delay=-120)
        second = self.enqueue("second")
        self.conn.autocommit = False
        self.claim(first)  # 保持事务未提交，另一连接仍能看到第一行的 pending 版本。
        other = connect()
        self.addCleanup(other.close)
        with other, other.cursor() as cur:
            item = queue.claim_one(cur)
            self.assertIsNotNone(item)
            self.assertEqual(item["id"], second)
        self.conn.commit()
        self.assertEqual(self.one("SELECT count(*) FROM sp_auto_exec_queue WHERE status='dispatched'"),
                         (2,))

    def test_p05_active_intent_unique(self):
        for status in (PENDING, DISPATCHED, UNKNOWN):
            with self.subTest(status=status):
                self.enqueue(status, status=status)
                with self.assertRaises(UniqueViolation) as caught:
                    self.enqueue(status)
                self.assertEqual(caught.exception.diag.constraint_name, "uq_auto_exec_active_intent")
                self.enqueue(status + "-other")

    def test_p06_terminal_releases_intent(self):
        for status in (OK, FAILED):
            with self.subTest(status=status):
                qid = self.enqueue(status)
                self.persist(self.claim(qid), status)
                self.assertNotEqual(self.enqueue(status, delay=3600), qid)

    def test_p07_persist_ok(self):
        qid = self.enqueue()
        self.persist(self.claim(qid))
        status, executed, payload = self.one("""
            SELECT status, executed_at, result_payload FROM sp_auto_exec_queue WHERE id=%s
        """, qid)
        self.assertEqual((status, payload), (OK, {"items": ITEMS}))
        self.assertIsNotNone(executed)

    def test_p08_wrong_token(self):
        item = self.claim(self.enqueue())
        before = self.snapshot()
        with self.assertRaisesRegex(RuntimeError, "丧失认领权"):
            self.persist(dict(item, claim_token=str(uuid.uuid4())))
        self.assertEqual(self.snapshot(), before)

    def test_p09_terminal_rejects_outcome(self):
        item = self.claim(self.enqueue())
        self.persist(item)
        before = self.snapshot()
        with self.assertRaisesRegex(RuntimeError, "丧失认领权"):
            self.persist(item, FAILED)
        self.assertEqual(self.snapshot(), before)

    def test_p10_all_ok(self):
        first, second = self.enqueue("first"), self.enqueue("second")
        self.persist(self.claim(first))
        self.assertEqual(self.parent(), ("queued", None))
        self.persist(self.claim(second))
        status, executed = self.parent()
        self.assertEqual(status, "executed")
        self.assertIsNotNone(executed)

    def test_p11_unknown_wins(self):
        first, second = self.enqueue("first"), self.enqueue("second")
        self.persist(self.claim(first), UNKNOWN)
        self.assertEqual(self.parent(), (UNKNOWN, None))
        self.persist(self.claim(second), FAILED)
        self.assertEqual(self.parent(), (UNKNOWN, None))

    def test_p12_failed_after_pending(self):
        first, second = self.enqueue("first"), self.enqueue("second")
        self.persist(self.claim(first), FAILED)
        self.assertEqual(self.parent(), ("queued", None))
        self.persist(self.claim(second))
        self.assertEqual(self.parent(), (FAILED, None))

    def test_p13_retry_pending(self):
        qid = self.enqueue()
        item = self.claim(qid)
        now = self.one("SELECT now()")[0]
        self.retry(item, now)
        row = self.one("""
            SELECT status, claim_token, next_run_at, next_run_at > now()
              FROM sp_auto_exec_queue WHERE id=%s
        """, qid)
        self.assertEqual(row, (PENDING, None, now + timedelta(seconds=60), True))

    def test_p14_retry_exhausted(self):
        qid = self.enqueue(attempt=MAX_ATTEMPT - 1)
        item = self.claim(qid)
        self.assertEqual(item["attempt"], MAX_ATTEMPT)
        self.retry(item, self.one("SELECT now()")[0])
        self.assertEqual(self.one("SELECT status FROM sp_auto_exec_queue WHERE id=%s", qid), (FAILED,))
        self.assertEqual(self.parent(), (FAILED, None))

    def test_p15_reap_unknown(self):
        ids = [self.expire(SEND), self.expire(AUTH, "created"), self.expire(CONNECT, "created")]
        self.assertEqual(queue.reap_expired(self.cur), {"to_unknown": 3, "to_pending": 0})
        for qid in ids:
            row = self.one("SELECT status, claim_token FROM sp_auto_exec_queue WHERE id=%s", qid)
            self.assertEqual(row, (UNKNOWN, None))

    def test_p16_reap_pending(self):
        ids = [self.expire(AUTH), self.expire(CONNECT)]
        self.conn.autocommit = False  # 同一事务内 now() 固定，可精确比较回收时间。
        self.assertEqual(queue.reap_expired(self.cur), {"to_unknown": 0, "to_pending": 2})
        for qid in ids:
            row = self.one("""
                SELECT status, claim_token, next_run_at = now() FROM sp_auto_exec_queue WHERE id=%s
            """, qid)
            self.assertEqual(row, (PENDING, None, True))
        self.conn.commit()

    def test_p17_process_one(self):
        import exec_workflows as workflows

        qid = self.enqueue()
        env = {"EXEC_ACTION_GATE": "keyword_bid", "OPS_LWA_CLIENT_ID": "client"}
        with patch("collectors_ads.get_token", return_value="access") as token, \
                patch("exec_actions.execute_action") as execute:
            execute.return_value = WriteResult(207, "/sp/keywords", ITEMS)
            self.assertEqual(workflows.process_one(self.conn, self.cur, env), "ok")
            token.assert_called_once_with()
            execute.assert_called_once_with(action_type="keyword_bid", payload=PAYLOAD,
                                            profile_id=4, client_id="client", access_token="access")
        row = self.one("""
            SELECT status, attempt, executed_at IS NOT NULL, result_payload
              FROM sp_auto_exec_queue WHERE id=%s
        """, qid)
        self.assertEqual(row, (OK, 1, True, {"items": ITEMS}))
        status, executed = self.parent()
        self.assertEqual(status, "executed")
        self.assertIsNotNone(executed)

    def test_p17_dry_run(self):
        import exec_workflows as workflows

        qid = self.enqueue()
        before = self.snapshot()
        with patch("collectors_ads.get_token") as token, patch("exec_actions.execute_action") as execute, \
                patch("ads_write.write_once") as write, patch("builtins.print") as output:
            workflows.dry_run_scan(self.cur)
            output.assert_called_once_with(f"[DRY-RUN] id={qid} action_type=keyword_bid path=/sp/keywords")
            for mock in (token, execute, write):
                mock.assert_not_called()
        self.assertEqual(self.snapshot(), before)
