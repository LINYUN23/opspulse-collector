"""执行队列离线测试。"""
import json
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, call

import exec_queue as queue
from exec_models import (
    AUTH, AWAIT_RESULT, CONNECT, DISPATCHED, FAILED, MAX_ATTEMPT, OK, PARSE,
    PENDING, SEND, UNKNOWN,
)

NOW = datetime(2026, 1, 2, 3, 4, tzinfo=timezone.utc)


class DecisionTests(unittest.TestCase):
    def test_aggregate(self):
        for statuses, expected in [
            ([], None), ([OK, OK], "executed"), ([FAILED], FAILED),
            ([OK, FAILED], FAILED), ([PENDING], "queued"),
            ([DISPATCHED, OK], "queued"), ([FAILED, PENDING], "queued"),
            ([FAILED, DISPATCHED], "queued"),
        ]:
            with self.subTest(statuses=statuses):
                self.assertEqual(queue.aggregate_advice_status(statuses), expected)

    def test_unknown_wins(self):
        for others in ([], [FAILED], [OK], [PENDING], [DISPATCHED],
                       [FAILED, OK, PENDING, DISPATCHED]):
            with self.subTest(others=others):
                self.assertEqual(queue.aggregate_advice_status(others + [UNKNOWN]), UNKNOWN)

    def test_backoff(self):
        self.assertEqual([queue.backoff_seconds(i) for i in range(4)], [60, 60, 120, 240])
        self.assertEqual(queue.compute_next_run(1, NOW), NOW + timedelta(minutes=1))
        self.assertEqual(queue.compute_next_run(3, NOW, 0.25), NOW + timedelta(seconds=240.25))

    def test_reap_decision(self):
        for phase in (AUTH, CONNECT):
            for step in (None, ""):
                self.assertEqual(queue.reap_decision(phase, step), PENDING)
            self.assertEqual(queue.reap_decision(phase, "created"), UNKNOWN)
        for phase in (SEND, AWAIT_RESULT, PARSE, None, "claimed", "other"):
            self.assertEqual(queue.reap_decision(phase, None), UNKNOWN)


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.cur = MagicMock()
        self.cur.rowcount = 1
        self.conn = self.cur.connection
        self.conn.autocommit = True

    def test_claim_tuple(self):
        self.cur.fetchone.return_value = (1, 2, 3, 4, 5, "bid", {"x": 1}, 2, "t", "key")
        self.assertEqual(queue.claim_one(self.cur, token="t"), {
            "id": 1, "owner_user_id": 2, "store_id": 3, "advice_id": 4,
            "profile_id": 5, "action_type": "bid", "payload": {"x": 1},
            "attempt": 2, "claim_token": "t", "dedup_key": "key",
        })
        self.cur.execute.assert_called_once_with(queue.CLAIM_SQL, (MAX_ATTEMPT, "t"))
        self.assertIn("LIMIT 1 FOR UPDATE SKIP LOCKED", queue.CLAIM_SQL)
        self.assertIn("next_run_at <= now()", queue.CLAIM_SQL)

    def test_claim_dict(self):
        row = {"id": 5, "claim_token": "abc"}
        self.cur.fetchone.return_value = row
        self.assertEqual(queue.claim_one(self.cur, 4, "abc"), row)
        self.cur.execute.assert_called_once_with(queue.CLAIM_SQL, (4, "abc"))

    def test_claim_empty_generates_uuid(self):
        self.cur.fetchone.return_value = None
        self.assertIsNone(queue.claim_one(self.cur))
        self.assertEqual(uuid.UUID(self.cur.execute.call_args.args[1][1]).version, 4)

    def test_reap_expired(self):
        self.cur.fetchall.return_value = [
            (1, None, AUTH), (2, "first", CONNECT), (3, None, SEND),
            {"id": 4, "dispatch_phase": CONNECT, "step": None},
        ]
        self.assertEqual(queue.reap_expired(self.cur), {"to_pending": 2, "to_unknown": 2})
        self.assertEqual(self.cur.execute.call_args_list, [
            call(queue.REAP_CANDIDATE_SQL),
            call(queue.REAP_UPDATE_SQL, (PENDING, PENDING, 1)),
            call(queue.REAP_UPDATE_SQL, (UNKNOWN, UNKNOWN, 2)),
            call(queue.REAP_UPDATE_SQL, (UNKNOWN, UNKNOWN, 3)),
            call(queue.REAP_UPDATE_SQL, (PENDING, PENDING, 4)),
        ])

    def test_reap_skips_lost_race(self):
        self.cur.fetchall.return_value = [(1, None, AUTH)]
        self.cur.rowcount = 0
        self.assertEqual(queue.reap_expired(self.cur), {"to_pending": 0, "to_unknown": 0})

    def persist(self, advice_id=8):
        queue.persist_outcome(
            self.conn, self.cur, qid=1, token="t", status=OK, result_payload={"id": 7},
            summary="done", error_kind=None, http_status=200, step="last", advice_id=advice_id,
        )

    def test_persist_aggregate_order(self):
        self.cur.fetchall.return_value = [(OK,), {"status": UNKNOWN}]
        self.persist()
        self.assertEqual(self.cur.execute.call_args_list, [
            call(queue.LOCK_ADVICE_SQL, (8,)),
            call(queue.OUTCOME_QUEUE_SQL, (
                OK, json.dumps({"id": 7}), "done", None, 200, "last", OK, 1, "t",
            )),
            call(queue.QUEUE_STATUSES_SQL, (8,)),
            call(queue.UPDATE_ADVICE_SQL, (UNKNOWN, UNKNOWN, 8)),
        ])
        self.conn.commit.assert_called_once_with()
        self.conn.rollback.assert_not_called()
        self.assertIs(self.conn.autocommit, True)

    def test_persist_lost_claim(self):
        self.cur.rowcount = 0
        with self.assertRaisesRegex(RuntimeError, "丧失认领权，停止落账"):
            self.persist()
        self.assertEqual(self.cur.execute.call_count, 2)
        self.conn.rollback.assert_called_once_with()
        self.conn.commit.assert_not_called()
        self.assertIs(self.conn.autocommit, True)

    def test_persist_manual(self):
        self.conn.autocommit = False
        self.persist(None)
        self.cur.execute.assert_called_once()
        self.assertEqual(self.cur.execute.call_args.args[0], queue.OUTCOME_QUEUE_SQL)
        self.conn.commit.assert_called_once_with()
        self.assertIs(self.conn.autocommit, False)

    def test_parent_update_failure_rolls_back(self):
        error = ValueError("update failed")
        self.cur.fetchall.return_value = [(OK,)]
        self.cur.execute.side_effect = [None, None, None, error]
        with self.assertRaises(ValueError) as caught:
            self.persist()
        self.assertIs(caught.exception, error)
        self.conn.rollback.assert_called_once_with()
        self.conn.commit.assert_not_called()

    def retry(self, attempt):
        queue.retry_or_fail(
            self.cur, qid=1, token="t", attempt=attempt, error_kind="busy",
            http_status=503, summary="later", now=NOW, jitter=1.5,
        )

    def test_retry_pending(self):
        self.retry(2)
        self.cur.execute.assert_called_once_with(queue.RETRY_PENDING_SQL, (
            NOW + timedelta(seconds=121.5), "busy", 503, "later", 1, "t",
        ))
        for sql in (queue.RETRY_PENDING_SQL, queue.OUTCOME_QUEUE_SQL):
            self.assertIn("WHERE id=%s AND status='dispatched' AND claim_token=%s", sql)

    def test_retry_lost_claim(self):
        self.cur.rowcount = 0
        with self.assertRaisesRegex(RuntimeError, "丧失认领权"):
            self.retry(1)
        self.cur.execute.assert_called_once()
        self.conn.commit.assert_not_called()

    def test_exhausted_attempt_updates_parent(self):
        self.cur.fetchone.return_value = (8, "first")
        self.cur.fetchall.return_value = [(OK,), (FAILED,)]
        self.retry(3)
        self.assertEqual(self.cur.execute.call_args_list[1:], [
            call(queue.LOCK_ADVICE_SQL, (8,)),
            call(queue.OUTCOME_QUEUE_SQL, (
                FAILED, None, "later", "busy", 503, "first", FAILED, 1, "t",
            )),
            call(queue.QUEUE_STATUSES_SQL, (8,)),
            call(queue.UPDATE_ADVICE_SQL, (FAILED, FAILED, 8)),
        ])
        self.conn.commit.assert_called_once_with()

    def test_over_limit_manual(self):
        self.cur.fetchone.return_value = {"advice_id": None, "step": None}
        self.retry(4)
        sql, args = self.cur.execute.call_args.args
        self.assertEqual((sql, args[0]), (queue.OUTCOME_QUEUE_SQL, FAILED))
        self.conn.commit.assert_called_once_with()

    def test_exhausted_lost_claim(self):
        self.cur.fetchone.return_value = None
        with self.assertRaisesRegex(RuntimeError, "丧失认领权"):
            self.retry(3)
        self.cur.execute.assert_called_once()
        self.conn.commit.assert_not_called()


if __name__ == "__main__":
    unittest.main()
