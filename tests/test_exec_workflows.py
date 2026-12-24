import unittest
from datetime import timezone
from unittest.mock import MagicMock, call, patch

import exec_actions
import exec_workflows as workflows
from exec_models import FAILED, OK, UNKNOWN, AdsWriteError, WriteResult


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.conn, self.cur = MagicMock(), MagicMock()
        self.env = {"EXEC_ACTION_GATE": " keyword_bid, , target_bid ", "OPS_LWA_CLIENT_ID": "client"}
        self.item = {"id": 1, "claim_token": "claim", "attempt": 2, "advice_id": 3,
                     "profile_id": 4, "action_type": "keyword_bid",
                     "payload": {"keywordId": 5, "bid": 1.5, "before": 0}}
        self.claim = self.enterContext(patch("exec_queue.claim_one", return_value=self.item))
        self.persist = self.enterContext(patch("exec_queue.persist_outcome"))
        self.retry = self.enterContext(patch("exec_queue.retry_or_fail"))
        self.token = self.enterContext(patch("collectors_ads.get_token", return_value="access"))
        self.execute = self.enterContext(patch("exec_actions.execute_action"))
        self.execute.return_value = WriteResult(207, "/sp/keywords", [{"keywordId": 5}])

    def process(self):
        return workflows.process_one(self.conn, self.cur, self.env)

    def check_outcome(self, status, kind, summary, http=None, payload=None):
        self.persist.assert_called_once_with(
            self.conn, self.cur, qid=1, token="claim", advice_id=3, status=status,
            error_kind=kind, summary=summary, http_status=http, result_payload=payload or {}, step=None)
        self.retry.assert_not_called()

    def test_load_gate(self):
        self.assertEqual(workflows.load_action_gate({}), set())
        self.assertEqual(workflows.load_action_gate(self.env), {"keyword_bid", "target_bid"})

    def test_empty(self):
        self.claim.return_value = None
        self.assertIsNone(self.process())
        self.claim.assert_called_once_with(self.cur)
        self.persist.assert_not_called()
        self.retry.assert_not_called()
        self.token.assert_not_called()
        self.execute.assert_not_called()

    def test_gate_closed(self):
        self.env.clear()
        self.item["payload"] = {}
        self.assertEqual(self.process(), "gate_closed")
        self.check_outcome(FAILED, "gate_closed", "action gate closed")
        self.token.assert_not_called()
        self.execute.assert_not_called()

    def test_missing_before(self):
        for action in ("campaign_budget", "adgroup_bid", "keyword_bid", "target_bid"):
            with self.subTest(action=action):
                self.env["EXEC_ACTION_GATE"] = action
                self.item.update(action_type=action, payload={})
                self.assertEqual(self.process(), "missing_before")
                self.check_outcome(FAILED, "missing_before", "资金动作缺少 before，PR-1 不放行")
                self.persist.reset_mock()
        self.token.assert_not_called()
        self.execute.assert_not_called()

    def test_auth_failure(self):
        self.token.side_effect = RuntimeError("private")
        self.assertEqual(self.process(), "auth_retry/failed")
        self.retry.assert_called_once()
        args = self.retry.call_args.kwargs
        self.assertEqual((args["error_kind"], args["attempt"]), ("auth_failed", 2))
        self.assertNotIn("private", args["summary"])
        self.execute.assert_not_called()
        self.persist.assert_not_called()

    def test_ok(self):
        self.assertEqual(self.process(), "ok")
        self.execute.assert_called_once_with(action_type="keyword_bid", payload=self.item["payload"],
                                             profile_id=4, client_id="client", access_token="access")
        self.check_outcome(OK, None, "ok", 207, {"items": [{"keywordId": 5}]})

    def test_uncertain_overrides_transient(self):
        err = AdsWriteError("parse", "ambiguous", 503, may_have_applied=True, is_transient=True)
        self.execute.side_effect = err
        self.assertEqual(self.process(), "unknown")
        self.check_outcome(UNKNOWN, "unresolved", str(err), 503)
        self.execute.assert_called_once()

    def test_transient(self):
        err = AdsWriteError("connect", "timeout", is_transient=True)
        self.execute.side_effect = err
        self.assertEqual(self.process(), "retry")
        now = self.retry.call_args.kwargs["now"]
        self.assertEqual(now.tzinfo, timezone.utc)
        self.retry.assert_called_once_with(self.cur, qid=1, token="claim", attempt=2, now=now,
                                           error_kind="transient", summary=str(err), http_status=None)
        self.persist.assert_not_called()
        self.execute.assert_called_once()

    def test_permanent(self):
        err = AdsWriteError("parse", "invalid", 400, "INVALID")
        self.execute.side_effect = err
        self.assertEqual(self.process(), "failed")
        self.check_outcome(FAILED, "INVALID", str(err), 400)

    def test_unexpected(self):
        self.execute.side_effect = ValueError("unexpected")
        self.assertEqual(self.process(), "unknown")
        self.check_outcome(UNKNOWN, "unexpected", "ValueError")

    def test_retry_only_persistence(self):
        self.persist.side_effect = [OSError("database"), None]
        self.assertEqual(self.process(), "ok")
        self.assertEqual(self.persist.call_count, 2)
        self.assertEqual(self.persist.call_args_list[0], self.persist.call_args_list[1])
        self.execute.assert_called_once()
        self.retry.assert_not_called()

    def test_lost_claim(self):
        self.persist.side_effect = RuntimeError("lost claim")
        with self.assertRaisesRegex(RuntimeError, "lost claim"):
            self.process()
        self.persist.assert_called_once()
        self.execute.assert_called_once()
        self.retry.assert_not_called()

    @patch("builtins.print")
    @patch("exec_actions.build_request", wraps=exec_actions.build_request)
    @patch("ads_write.write_once")
    def test_dry_run(self, write, build, output):
        payload = {"keywordId": 5, "bid": 1.5, "token": "private"}
        self.cur.fetchall.return_value = [(6, "create_auto", {}), (7, "keyword_bid", payload)]
        workflows.dry_run_scan(self.cur)
        self.cur.execute.assert_called_once_with("SELECT id, action_type, payload FROM sp_auto_exec_queue "
                                                 "WHERE status='pending' ORDER BY id LIMIT 20")
        self.assertEqual(build.call_args_list, [call("create_auto", {}), call("keyword_bid", payload)])
        self.assertEqual(output.call_args_list, [
            call("[DRY-RUN] id=6 action_type=create_auto unsupported"),
            call("[DRY-RUN] id=7 action_type=keyword_bid path=/sp/keywords")])
        for mock in (write, self.execute, self.claim, self.persist, self.retry, self.token):
            mock.assert_not_called()
