"""离线验证广告写通道。"""
import unittest
from unittest.mock import Mock, patch

from requests import exceptions

import ads_write
from exec_models import AWAIT_RESULT, CONNECT, PARSE, SEND, AdsWriteError, WriteResult


class AdsWriteTests(unittest.TestCase):
    def setUp(self):
        self.request = self.enterContext(patch.object(ads_write.WRITE_SESSION, "request"))
        self.url = "https://ads.invalid/sp/campaigns?test=1"
        self.body = {"campaigns": [{"name": "test"}]}
        self.items = [{"campaignId": "123"}]

    def send(self, status=200, payload=None, headers=None):
        response = Mock(status_code=status, headers=headers or {})
        if isinstance(payload, Exception):
            response.json.side_effect = payload
        else:
            response.json.return_value = payload
        self.request.return_value = response
        try:
            return ads_write.write_once(method="POST", url=self.url, headers={}, body=self.body)
        finally:
            self.request.assert_called_once_with(
                "POST", self.url, headers={}, json=self.body, timeout=(10, 60),
                allow_redirects=False,
            )
            self.request.reset_mock()

    def failure(self, status, payload=None, headers=None, *, phase=PARSE,
                applied=True, transient=False):
        with self.assertRaises(AdsWriteError) as caught:
            self.send(status, payload, headers)
        err = caught.exception
        self.assertEqual((err.phase, err.http_status), (phase, status))
        self.assertEqual((err.may_have_applied, err.is_transient), (applied, transient))
        self.assertEqual(err.resource, "/sp/campaigns")
        return err

    def test_v3_success(self):
        body = {"campaigns": {"success": self.items, "error": []}}
        for status in (200, 201, 207):
            with self.subTest(status=status):
                result = self.send(status, body, {"X-Amzn-RequestId": "rid"})
                self.assertEqual(result, WriteResult(status, "/sp/campaigns", self.items, "rid", body))

    def test_legacy_success(self):
        item = {"code": "SUCCESS", "id": 1}
        for body in (item, {"responses": [item]}, {"success": [item]}):
            self.assertEqual(self.send(200, body).success, [item])

    def test_mixed_results(self):
        body = {"campaigns": {"success": self.items, "error": [{"errors": [{"code": "BAD"}]}]}}
        for status in (200, 207):
            self.assertEqual(self.failure(status, body).api_code, "BAD")

    def test_legacy_mixed_results(self):
        body = {"responses": [{"code": "SUCCESS"}, {"code": "INVALID"}]}
        self.assertEqual(self.failure(207, body).api_code, "INVALID")

    def test_empty_or_malformed_success(self):
        for body in ({"campaigns": {"success": [], "error": []}}, None,
                     {"success": [None]}, {"responses": [{"code": "SUCCESS"}, {}]}):
            with self.subTest(body=body):
                self.failure(200, body)

    def test_accepted(self):
        err = self.failure(202, {}, phase=AWAIT_RESULT)
        self.assertEqual(err.api_code, "accepted_pending")

    def test_truncated_json(self):
        self.failure(200, ValueError("truncated"))

    def test_rate_limit(self):
        err = self.failure(429, headers={"Retry-After": "2.5", "x-amz-rid": "r"},
                           phase=SEND, applied=False, transient=True)
        self.assertEqual((err.retry_after, err.request_id), (2.5, "r"))

    def test_server_error(self):
        for status in (500, 502, 503, 504):
            self.failure(status, phase=AWAIT_RESULT)

    def test_permanent_rejection(self):
        for body in ({"code": "DENIED"}, {"errors": [{"code": "DENIED"}]}):
            err = self.failure(403, body, applied=False)
            self.assertEqual(err.api_code, "DENIED")
            for part in ("parse", "403", "DENIED"):
                self.assertIn(part, str(err))
        self.assertIsNone(self.failure(400, ValueError(), applied=False).api_code)

    def test_redirect(self):
        for status in (307, 308):
            err = self.failure(status, phase=SEND, applied=False)
            self.assertEqual(err.api_code, "redirect_not_followed")

    def test_transport_failures(self):
        for kind, phase, applied in (
            (exceptions.ConnectTimeout, CONNECT, False),
            (exceptions.SSLError, CONNECT, False),
            (exceptions.ProxyError, CONNECT, False),
            (exceptions.ReadTimeout, AWAIT_RESULT, True),
            (exceptions.ConnectionError, SEND, True),
            (RuntimeError, SEND, True),
        ):
            with self.subTest(kind=kind):
                self.request.side_effect = kind()
                with self.assertRaises(AdsWriteError) as caught:
                    self.send()
                err = caught.exception
                self.assertIs(err.__cause__, self.request.side_effect)
                self.assertEqual((err.phase, err.may_have_applied, err.is_transient),
                                 (phase, applied, not applied))

    def test_no_adapter_retries(self):
        with ads_write.build_write_session() as session:
            self.assertIsNot(session, ads_write.WRITE_SESSION)
            for scheme in ("http", "https"):
                adapter = session.get_adapter(f"{scheme}://ads.invalid")
                self.assertEqual(adapter.max_retries.total, 0)
                self.assertIs(adapter.max_retries.read, False)

    def test_headers(self):
        headers = ads_write.build_headers("t", "c", 12, "application/json")
        self.assertEqual(headers, {
            "Authorization": "Bearer t", "Amazon-Advertising-API-ClientId": "c",
            "Amazon-Advertising-API-Scope": "12", "Content-Type": "application/json",
            "Accept": "application/json",
        })
        headers = ads_write.build_headers("t", "c", None, "a", "b")
        self.assertNotIn("Amazon-Advertising-API-Scope", headers)
        self.assertEqual(headers["Accept"], "b")
