"""用本地 HTTP 端点验证真实写请求次数和故障分类。"""
import json
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

import ads_write
from exec_models import AWAIT_RESULT, PARSE, SEND, AdsWriteError, WriteResult


class WriteHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        cls = type(self)
        with cls.lock:
            cls.received += 1
        self.rfile.read(int(self.headers["Content-Length"]))
        if self.delay:
            time.sleep(self.delay)
            return
        self.send_response(self.status)
        for name, value in self.response_headers.items():
            self.send_header(name, value)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(self.payload)))
        self.end_headers()
        self.wfile.write(self.payload)

    def log_message(self, *args):
        pass


class HttpFaultTests(unittest.TestCase):
    def setUp(self):
        class Handler(WriteHandler):
            received = 0
            lock = threading.Lock()

        self.handler = Handler
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = False  # server_close 等待超时场景的处理线程退出
        self.thread = threading.Thread(target=self.server.serve_forever, args=(0.02,))
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}/sp/campaigns"
        self.items = [{"campaignId": "123"}]
        proxy = patch.object(ads_write.WRITE_SESSION, "trust_env", False)
        proxy.start()
        self.addCleanup(proxy.stop)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def send(self, status, body=None, headers=None, delay=0):
        self.handler.status = status
        self.handler.payload = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.handler.response_headers = headers or {}
        self.handler.delay = delay
        self.handler.received = 0
        try:
            return ads_write.write_once(method="POST", url=self.url, headers={},
                                        body={"campaigns": self.items}, timeout=(1, 1))
        finally:
            self.assertEqual(self.handler.received, 1)

    def failure(self, status, body=None, headers=None, *, phase=PARSE,
                applied=True, transient=False):
        with self.assertRaises(AdsWriteError) as caught:
            self.send(status, body, headers)
        err = caught.exception
        self.assertEqual((err.phase, err.http_status), (phase, status))
        self.assertEqual((err.may_have_applied, err.is_transient), (applied, transient))
        return err

    def test_v3_success(self):
        result = self.send(207, {"campaigns": {"success": self.items}})
        self.assertIsInstance(result, WriteResult)
        self.assertEqual((result.http_status, result.success), (207, self.items))

    def test_read_timeout(self):
        with self.assertRaises(AdsWriteError) as caught:
            self.send(200, delay=1.3)
        err = caught.exception
        self.assertEqual(err.phase, AWAIT_RESULT)
        self.assertTrue(err.may_have_applied)
        self.assertFalse(err.is_transient)

    def test_server_error(self):
        for status in (500, 503):
            with self.subTest(status=status):
                self.failure(status, phase=AWAIT_RESULT)

    def test_rate_limit(self):
        for headers, delay in (({}, None), ({"Retry-After": "2"}, 2.0)):
            with self.subTest(headers=headers):
                err = self.failure(429, headers=headers, phase=SEND, applied=False, transient=True)
                self.assertEqual(err.retry_after, delay)

    def test_bad_request(self):
        err = self.failure(400, {"errors": [{"code": "INVALID"}]}, applied=False)
        self.assertEqual(err.api_code, "INVALID")

    def test_redirect(self):
        for status in (307, 308):
            with self.subTest(status=status):
                err = self.failure(status, headers={"Location": "/replay"}, phase=SEND, applied=False)
                self.assertEqual(err.api_code, "redirect_not_followed")

    def test_accepted(self):
        err = self.failure(202, phase=AWAIT_RESULT)
        self.assertEqual(err.api_code, "accepted_pending")

    def test_invalid_json(self):
        for body in (b"not json", b'{"campaigns":{"success":['):
            with self.subTest(body=body):
                self.failure(200, body)

    def test_no_success(self):
        self.failure(200, {"campaigns": {"success": [], "error": []}})

    def test_mixed_results(self):
        body = {"campaigns": {"success": self.items, "error": [{"code": "BAD"}]}}
        self.assertEqual(self.failure(207, body).api_code, "BAD")
