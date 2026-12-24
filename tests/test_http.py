import http.client
import json
import socket
import tempfile
import threading
import unittest

from foundry.runtime import Controller
from foundry.server import Server


class HttpTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.controller = Controller(cls.temp.name)
        cls.server = Server(0, cls.controller)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.port = cls.server.server_port

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=5)
        cls.controller.close()
        cls.temp.cleanup()

    def request(self, method, path, raw=None, headers=None):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=8)
        try:
            connection.request(method, path, body=raw, headers=headers or {})
            response = connection.getresponse()
            body = response.read()
            return response.status, body, dict(response.getheaders())
        finally:
            connection.close()

    def test_actual_source_and_static_boundaries(self):
        code, raw, headers = self.request("GET", "/api/source")
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(raw)["quality"]["records"], 8777)
        self.assertEqual(headers["X-Content-Type-Options"], "nosniff")
        for path in ["/../foundry/store.py", "/%2e%2e/foundry/store.py", "/api/source?limit=999"]:
            self.assertIn(self.request("GET", path)[0], [400, 404])

    def test_host_origin_and_json_rejections(self):
        self.assertEqual(
            self.request("GET", "/api/studies", headers={"Host": "evil.invalid"})[0], 403
        )
        self.assertEqual(
            self.request("GET", "/api/studies", headers={"Origin": "http://evil.invalid"})[0], 403
        )
        for raw in [
            b'{"request_key":"a","request_key":"b"}',
            b"NaN",
            b'{"settings":1}',
            b'"\\ud800"',
        ]:
            self.assertEqual(
                self.request("POST", "/api/studies", raw, {"Content-Type": "application/json"})[0],
                400,
            )

    def test_create_idempotency_and_unpublished_consumption(self):
        body = {
            "request_key": "http-create",
            "settings": {
                "name": "HTTP fixture",
                "scenario": "ordered",
                "window_hours": 6,
                "lateness_hours": 6,
                "disorder_hours": 2,
            },
        }
        raw = json.dumps(body).encode()
        first = self.request("POST", "/api/studies", raw, {"Content-Type": "application/json"})
        second = self.request("POST", "/api/studies", raw, {"Content-Type": "application/json"})
        self.assertEqual(first[0], 201)
        self.assertEqual(json.loads(first[1])["id"], json.loads(second[1])["id"])
        identifier = json.loads(first[1])["id"]
        code, raw, _ = self.request(
            "POST",
            f"/api/studies/{identifier}/worker",
            b'{"mode":"consume","limit":0,"rewind":false}',
            {"Content-Type": "application/json"},
        )
        self.assertEqual(code, 409)
        self.assertIn("Publish every", json.loads(raw)["error"])
        self.assertIsNone(self.controller.status())

    def test_duplicate_content_length_is_rejected(self):
        with socket.create_connection(("127.0.0.1", self.port), timeout=5) as connection:
            request = f"POST /api/studies HTTP/1.0\r\nHost: 127.0.0.1:{self.port}\r\nContent-Type: application/json\r\nContent-Length: 2\r\nContent-Length: 2\r\n\r\n{{}}".encode()
            connection.sendall(request)
            self.assertIn(b"400", connection.recv(100).split(b"\r\n")[0])


if __name__ == "__main__":
    unittest.main()
