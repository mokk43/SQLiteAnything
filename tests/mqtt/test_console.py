"""控制台 MQTT API：概览、retained、会话与订阅、发布测试消息。"""
from __future__ import annotations

import json
import os
import shutil
import tempfile
import unittest
from types import SimpleNamespace

from server.console.base import ApiError
from server.console.mqtt import handle
from server.s3.http import Request
from tests.mqtt.helper import MqttTestServer, wait_until


def make_request(method: str, path: str, *, query: str = "", body=None) -> Request:
    raw_body = b"" if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
    headers = {} if body is None else {"content-type": "application/json"}
    return Request(method=method, target=path + (f"?{query}" if query else ""),
                   raw_path=path, path=path, raw_query=query, headers=headers, body=raw_body)


def payload_of(response):
    return json.loads(response.body.decode("utf-8"))


class ConsoleMqttTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="sqliteany_mqtt_console_")
        self.broker = MqttTestServer(data_dir=self.tmp)
        self.console = SimpleNamespace(data_dir=self.tmp,
                                       targets={"mqtt": self.broker.port})
        self.clients = []

    def tearDown(self) -> None:
        for client in self.clients:
            client.close()
        if self.broker is not None:
            self.broker.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def client(self):
        client = self.broker.client()
        self.clients.append(client)
        return client

    def test_overview_counts_and_port(self):
        response = handle(self.console, make_request("GET", "/api/mqtt/overview"))
        self.assertEqual(response.status, 200)
        data = payload_of(response)["data"]
        self.assertEqual(data["port"], self.broker.port)
        self.assertTrue(data["running"])
        self.assertEqual(data["qos"], [0, 1])
        for key in ("onlineSessions", "subscriptions", "retained", "dataSize"):
            self.assertIn(key, data)

    def test_publish_retained_without_broker(self):
        offline = SimpleNamespace(data_dir=self.tmp, targets={})
        self.broker.stop()
        self.broker = None
        response = handle(offline, make_request(
            "POST", "/api/mqtt/publish",
            body={"topic": "console/offline", "payload": "saved", "retain": True}))
        data = payload_of(response)["data"]
        self.assertFalse(data["broker"])
        self.assertEqual(data["delivered"], 0)
        retained = payload_of(handle(
            offline, make_request("GET", "/api/mqtt/retained")))["data"]
        self.assertEqual(retained["total"], 1)
        self.assertEqual(retained["retained"][0]["payload"]["text"], "saved")

    def test_publish_with_live_broker_delivers(self):
        sub = self.client()
        sub.connect("console-sub")
        sub.subscribe([("console/live", 0)])
        response = handle(self.console, make_request(
            "POST", "/api/mqtt/publish",
            body={"topic": "console/live", "payload": "你好", "qos": 0,
                  "retain": False}))
        data = payload_of(response)["data"]
        self.assertTrue(data["broker"])
        self.assertEqual(data["delivered"], 1)
        message = sub.read_publish()
        self.assertEqual(message["payload"], "你好".encode("utf-8"))

    def test_publish_empty_retain_deletes(self):
        client = self.client()
        client.connect("console-retain")
        client.publish("console/delete", b"value", qos=1, retain=True)
        self.assertEqual(client.read_puback(), 1)
        response = handle(self.console, make_request(
            "POST", "/api/mqtt/publish",
            body={"topic": "console/delete", "payload": "", "retain": True}))
        self.assertTrue(payload_of(response)["ok"])
        retained = payload_of(handle(
            self.console, make_request("GET", "/api/mqtt/retained")))["data"]
        self.assertEqual(retained["total"], 0)

    def test_publish_rejects_wildcard_topic(self):
        response = handle(self.console, make_request(
            "POST", "/api/mqtt/publish",
            body={"topic": "bad/+/topic", "payload": "x"}))
        self.assertEqual(response.status, 400)
        self.assertEqual(payload_of(response)["error"]["code"], "InvalidArgument")

    def test_publish_rejects_qos2(self):
        with self.assertRaises(ApiError):
            handle(self.console, make_request(
                "POST", "/api/mqtt/publish",
                body={"topic": "console/qos2", "payload": "x", "qos": 2}))

    def test_sessions_list_subscriptions(self):
        client = self.client()
        client.connect("console-session", clean=False)
        client.subscribe([("console/sess/#", 1)])
        client.disconnect()
        self.assertTrue(wait_until(
            lambda: "console-session" not in self.broker.middleware.online_ids()))
        data = payload_of(handle(
            self.console, make_request("GET", "/api/mqtt/sessions")))["data"]
        entry = next(item for item in data["sessions"]
                     if item["clientId"] == "console-session")
        self.assertFalse(entry["online"])
        self.assertFalse(entry["clean"])
        self.assertEqual(entry["subscriptions"],
                         [{"filter": "console/sess/#", "qos": 1}])

    def test_retained_limit(self):
        client = self.client()
        client.connect("console-many-retained")
        for index in range(3):
            client.publish(f"console/retained/{index}", b"x", qos=1, retain=True)
            self.assertEqual(client.read_puback(), index + 1)
        data = payload_of(handle(
            self.console, make_request("GET", "/api/mqtt/retained",
                                       query="limit=2")))["data"]
        self.assertEqual(data["total"], 3)
        self.assertEqual(len(data["retained"]), 2)
        self.assertEqual(data["limit"], 2)

    def test_unknown_route_returns_404(self):
        with self.assertRaises(ApiError) as raised:
            handle(self.console, make_request("GET", "/api/mqtt/nope"))
        self.assertEqual(raised.exception.status, 404)


if __name__ == "__main__":
    unittest.main()
