"""Reproductions of manual-d7bedaf1 and node stop/restart scenarios."""
import http.client
import json
import os
from pathlib import Path
import random
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit, urlencode

import test_raft_stage3 as helpers
from test_raft_stage3 import config, leader, wait_for
from raft_stage3.node import RaftNode, Role


def direct(url, payload=None):
    parsed = urlsplit(url)
    connection = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=12)
    try:
        body = None if payload is None else json.dumps(payload, ensure_ascii=True).encode()
        connection.request("GET" if body is None else "POST",
                           parsed.path + ("?" + parsed.query if parsed.query else ""),
                           body, {"Content-Type": "application/json"})
        response = connection.getresponse()
        return response.status, dict(response.getheaders()), json.loads(response.read())
    finally:
        connection.close()


def follow(url, payload=None):
    for _ in range(5):
        code, headers, body = direct(url, payload)
        if code != 307:
            return code, body
        url = headers["Location"]
    raise AssertionError("redirect loop")


class ReportValuesTest(helpers.ClusterTest):
    # Inherit the cluster fixture, not the existing test cases.
    test_isolated_old_leader_cannot_serve_stale_read = None
    test_replication_follower_redirect_catchup_and_failover = None

    def test_large_values_on_three_nodes(self):
        # Match the shipped configuration and the public API's five-second wait.
        for item in self.nodes:
            object.__setattr__(item.node.config, "rpc_timeout", 2.0)
            object.__setattr__(item.node.config, "election_timeout_min", 0.8)
            object.__setattr__(item.node.config, "election_timeout_max", 1.6)
            object.__setattr__(item.node.config, "heartbeat_interval", 0.15)
            item.server.routes[("POST", "/query")].__self__.client.timeout = 5.0
            with item.node._lock:
                item.node._reset_election_deadline_locked()
        for size in (2, 4, 8):
            payload = {"key": "large-" + str(size), "value": "x" * (size * 1024 * 1024)}
            self.assertEqual((200, payload), follow(self.leader.url + "/query", payload))
            self.assertEqual((200, payload), follow(self.leader.url + "/query?key=" + payload["key"]))
        wait_for(lambda: all(
            n.node.status()["state_machine"]["data"].get("large-8") == payload["value"]
            for n in self.nodes
        ), timeout=12)

    def test_redirect_preserves_method_body_query_and_complex_values(self):
        follower = next(n for n in self.nodes if n is not self.leader)
        values = [True, False, None, 0, -3, 1.2345, "", "Я\n\t\x00😀",
                  "\ud800", [], {}, {"a": [True, False, None, {"b": "кириллица"}]}]
        rng = random.Random(42)
        values += [{"values": [rng.choice([None, True, False, "x", -7]) for _ in range(50)]}
                   for _ in range(20)]
        for i, value in enumerate(values):
            key = "сложный + / & ключ " + str(i)
            payload = {"key": key, "value": value}
            code, headers, _ = direct(follower.url + "/query", payload)
            self.assertEqual(307, code)
            self.assertEqual(self.leader.url + "/query", headers["Location"])
            self.assertEqual((200, payload), follow(follower.url + "/query", payload))
            path = "/query?" + urlencode({"key": key})
            code, headers, _ = direct(follower.url + path)
            self.assertEqual(307, code)
            self.assertEqual(self.leader.url + path, headers["Location"])
            self.assertEqual((200, payload), follow(follower.url + path))


class RestartStateTest(unittest.TestCase):
    def test_restarted_peer_loses_old_acknowledgement_before_retry(self):
        peer_url = "http://127.0.0.1:1"
        node = RaftNode(config(peers={"node2": peer_url, "node3": "http://127.0.0.1:2"}))
        leader(node)
        node.propose_commands([{"type": "HashtablePost", "key": "x", "value": 7}])
        node._match_index["node2"] = 2
        node._next_index["node2"] = 3
        requests = []

        def send(url, payload):
            requests.append(payload)
            if len(requests) == 1:
                return {"term": 1, "success": False, "match_index": 0, "conflict_index": 1}
            self.assertEqual(0, node._match_index["node2"])
            self.assertEqual(0, payload["prev_log_index"])
            return None

        with patch.object(node, "_post_json", side_effect=send):
            node._replicate_to_peer("node2", peer_url, 1)
        self.assertEqual(2, len(requests))
        self.assertEqual(0, node.log_view()["commit_index"])

    def test_same_object_start_does_not_resume_old_leadership(self):
        node = RaftNode(config(peers={"node2": "http://127.0.0.1:1"}))
        leader(node)
        node.stop()
        self.assertIs(node._role, Role.FOLLOWER)
        node.start()
        try:
            self.assertIs(node._role, Role.FOLLOWER)
            self.assertIsNone(node._leader_id)
        finally:
            node.stop()


class ProcessRestartTest(unittest.TestCase):
    def test_follower_and_leader_kill_restart_with_writes(self):
        root = Path(__file__).parent
        processes = {}
        with tempfile.TemporaryDirectory() as temporary:
            reservations = []
            for _ in range(3):
                sock = socket.socket()
                sock.bind(("127.0.0.1", 0))
                reservations.append(sock)
            urls = {str(i): "http://127.0.0.1:%s" % sock.getsockname()[1]
                    for i, sock in enumerate(reservations)}
            configs = {}
            for i, sock in enumerate(reservations):
                key = str(i)
                config_path = Path(temporary) / (key + ".json")
                config_path.write_text(json.dumps({
                    "id": key, "host": "127.0.0.1", "port": sock.getsockname()[1],
                    "peers": {k: v for k, v in urls.items() if k != key},
                    "election_timeout_min": 0.8, "election_timeout_max": 1.6,
                    "heartbeat_interval": 0.15, "rpc_timeout": 2.0,
                    "append_entries_batch_size": 2,
                }), encoding="utf-8")
                configs[key] = config_path
            for sock in reservations:
                sock.close()

            def start(key):
                processes[key] = subprocess.Popen(
                    [sys.executable, "-B", "-m", "raft_stage3", "--config", str(configs[key])],
                    cwd=root, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
                )

            def stop(key):
                processes[key].terminate()
                processes[key].wait(timeout=8)

            def current_leader(excluded=()):
                for key in urls:
                    if key in excluded or processes[key].poll() is not None:
                        continue
                    try:
                        code, _, body = direct(urls[key] + "/status")
                        if code == 200 and body["role"] == "leader":
                            return key
                    except (OSError, http.client.HTTPException):
                        pass
                return None

            def caught_up(key, value):
                try:
                    return direct(urls[key] + "/status")[2]["state_machine"]["data"].get("x") == value
                except (OSError, http.client.HTTPException):
                    return False

            try:
                for key in urls:
                    start(key)
                first = wait_for(current_leader, timeout=10)
                self.assertEqual(200, follow(urls[first] + "/query", {"key": "x", "value": 0})[0])
                wait_for(lambda: all(caught_up(k, 0) for k in urls))
                follower = next(k for k in urls if k != first)
                for value in (1, 2):
                    stop(follower)
                    self.assertEqual(200, follow(urls[first] + "/query",
                                                 {"key": "x", "value": value})[0])
                    start(follower)
                    wait_for(lambda: caught_up(follower, value), timeout=10)
                    self.assertEqual((200, {"key": "x", "value": value}),
                                     follow(urls[follower] + "/query?key=x"))
                began = time.monotonic()
                stop(first)
                second = wait_for(lambda: current_leader((first,)), timeout=6)
                self.assertLess(time.monotonic() - began, 6)
                self.assertEqual(200, follow(urls[second] + "/query",
                                             {"key": "x", "value": 3})[0])
                start(first)
                wait_for(lambda: caught_up(first, 3), timeout=10)
                self.assertEqual((200, {"key": "x", "value": 3}),
                                 follow(urls[first] + "/query?key=x"))
                # Another follower failure after the former leader has rejoined.
                other = next(k for k in urls if k not in (first, second))
                stop(other)
                self.assertEqual(200, follow(urls[second] + "/query",
                                             {"key": "x", "value": 4})[0])
                self.assertEqual((200, {"key": "x", "value": 4}),
                                 follow(urls[first] + "/query?key=x"))
            finally:
                for process in processes.values():
                    if process.poll() is None:
                        process.terminate()
                    process.wait(timeout=8)


if __name__ == "__main__":
    unittest.main()
