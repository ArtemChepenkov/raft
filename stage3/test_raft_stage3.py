from __future__ import annotations

import copy
import json
import random
import threading
import time
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen, HTTPRedirectHandler, build_opener
from unittest.mock import patch

from raft_stage3.api import RaftHTTPServer
from raft_stage3.client import KeyValueClient, KeyNotFoundError
from raft_stage3.config import NodeConfig, load_config
from raft_stage3.node import RaftNode, CommitTimeoutError, Role
from raft_stage3.state_machine import KeyValueStateMachine, MAX_REQUEST_BYTES


def wait_for(predicate, timeout=7):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.02)
    raise AssertionError("condition timed out")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def request(url, payload=None, *, raw=None):
    data = raw if raw is not None else (
        None if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
    )
    req = Request(url, data=data, headers={"Content-Type": "application/json"})
    try:
        with build_opener(NoRedirect).open(req, timeout=6) as response:
            return response.status, json.loads(response.read())
    except HTTPError as exc:
        return exc.code, json.loads(exc.read())


class RunningNode:
    def __init__(self, config, seed=1):
        self.node = RaftNode(config, random_source=random.Random(seed))
        self.server = RaftHTTPServer((config.host, config.port), self.node, client_timeout=0.8)
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        self.started = False

    @property
    def url(self):
        return "http://127.0.0.1:%s" % self.server.server_address[1]

    def start(self):
        self.started = True
        self.thread.start()
        self.node.start()

    def stop(self):
        if self.started:
            self.node.stop()
            self.server.shutdown()
            self.thread.join(timeout=2)
            self.started = False
        self.server.server_close()


def config(node_id="node1", peers=None, **extra):
    return NodeConfig(node_id, "127.0.0.1", 0, peers or {},
                      election_timeout_min=0.4, election_timeout_max=0.8,
                      heartbeat_interval=0.06, rpc_timeout=0.15, **extra)


def leader(node, term=1):
    node._stopped.clear()
    with node._lock:
        node._current_term = term
        node._become_leader_locked()


def wire(node, entries, term=1, prev=0, prev_term=0, commit=0):
    return node.handle_append_entries({
        "term": term, "leader_id": "leader", "prev_log_index": prev,
        "prev_log_term": prev_term, "entries": entries, "leader_commit": commit,
    })


class StateMachineTest(unittest.TestCase):
    def test_put_overwrite_null_and_read_snapshot(self):
        machine = KeyValueStateMachine()
        original = {"nested": [1, True]}
        result = machine.apply(1, {"type": "HashtablePost", "key": "x", "value": original})
        original["nested"].append(2)
        result["value"]["nested"].clear()
        self.assertEqual({"nested": [1, True]}, machine.snapshot()["data"]["x"])
        read = machine.apply(2, {"type": "NoOp", "read_key": "x"})
        machine.apply(3, {"type": "HashtablePost", "key": "x", "value": None})
        self.assertEqual({"nested": [1, True]}, read["value"])
        self.assertEqual(read, machine.results_for(2, 2)[0])
        self.assertTrue(machine.apply(4, {"type": "NoOp", "read_key": "x"})["found"])
        self.assertFalse(machine.apply(5, {"type": "NoOp", "read_key": "missing"})["found"])
        with self.assertRaises(ValueError):
            machine.apply(5, {"type": "NoOp"})

    def test_uncommitted_conflicts_are_not_applied(self):
        node = RaftNode(config())
        wire(node, [{"term": 1, "command": {"type": "HashtablePost", "key": "x", "value": "bad"}}])
        self.assertEqual({}, node.status()["state_machine"]["data"])
        wire(node, [{"term": 2, "command": {"type": "HashtablePost", "key": "x", "value": "good"}}],
             term=2, commit=1)
        self.assertEqual({"x": "good"}, node.status()["state_machine"]["data"])

    def test_election_noop_commits_previous_term_and_is_hidden(self):
        node = RaftNode(config(peers={"node2": "http://127.0.0.1:1"}))
        wire(node, [{"term": 1, "command": {"type": "HashtablePost", "key": "x", "value": 7}}])
        leader(node, term=2)
        self.assertEqual("NoOp", node._log[-1]["command"]["type"])
        with node._lock:
            node._match_index["node2"] = 1
            self.assertFalse(node._advance_commit_index_locked())
            node._match_index["node2"] = 2
            self.assertTrue(node._advance_commit_index_locked())
        self.assertEqual([{"key": "x", "value": 7}], node.user_log())
        self.assertEqual({"x": 7}, node.status()["state_machine"]["data"])

    def test_singleton_get_requires_read_barrier_and_null_is_not_missing(self):
        node = RaftNode(config())
        leader(node)
        client = KeyValueClient(node)
        self.assertEqual({"key": "x", "value": None}, client.put("x", None))
        self.assertEqual({"key": "x", "value": None}, client.get("x"))
        with self.assertRaises(KeyNotFoundError):
            client.get("absent")
        self.assertEqual([{"key": "x", "value": None}], node.user_log())
        self.assertEqual(4, node.log_view()["last_index"])

    def test_no_quorum_does_not_change_key_value(self):
        node = RaftNode(config(peers={"node2": "http://127.0.0.1:1"}))
        leader(node)
        client = KeyValueClient(node, timeout=0.02)
        with self.assertRaises(CommitTimeoutError):
            client.put("x", "pending")
        with self.assertRaises(CommitTimeoutError):
            client.get("x")
        self.assertEqual({}, node.status()["state_machine"]["data"])

    def test_batch_size_and_byte_limit(self):
        follower = RaftNode(config("node2"))
        node = RaftNode(config(peers={"node2": "http://127.0.0.1:1"},
                               append_entries_batch_size=2))
        leader(node)
        proposal = node.propose_commands([
            {"type": "HashtablePost", "key": str(i), "value": "x" * 600000}
            for i in range(3)
        ])
        packets = []
        def send(url, payload):
            packets.append(copy.deepcopy(payload))
            return follower.handle_append_entries(payload)
        with patch.object(node, "_post_json", side_effect=send):
            node._replicate_to_peer("node2", "http://127.0.0.1:1", 1)
            node._replicate_to_peer("node2", "http://127.0.0.1:1", 1)
        self.assertTrue(all(len(p["entries"]) <= 2 for p in packets))
        self.assertTrue(all(len(json.dumps(p, ensure_ascii=False).encode()) < MAX_REQUEST_BYTES
                            for p in packets))
        self.assertEqual(3, len(node.wait_for_commit(proposal, timeout=1)["results"]))
        self.assertEqual(node.status()["state_machine"], follower.status()["state_machine"])

    def test_new_process_has_empty_memory(self):
        node = RaftNode(config())
        leader(node)
        KeyValueClient(node).put("x", 1)
        fresh = RaftNode(node.config)
        self.assertEqual(0, fresh.status()["term"])
        self.assertEqual({}, fresh.status()["state_machine"]["data"])


class HTTPTest(unittest.TestCase):
    def setUp(self):
        self.running = RunningNode(config())
        self.addCleanup(self.running.stop)
        self.running.start()
        wait_for(lambda: self.running.node.status()["role"] == "leader")
        self.url = self.running.url

    def test_contract_types_unicode_overwrite_log_and_null(self):
        values = [True, False, "text", 3, 1.25, [1, None, True], {"nested": False}, None]
        history = []
        for value in values:
            payload = {"key": "ключ + пробел", "value": value}
            self.assertEqual((200, payload), request(self.url + "/query", payload))
            self.assertEqual((200, payload), request(
                self.url + "/query?" + urlencode({"key": payload["key"]})))
            history.append(payload)
        self.assertEqual((200, history), request(self.url + "/log"))
        self.assertEqual(404, request(self.url + "/query?key=missing")[0])
        self.assertEqual(1, request(self.url + "/status")[1]["state_machine"]["key_count"])

    def test_validation_422(self):
        for payload in ({}, {"key": "a"}, {"value": 1}, {"key": 1, "value": 2},
                        [], "string",
                        {"key": "a", "value": float("inf")}):
            with self.subTest(payload=payload):
                code, body = request(self.url + "/query", raw=json.dumps(payload).encode())
                self.assertEqual(422, code)
                self.assertTrue({"loc", "msg", "type"} <= body["detail"][0].keys())
        self.assertEqual(422, request(self.url + "/query", raw=b"{bad")[0])
        self.assertEqual(422, request(self.url + "/query")[0])
        self.assertEqual(422, request(self.url + "/query?key=")[0])
        self.assertEqual((200, []), request(self.url + "/log"))

    def test_empty_post_key_follows_supplied_schema(self):
        self.assertEqual((200, {"key": "", "value": 1}),
                         request(self.url + "/query", {"key": "", "value": 1}))
        self.assertEqual(422, request(self.url + "/query?key=")[0])

    def test_extra_fields_are_not_raft_commands(self):
        self.assertEqual((200, {"key": "x", "value": "y"}), request(
            self.url + "/query", {"key": "x", "value": "y", "type": "NoOp"}))
        self.assertEqual([{"key": "x", "value": "y"}], request(self.url + "/log")[1])

    def test_supplied_spec_routes_and_configs(self):
        root = Path(__file__).parent
        schema = json.loads((root / "client_openapi.json").read_text(encoding="utf-8"))
        for path, methods in schema["paths"].items():
            for method in methods:
                self.assertIn((method.upper(), path), self.running.server.routes)
        for file in (root / "raft_stage3" / "configs").glob("*.json"):
            self.assertEqual(100, load_config(file).append_entries_batch_size)


class ClusterTest(unittest.TestCase):
    def setUp(self):
        # Bind port 0 first; fill peer maps before starting any node threads.
        self.nodes = [RunningNode(config("node%s" % i, append_entries_batch_size=2), i)
                      for i in range(1, 4)]
        for item in self.nodes:
            self.addCleanup(item.stop)
        urls = {item.node.config.node_id: item.url for item in self.nodes}
        for item in self.nodes:
            item.node.config.peers.update({k: v for k, v in urls.items()
                                           if k != item.node.config.node_id})
            item.start()
        self.leader = self.find_leader(self.nodes)
        wait_for(lambda: all(item.node.status()["leader_id"] == self.leader.node.config.node_id
                            for item in self.nodes))

    def find_leader(self, nodes):
        return wait_for(lambda: next((n for n in nodes
                                     if n.node.status()["role"] == "leader"), None))

    def test_replication_follower_redirect_catchup_and_failover(self):
        leader_node = self.leader
        followers = [n for n in self.nodes if n is not leader_node]
        for follower in followers:
            for path, payload in (("/query", {"key": "x", "value": 1}), ("/query?key=x", None)):
                code, body = request(follower.url + path, payload)
                self.assertEqual(307, code)
                self.assertEqual(leader_node.url, body["leader_url"])
        self.assertEqual(200, request(leader_node.url + "/query", {"key": "x", "value": 1})[0])
        wait_for(lambda: all(n.node.status()["state_machine"]["data"].get("x") == 1
                            for n in self.nodes))
        offline = followers[0]
        offline.stop()
        for i in range(5):
            self.assertEqual(200, request(leader_node.url + "/query", {"key": "x", "value": i})[0])
        old_config = offline.node.config
        restart_config = NodeConfig(
            old_config.node_id, "127.0.0.1", offline.server.server_address[1],
            old_config.peers, election_timeout_min=0.4, election_timeout_max=0.8,
            heartbeat_interval=0.06, rpc_timeout=0.15, append_entries_batch_size=2,
        )
        restarted = RunningNode(restart_config, 20)
        self.addCleanup(restarted.stop)
        restarted.start()
        wait_for(lambda: restarted.node.status()["state_machine"]["data"].get("x") == 4)
        leader_node.stop()
        successor = self.find_leader([followers[1], restarted])
        self.assertEqual((200, {"key": "x", "value": 4}),
                         request(successor.url + "/query?key=x"))

    def test_isolated_old_leader_cannot_serve_stale_read(self):
        old = self.leader
        self.assertEqual(200, request(old.url + "/query", {"key": "x", "value": "old"})[0])
        wait_for(lambda: all(n.node.status()["state_machine"]["data"].get("x") == "old"
                            for n in self.nodes))
        for item in self.nodes:
            original = item.node._post_json
            def blocked(url, payload, item=item, original=original):
                if item is old or url.startswith(old.url + "/"):
                    return None
                return original(url, payload)
            mock = patch.object(item.node, "_post_json", side_effect=blocked)
            mock.start()
            self.addCleanup(mock.stop)
        successor = self.find_leader([n for n in self.nodes if n is not old])
        self.assertEqual(200, request(successor.url + "/query",
                                     {"key": "x", "value": "new"})[0])
        self.assertEqual((200, {"key": "x", "value": "new"}),
                         request(successor.url + "/query?key=x"))
        self.assertEqual("leader", old.node.status()["role"])
        self.assertEqual(504, request(old.url + "/query?key=x")[0])
        self.assertEqual(504, request(old.url + "/query", {"key": "x", "value": "bad"})[0])
        self.assertEqual((200, {"key": "x", "value": "new"}),
                         request(successor.url + "/query?key=x"))


if __name__ == "__main__":
    unittest.main()
