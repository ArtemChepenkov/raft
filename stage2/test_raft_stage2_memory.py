from __future__ import annotations

import unittest
from unittest.mock import patch

from raft_stage1.client import CommandService
from raft_stage1.client_api import ClientAPI
from raft_stage1.config import ConfigError, NodeConfig
from raft_stage1.node import CommitTimeoutError, NotLeaderError, RaftNode
from raft_stage1.state_machine import CommandStateMachine
from test_raft_stage2 import RunningNode, request_json, wait_until


def make_node(*, peers=None, batch=2):
    return RaftNode(NodeConfig(
        node_id="node1", host="127.0.0.1", port=0,
        peers={} if peers is None else peers,
        append_entries_batch_size=batch,
    ))


def make_leader(node, term=3):
    node._stopped.clear()
    with node._lock:
        node._current_term = term
        node._become_leader_locked()


def append(node, entries, *, term=3, prev=0, prev_term=0, commit=0):
    return node.handle_append_entries({
        "term": term, "leader_id": "leader", "prev_log_index": prev,
        "prev_log_term": prev_term, "entries": entries, "leader_commit": commit,
    })


class MemoryReplicationTest(unittest.TestCase):
    def test_command_results_are_scoped_to_request_and_detached(self):
        node = make_node()
        make_leader(node)
        service = CommandService(node)
        first = service.append_commands(["earlier"])
        commands = [{"operation": "set", "key": "name", "value": "Artem"}, None]
        second = service.append_commands(commands)
        self.assertEqual([1], [r["index"] for r in first["results"]])
        self.assertEqual([2, 3], [r["index"] for r in second["results"]])
        for result in second["results"]:
            self.assertEqual("recorded_only", result["status"])
            self.assertIsNone(result["result"])
            self.assertIn("Прикладное действие не выполнялось.", result["message"])
        self.assertEqual(["earlier", *commands], node.status()["state_machine"]["commands"])
        second["results"][0]["status"] = "changed by caller"
        second["results"].clear()
        with node._lock:
            self.assertEqual("recorded_only", node._state_machine.results_for(2, 3)[0]["status"])

    def test_state_machine_produces_results_only_after_apply(self):
        machine = CommandStateMachine()
        with self.assertRaises(ValueError):
            machine.results_for(1, 1)
        outcome = machine.apply(1, {"op": "delete", "key": "name"})
        self.assertEqual("recorded_only", outcome["status"])
        outcome["status"] = "changed by caller"
        self.assertEqual("recorded_only", machine.results_for(1, 1)[0]["status"])
        with self.assertRaises(ValueError):
            machine.apply(1, "duplicate")
        with self.assertRaises(ValueError):
            machine.results_for(1, 2)

    def test_client_errors_do_not_claim_an_application_result(self):
        follower = make_node()
        status, response = ClientAPI(follower).append({"command": "A"})
        self.assertEqual(409, status)
        self.assertNotIn("results", response)
        leader = make_node(peers={"node2": "http://127.0.0.1:1"})
        make_leader(leader)
        status, response = ClientAPI(leader).append({
            "command": "A", "timeout_seconds": 0.02,
        })
        self.assertEqual(504, status)
        self.assertNotIn("results", response)
        self.assertEqual([], leader.status()["state_machine"]["commands"])

    def test_singleton_commits_and_applies_without_rpc_or_disk(self):
        node = make_node()
        make_leader(node)
        command = {"values": ["A"]}
        with patch("builtins.open", side_effect=AssertionError("disk access")):
            result = CommandService(node).append_commands([command, "B"])
            fresh = RaftNode(node.config)
        command["values"].append("changed")
        self.assertEqual(2, result["commit_index"])
        self.assertEqual(2, result["last_applied"])
        self.assertTrue(all(e["applied"] for e in result["entries"]))
        state = node.status()["state_machine"]
        self.assertEqual([{"values": ["A"]}, "B"], state["commands"])
        state["commands"].clear()
        self.assertEqual(2, node.status()["state_machine"]["applied_count"])
        self.assertEqual([], fresh.log_view()["entries"])
        self.assertEqual(0, fresh.status()["term"])
        self.assertIsNone(fresh.status()["voted_for"])

    def test_no_quorum_leaves_entries_uncommitted_and_unapplied(self):
        node = make_node(peers={"node2": "http://127.0.0.1:1"})
        make_leader(node)
        with self.assertRaises(CommitTimeoutError):
            CommandService(node).append_commands(["pending"], timeout=0.02)
        state = node.status()
        self.assertEqual(1, state["log"]["uncommitted_count"])
        self.assertEqual(0, state["log"]["commit_index"])
        self.assertEqual([], state["state_machine"]["commands"])

    def test_batches_and_conflict_backtracking_replicate_all_entries(self):
        leader = make_node(peers={"node2": "http://127.0.0.1:1"}, batch=2)
        follower = make_node()
        make_leader(leader)
        proposal = leader.propose_commands(["A", "B", "C", "D", "E"])
        # Simulate a newly elected leader which does not know follower progress.
        leader._next_index["node2"] = 6
        batches = []
        def rpc(url, payload):
            batches.append(len(payload["entries"]))
            return follower.handle_append_entries(payload)
        with patch.object(leader, "_post_json", side_effect=rpc):
            leader._replicate_to_peer("node2", "http://127.0.0.1:1", 3)
            # Notify the last follower of the new commit index.
            leader._replicate_to_peer("node2", "http://127.0.0.1:1", 3)
        self.assertEqual([0, 2, 2, 1, 0], batches)
        self.assertEqual(5, leader.wait_for_commit(proposal, timeout=1)["last_applied"])
        self.assertEqual(["A", "B", "C", "D", "E"],
                         follower.status()["state_machine"]["commands"])

    def test_partial_batch_and_heartbeat_do_not_apply_conflicting_tail(self):
        node = make_node()
        entries = [{"term": 1, "command": x} for x in ["A", "X", "Y"]]
        append(node, entries, term=1)
        # Leader confirms A, but X/Y have not been checked against its log.
        append(node, [], prev=1, prev_term=1, commit=3)
        self.assertEqual(["A"], node.status()["state_machine"]["commands"])
        append(node, entries[:1], commit=3)
        self.assertEqual(1, node.log_view()["commit_index"])
        replacement = [{"term": 3, "command": x} for x in ["B", "C"]]
        append(node, replacement, prev=1, prev_term=1, commit=3)
        # Retransmission and heartbeat must not apply commands twice.
        append(node, replacement, prev=1, prev_term=1, commit=3)
        append(node, [], prev=3, prev_term=3, commit=3)
        self.assertEqual(["A", "B", "C"], node.status()["state_machine"]["commands"])

    def test_old_term_needs_current_term_entry_for_commit(self):
        node = make_node(peers={"node2": "http://127.0.0.1:1"})
        append(node, [{"term": 1, "command": "old"}], term=1)
        make_leader(node, term=2)
        with node._lock:
            node._match_index["node2"] = 1
            self.assertFalse(node._advance_commit_index_locked())
        node.propose_commands(["new"])
        with node._lock:
            node._match_index["node2"] = 2
            self.assertTrue(node._advance_commit_index_locked())
        self.assertEqual(["old", "new"], node.status()["state_machine"]["commands"])

    def test_uncommitted_commands_and_future_terms_are_not_reported_as_success(self):
        node = make_node(peers={"node2": "http://127.0.0.1:1"})
        make_leader(node)
        proposal = node.propose_commands(["A"])
        with node._lock:
            node._become_follower_locked(4, leader_id="node2")
        with self.assertRaises(NotLeaderError):
            node.wait_for_commit(proposal, timeout=1)
        self.assertEqual([], node.status()["state_machine"]["commands"])

    def test_rpc_response_cannot_acknowledge_unsent_entries(self):
        node = make_node(peers={"node2": "http://127.0.0.1:1"}, batch=1)
        make_leader(node)
        node.propose_commands(["A", "B"])
        with patch.object(node, "_post_json", return_value={
            "term": 3, "success": True, "match_index": 2
        }):
            node._replicate_to_peer("node2", "http://127.0.0.1:1", 3)
        self.assertEqual(0, node.log_view()["commit_index"])

    def test_http_client_and_rpc_are_separate_and_validation_still_works(self):
        config = NodeConfig(
            node_id="node1", host="127.0.0.1", port=0, peers={},
            election_timeout_min=0.1, election_timeout_max=0.2,
            heartbeat_interval=0.03,
        )
        running = RunningNode(config, seed=1)
        running.start()
        url = "http://127.0.0.1:%s" % running.server.server_address[1]
        try:
            wait_until(lambda: running.node.status()["role"] == "leader")
            for payload in ({}, {"commands": []}, {"command": 1, "commands": [1]},
                            {"command": 1, "timeout_seconds": float("nan")}):
                code, _ = request_json(url + "/log/entries", method="POST", payload=payload)
                self.assertEqual(400, code)
            code, result = request_json(
                url + "/log/entries", method="POST", payload={"commands": ["A", "B"]}
            )
            self.assertEqual(201, code)
            self.assertEqual(2, result["last_applied"])
            self.assertEqual([1, 2], [r["index"] for r in result["results"]])
            self.assertTrue(all(r["status"] == "recorded_only" for r in result["results"]))
            self.assertTrue(all(r["result"] is None for r in result["results"]))
            # The single-command form also returns the actual state-machine outcome.
            code, result = request_json(
                url + "/log/entries", method="POST",
                payload={"command": {"operation": "set", "key": "name", "value": "Artem"}},
            )
            self.assertEqual(201, code)
            self.assertEqual(1, len(result["results"]))
            self.assertEqual(3, result["results"][0]["index"])
            self.assertEqual("recorded_only", result["results"][0]["status"])
            self.assertIn("Прикладное действие не выполнялось.", result["results"][0]["message"])
            self.assertEqual(404, request_json(url + "/unknown")[0])
            self.assertEqual(400, request_json(
                url + "/raft/append-entries", method="POST", payload={"command": "C"}
            )[0])
            self.assertEqual(["A", "B", {"operation": "set", "key": "name", "value": "Artem"}],
                             request_json(url + "/status")[1]["state_machine"]["commands"])
        finally:
            running.stop()

    def test_config_batch_size_is_positive_integer(self):
        self.assertEqual(100, NodeConfig("n", "127.0.0.1", 0, {}).append_entries_batch_size)
        for value in (0, -1, True, 1.5, "10"):
            with self.subTest(value=value), self.assertRaises(ConfigError):
                make_node(batch=value)


if __name__ == "__main__":
    unittest.main()
