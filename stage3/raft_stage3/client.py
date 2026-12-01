"""Application commands enter Raft here; application reads also require quorum."""
from __future__ import annotations

from .node import RaftNode


class KeyNotFoundError(KeyError):
    pass


class KeyValueClient:
    def __init__(self, node: RaftNode, timeout: float = 5.0) -> None:
        self.node = node
        self.timeout = timeout

    def _execute(self, command: dict) -> dict:
        proposal = self.node.propose_commands([command])
        return self.node.wait_for_commit(proposal, timeout=self.timeout)["results"][0]

    def put(self, key: str, value) -> dict:
        return self._execute({"type": "HashtablePost", "key": key, "value": value})

    def get(self, key: str) -> dict:
        # A committed NoOp with a read marker is a simple read barrier.
        # Followers apply it deterministically; it does not modify the dictionary.
        result = self._execute({"type": "NoOp", "read_key": key})
        if not result["found"]:
            raise KeyNotFoundError(key)
        return {"key": key, "value": result["value"]}
