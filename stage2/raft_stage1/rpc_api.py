"""Only node-to-node Raft endpoints; no client command handling."""

from __future__ import annotations

from http import HTTPStatus
from typing import Any

from .node import RaftNode


class RaftRPCAPI:
    def __init__(self, node: RaftNode) -> None:
        self._node = node

    def routes(self) -> dict:
        return {
            ("POST", "/raft/request-vote"): self.request_vote,
            ("POST", "/raft/append-entries"): self.append_entries,
        }

    def request_vote(self, payload: dict[str, Any]) -> tuple[HTTPStatus, dict]:
        return HTTPStatus.OK, self._node.handle_request_vote(payload)

    def append_entries(self, payload: dict[str, Any]) -> tuple[HTTPStatus, dict]:
        return HTTPStatus.OK, self._node.handle_append_entries(payload)
