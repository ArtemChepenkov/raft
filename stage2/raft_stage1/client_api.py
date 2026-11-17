"""Public HTTP endpoints and client-specific error mapping."""

from __future__ import annotations

from http import HTTPStatus
from typing import Any

from .client import CommandService
from .node import CommitTimeoutError, NotLeaderError, RaftNode


class ClientAPI:
    def __init__(self, node: RaftNode) -> None:
        self._node = node
        self._commands = CommandService(node)

    def routes(self) -> dict:
        return {
            ("GET", "/"): self.status,
            ("GET", "/status"): self.status,
            ("GET", "/log"): self.log,
            ("GET", "/log/entries"): self.log,
            ("GET", "/health"): self.health,
            ("POST", "/log/entries"): self.append,
        }

    def status(self, payload: dict[str, Any]) -> tuple[HTTPStatus, dict]:
        return HTTPStatus.OK, self._node.status()

    def log(self, payload: dict[str, Any]) -> tuple[HTTPStatus, dict]:
        return HTTPStatus.OK, self._node.log_view()

    def health(self, payload: dict[str, Any]) -> tuple[HTTPStatus, dict]:
        return HTTPStatus.OK, {"status": "ok", "node_id": self._node.config.node_id}

    def append(self, payload: dict[str, Any]) -> tuple[HTTPStatus, dict]:
        has_command = "command" in payload
        has_commands = "commands" in payload
        if has_command == has_commands:
            raise ValueError("provide exactly one of command or commands")
        commands = [payload["command"]] if has_command else payload["commands"]
        try:
            result = self._commands.append_commands(
                commands, timeout=payload.get("timeout_seconds", 5.0)
            )
            return HTTPStatus.CREATED, result
        except NotLeaderError as exc:
            return HTTPStatus.CONFLICT, {
                "error": "not_leader",
                "leader_id": exc.leader_id,
                "leader_url": exc.leader_url,
            }
        except CommitTimeoutError as exc:
            return HTTPStatus.GATEWAY_TIMEOUT, {
                "error": "commit_timeout",
                "first_index": exc.first_index,
                "last_index": exc.last_index,
            }
