"""Client command service, separate from node-to-node Raft RPCs."""

from __future__ import annotations

import json
import math
from typing import Any

from .node import RaftNode


class CommandService:
    def __init__(self, node: RaftNode) -> None:
        self._node = node

    def append_commands(
        self, commands: list[Any], *, timeout: float = 5.0
    ) -> dict[str, Any]:
        if not isinstance(commands, list) or not commands:
            raise ValueError("commands must be a non-empty list")
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise ValueError("timeout must be a positive finite number")
        try:
            safe_commands = json.loads(json.dumps(commands, allow_nan=False))
        except (TypeError, ValueError) as exc:
            raise ValueError("commands must contain valid JSON values") from exc

        proposal = self._node.propose_commands(safe_commands)
        return self._node.wait_for_commit(proposal, timeout=float(timeout))
