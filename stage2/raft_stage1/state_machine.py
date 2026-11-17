"""In-memory application state. Raft invokes it in committed log order."""

from __future__ import annotations

import copy
from typing import Any


class CommandStateMachine:
    """Stage 2 applies a command by appending it to an ordered list."""

    def __init__(self) -> None:
        self._commands: list[Any] = []

    @property
    def last_applied(self) -> int:
        return len(self._commands)

    def apply(self, index: int, command: Any) -> None:
        if index != self.last_applied + 1:
            raise ValueError("commands must be applied once, in log order")
        self._commands.append(copy.deepcopy(command))

    def snapshot(self) -> dict[str, Any]:
        return {
            "type": "command_list",
            "last_applied": self.last_applied,
            "applied_count": len(self._commands),
            "commands": copy.deepcopy(self._commands),
        }
