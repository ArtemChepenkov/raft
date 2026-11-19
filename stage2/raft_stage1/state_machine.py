"""In-memory application state. Raft invokes it in committed log order."""

from __future__ import annotations

import copy
from typing import Any


class CommandStateMachine:
    """Stage 2 applies a command by appending it to an ordered list."""

    def __init__(self) -> None:
        self._commands: list[Any] = []
        self._results: list[dict[str, Any]] = []

    @property
    def last_applied(self) -> int:
        return len(self._commands)

    def apply(self, index: int, command: Any) -> dict[str, Any]:
        if index != self.last_applied + 1:
            raise ValueError("commands must be applied once, in log order")
        self._commands.append(copy.deepcopy(command))
        result = {
            "index": index,
            "status": "recorded_only",
            "result": None,
            "message": (
                "Команда добавлена в список машины состояний. "
                "Прикладное действие не выполнялось."
            ),
        }
        self._results.append(result)
        return copy.deepcopy(result)

    def results_for(self, first_index: int, last_index: int) -> list[dict[str, Any]]:
        """Return outcomes only for an already applied log range."""
        if not 1 <= first_index <= last_index <= self.last_applied:
            raise ValueError("results are available only for applied entries")
        return copy.deepcopy(self._results[first_index - 1 : last_index])

    def snapshot(self) -> dict[str, Any]:
        return {
            "type": "command_list",
            "last_applied": self.last_applied,
            "applied_count": len(self._commands),
            "commands": copy.deepcopy(self._commands),
        }
