"""Deterministic in-memory key-value state machine."""
from __future__ import annotations

import copy
import json
from typing import Any

MAX_REQUEST_BYTES = 64 * 1024 * 1024
TARGET_BATCH_BYTES = 1024 * 1024
MAX_BATCH_BYTES = MAX_REQUEST_BYTES - 8192


def validate_command(command: Any) -> dict:
    if not isinstance(command, dict):
        raise ValueError("command must be an object")
    kind = command.get("type")
    if kind == "HashtablePost":
        if not isinstance(command.get("key"), str) or "value" not in command:
            raise ValueError("key must be a string and value is required")
        value = command["value"]
        if not (
            value is None or isinstance(value, (str, bool, int, float, list, dict))
        ):
            raise ValueError("value must be string, boolean, number, array, object or null")
    elif kind == "NoOp":
        if "read_key" in command and (
            not isinstance(command["read_key"], str) or not command["read_key"]
        ):
            raise ValueError("read_key must be a non-empty string")
    else:
        raise ValueError("unknown command type")
    encoded = json.dumps(command, ensure_ascii=True, allow_nan=False).encode("utf-8")
    if len(encoded) + 128 > MAX_BATCH_BYTES:
        raise ValueError("command is too large for replication")
    return json.loads(encoded)


class KeyValueStateMachine:
    def __init__(self) -> None:
        self._data: dict[str, Any] = {}
        self._results: list[dict] = []

    @property
    def last_applied(self) -> int:
        return len(self._results)

    def apply(self, index: int, command: dict) -> dict:
        if index != self.last_applied + 1:
            raise ValueError("entries must be applied once, in order")
        command = validate_command(command)
        if command["type"] == "HashtablePost":
            key, value = command["key"], command["value"]
            self._data[key] = copy.deepcopy(value)
            result = {"key": key, "value": copy.deepcopy(value)}
        elif "read_key" in command:
            # Capture the read at this exact committed log position.
            key = command["read_key"]
            result = {"key": key, "found": key in self._data,
                      "value": copy.deepcopy(self._data.get(key))}
        else:
            result = {"status": "noop"}
        self._results.append(result)
        return copy.deepcopy(result)

    def results_for(self, first_index: int, last_index: int) -> list[dict]:
        if not 1 <= first_index <= last_index <= self.last_applied:
            raise ValueError("results are available only after apply")
        return copy.deepcopy(self._results[first_index - 1:last_index])

    def snapshot(self) -> dict:
        return {"type": "key_value", "last_applied": self.last_applied,
                "key_count": len(self._data), "data": copy.deepcopy(self._data)}
