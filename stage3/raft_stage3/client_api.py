"""Public client routes implementing the supplied client_openapi.json."""
from __future__ import annotations

from http import HTTPStatus
from .client import KeyNotFoundError, KeyValueClient
from .node import CommitTimeoutError, NotLeaderError, RaftNode
from .state_machine import validate_command


def validation_error(location, message, kind="value_error"):
    return HTTPStatus.UNPROCESSABLE_ENTITY, {
        "detail": [{"loc": location, "msg": message, "type": kind}]
    }


class ClientAPI:
    def __init__(self, node: RaftNode, timeout: float = 5.0) -> None:
        self.node = node
        self.client = KeyValueClient(node, timeout)

    def routes(self) -> dict:
        return {
            ("POST", "/query"): self.put,
            ("GET", "/query"): self.get,
            ("GET", "/log"): self.log,
            ("GET", "/status"): self.status,
            ("GET", "/"): self.status,
            ("GET", "/health"): self.health,
        }

    def _call(self, operation, *args):
        try:
            return HTTPStatus.OK, operation(*args)
        except NotLeaderError as exc:
            status = HTTPStatus.TEMPORARY_REDIRECT if exc.leader_url else HTTPStatus.SERVICE_UNAVAILABLE
            return status, {"error": "not_leader",
                "leader_id": exc.leader_id, "leader_url": exc.leader_url}
        except CommitTimeoutError as exc:
            return HTTPStatus.GATEWAY_TIMEOUT, {"error": "commit_timeout",
                "first_index": exc.first_index, "last_index": exc.last_index}
        except KeyNotFoundError as exc:
            return HTTPStatus.NOT_FOUND, {"error": "key_not_found", "key": exc.args[0]}

    def put(self, payload):
        if not isinstance(payload, dict):
            return validation_error(["body"], "Input must be an object")
        for field in ("key", "value"):
            if field not in payload:
                return validation_error(["body", field], "Field required", "missing")
        if not isinstance(payload["key"], str):
            return validation_error(["body", "key"], "Input must be a string", "string_type")
        try:
            validate_command({"type": "HashtablePost", "key": payload["key"],
                              "value": payload["value"]})
        except (ValueError, TypeError, UnicodeError) as exc:
            return validation_error(["body", "value"], str(exc))
        return self._call(self.client.put, payload["key"], payload["value"])

    def get(self, query):
        keys = query.get("key")
        if not keys:
            return validation_error(["query", "key"], "Field required", "missing")
        key = keys[-1]
        if not key:
            return validation_error(["query", "key"], "Key must not be empty",
                                    "string_too_short")
        try:
            validate_command({"type": "NoOp", "read_key": key})
        except (ValueError, TypeError, UnicodeError) as exc:
            return validation_error(["query", "key"], str(exc))
        return self._call(self.client.get, key)

    def log(self, payload):
        return HTTPStatus.OK, self.node.user_log()

    def status(self, payload):
        return HTTPStatus.OK, self.node.status()

    def health(self, payload):
        return HTTPStatus.OK, {"status": "ok", "node_id": self.node.config.node_id}
