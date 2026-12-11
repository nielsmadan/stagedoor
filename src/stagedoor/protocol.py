import json
import socket
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from stagedoor.guards import is_number

MAX_LINE = 1024 * 1024
REQUEST_DEADLINE = 10.0
MAX_PENDING_WAIT = 60.0
MAX_PENDING_LIMIT = 100

BAD_REQUEST = "bad_request"
UNKNOWN_ROOM = "unknown_room"
SEND_FAILED = "send_failed"
SEND_UNCERTAIN = "send_uncertain"
BUSY = "busy"
INTERNAL = "internal"


class ProtocolError(Exception):
    def __init__(
        self, code: str, message: str, *, permanent: bool, retry_after: float | None = None
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.permanent = permanent
        self.retry_after = retry_after

    def __str__(self) -> str:
        return f"{self.code}: {self.message}"


def bad_request(message: str) -> ProtocolError:
    return ProtocolError(BAD_REQUEST, message, permanent=True)


def error_response(error: ProtocolError) -> dict[str, Any]:
    return {
        "ok": False,
        "error": {
            "code": error.code,
            "message": error.message,
            "permanent": error.permanent,
            "retry_after": error.retry_after,
        },
    }


def error_from_response(response: Mapping[str, Any]) -> ProtocolError:
    error = response.get("error")
    if not isinstance(error, Mapping):
        return ProtocolError(INTERNAL, "malformed error response from serve", permanent=False)
    retry_after = error.get("retry_after")
    return ProtocolError(
        str(error.get("code", INTERNAL)),
        str(error.get("message", "")),
        permanent=error.get("permanent") is True,
        retry_after=float(retry_after) if is_number(retry_after) else None,
    )


def encode(obj: Mapping[str, Any]) -> bytes:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode() + b"\n"


def decode(line: bytes) -> dict[str, Any]:
    try:
        data = json.loads(line.decode())
    except (UnicodeDecodeError, ValueError):
        raise bad_request("line is not valid UTF-8 JSON") from None
    if not isinstance(data, dict):
        raise bad_request("line is not a JSON object")
    return data


class Client:
    def __init__(self, socket_path: Path, timeout: float = 90.0) -> None:
        self._path = socket_path
        self._timeout = timeout

    def _connect(self) -> socket.socket:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self._timeout)
        try:
            sock.connect(str(self._path))
        except OSError as exc:
            sock.close()
            raise ConnectionError(
                f"serve is not reachable at {self._path}: {exc.strerror or exc}"
            ) from None
        return sock

    def call(self, op: str, **fields: Any) -> dict[str, Any]:
        with self._connect() as sock:
            try:
                sock.sendall(encode({**fields, "op": op}))
                with sock.makefile("rb") as stream:
                    line = stream.readline()
            except OSError as exc:
                raise ProtocolError(
                    INTERNAL, f"connection to serve lost: {exc}", permanent=False
                ) from None
        if not line:
            raise ProtocolError(
                INTERNAL, "serve closed the connection without a response", permanent=False
            )
        try:
            response = decode(line)
        except ProtocolError:
            raise ProtocolError(
                INTERNAL, "malformed response from serve", permanent=False
            ) from None
        if response.get("ok") is True:
            return response
        raise error_from_response(response)
