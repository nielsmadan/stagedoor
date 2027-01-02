import logging
import os
import socket
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from stagedoor.protocol import (
    INTERNAL,
    MAX_LINE,
    ProtocolError,
    bad_request,
    decode,
    encode,
    error_response,
)

log = logging.getLogger(__name__)

BACKLOG = 8
CLIENT_DEADLINE = 1.0

Handler = Callable[[str, Mapping[str, Any]], dict[str, Any]]


class Control:
    def __init__(self, path: Path, deadline: float = CLIENT_DEADLINE) -> None:
        self._path = path
        self._deadline = deadline
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if path.is_socket():
            path.unlink()
        self._listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        previous = os.umask(0o177)
        try:
            self._listener.bind(str(path))
        except OSError:
            self._listener.close()
            raise
        finally:
            os.umask(previous)
        self._listener.listen(BACKLOG)
        self._listener.setblocking(False)

    def fileno(self) -> int:
        return self._listener.fileno()

    def close(self) -> None:
        self._listener.close()
        self._path.unlink(missing_ok=True)

    def answer(self, handler: Handler, stopping: Callable[[], bool] = lambda: False) -> None:
        for _ in range(BACKLOG):
            if stopping():
                return
            try:
                client, _ = self._listener.accept()
            except BlockingIOError:
                return
            with client:
                try:
                    self._answer_one(client, handler)
                except OSError as exc:
                    log.warning("a control client went away: %s", exc)

    def _answer_one(self, client: socket.socket, handler: Handler) -> None:
        try:
            line = read_line(client, self._deadline)
        except ProtocolError as exc:
            answer = encode(error_response(exc))
        else:
            if line is None or hung_up(client):
                log.warning("ignored a control client that did not wait for its answer")
                return
            answer = respond(line, handler)
        client.settimeout(self._deadline)
        client.sendall(answer)


def read_line(client: socket.socket, seconds: float) -> bytes | None:
    ends = time.monotonic() + seconds
    line = b""
    while not line.endswith(b"\n"):
        remaining = ends - time.monotonic()
        if len(line) > MAX_LINE:
            raise bad_request(f"request is longer than {MAX_LINE} bytes")
        if remaining <= 0:
            raise bad_request(f"no complete request within {seconds:g} s")
        client.settimeout(remaining)
        try:
            part = client.recv(65536)
        except TimeoutError:
            continue
        if not part:
            return None
        line += part
    return line


def hung_up(client: socket.socket) -> bool:
    client.setblocking(False)
    try:
        return client.recv(1, socket.MSG_PEEK) == b""
    except BlockingIOError:
        return False


def respond(line: bytes, handler: Handler) -> bytes:
    try:
        return encode(carry_out(line, handler))
    except UnicodeEncodeError:
        return encode(error_response(bad_request("the request contains invalid Unicode")))


def carry_out(line: bytes, handler: Handler) -> dict[str, Any]:
    op: object = None
    try:
        request = decode(line)
        op = request.get("op")
        if not isinstance(op, str):
            raise bad_request("op must be a string")
        return {"ok": True, **handler(op, request)}
    except ProtocolError as exc:
        return error_response(exc)
    except Exception:
        log.exception("control request %r failed", op)
        return error_response(ProtocolError(INTERNAL, "internal error", permanent=False))
