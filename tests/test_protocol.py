import json
import socket
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

from stagedoor.protocol import (
    Client,
    ProtocolError,
    bad_request,
    decode,
    encode,
    error_from_response,
    error_response,
)


def test_encode_is_one_utf8_line() -> None:
    line = encode({"text": "zwei\nZeilen ü", "n": 1})
    assert line.endswith(b"\n")
    assert line.count(b"\n") == 1
    assert json.loads(line) == {"text": "zwei\nZeilen ü", "n": 1}
    assert "ü".encode() in line


def test_decode_round_trip() -> None:
    assert decode(encode({"op": "status"})) == {"op": "status"}


@pytest.mark.parametrize("line", [b"not json\n", b"\xff\xfe\n", b"[1, 2]\n", b'"text"\n'])
def test_decode_rejects_non_objects(line: bytes) -> None:
    with pytest.raises(ProtocolError) as raised:
        decode(line)
    assert raised.value.code == "bad_request"
    assert raised.value.permanent is True


def test_error_envelope_fields() -> None:
    error = ProtocolError("send_failed", "slow down", permanent=False, retry_after=12.0)
    assert error_response(error) == {
        "ok": False,
        "error": {
            "code": "send_failed",
            "message": "slow down",
            "permanent": False,
            "retry_after": 12.0,
        },
    }


def test_error_round_trips_through_response() -> None:
    parsed = error_from_response(error_response(bad_request("no room")))
    assert (parsed.code, parsed.message, parsed.permanent, parsed.retry_after) == (
        "bad_request",
        "no room",
        True,
        None,
    )


def test_malformed_error_response_is_internal() -> None:
    parsed = error_from_response({"ok": False, "error": "oops"})
    assert (parsed.code, parsed.permanent) == ("internal", False)


@contextmanager
def one_shot_server(path: Path, reply: Callable[[bytes], bytes]) -> Iterator[list[bytes]]:
    received: list[bytes] = []
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(str(path))
    listener.listen(1)

    def serve() -> None:
        conn, _ = listener.accept()
        with conn, conn.makefile("rb") as stream:
            line = stream.readline()
            received.append(line)
            conn.sendall(reply(line))

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield received
    finally:
        thread.join(timeout=5)
        listener.close()


def test_client_sends_op_and_fields(short_dir: Path) -> None:
    path = short_dir / "s.sock"
    with one_shot_server(path, lambda _line: encode({"ok": True, "acked": 2})) as received:
        assert Client(path).call("inbound.ack", ids=[1, 2]) == {"ok": True, "acked": 2}
    assert decode(received[0]) == {"op": "inbound.ack", "ids": [1, 2]}


def test_client_raises_protocol_error(short_dir: Path) -> None:
    path = short_dir / "s.sock"
    error = ProtocolError("send_failed", "429", permanent=False, retry_after=3)
    with (
        one_shot_server(path, lambda _line: encode(error_response(error))),
        pytest.raises(ProtocolError) as raised,
    ):
        Client(path).call("send", room="ops", text="hi")
    assert (raised.value.code, raised.value.permanent, raised.value.retry_after) == (
        "send_failed",
        False,
        3.0,
    )


@pytest.mark.parametrize("reply", [b"", b"garbage\n"])
def test_client_bad_or_missing_response_is_internal(short_dir: Path, reply: bytes) -> None:
    path = short_dir / "s.sock"
    with one_shot_server(path, lambda _line: reply), pytest.raises(ProtocolError) as raised:
        Client(path).call("status")
    assert (raised.value.code, raised.value.permanent) == ("internal", False)


def test_client_without_server_raises_connection_error(short_dir: Path) -> None:
    with pytest.raises(ConnectionError, match="not reachable"):
        Client(short_dir / "missing.sock").call("status")


def test_client_timeout_is_internal(short_dir: Path) -> None:
    path = short_dir / "s.sock"
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(str(path))
    listener.listen(1)
    try:
        with pytest.raises(ProtocolError) as raised:
            Client(path, timeout=0.1).call("status")
    finally:
        listener.close()
    assert (raised.value.code, raised.value.permanent) == ("internal", False)


def test_a_relay_that_is_not_running_is_named(short_dir: Path) -> None:
    with pytest.raises(ConnectionError, match="relay is not reachable"):
        Client(short_dir / "relay.sock", peer="relay").call("discussion.status", room="desk")
