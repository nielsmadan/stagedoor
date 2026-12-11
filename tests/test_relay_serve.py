import asyncio
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from conftest import sync
from relay_fakes import Clock, FakeCallboard
from serve_fakes import running, serve_config, topic_text
from stagedoor.config import Config
from stagedoor.protocol import Client
from stagedoor.relay.context import RelayDeps
from stagedoor.relay.loop import Relay
from stagedoor.relay.state import RelayState


def open_relay(config: Config, board: FakeCallboard, path: Path) -> tuple[Relay, RelayState]:
    state = RelayState(path)
    deps = RelayDeps(
        runner=board,
        serve=Client(config.socket, timeout=10),
        clock=Clock(),
        sleep=lambda _: None,
        env={},
    )
    return Relay(config, state, deps, lambda: False), state


@sync
async def test_relay_delivers_and_answers_through_a_running_serve(
    short_dir: Path, tmp_path: Path
) -> None:
    config = serve_config(short_dir, relay={"callboard_bin": "cb"})
    board = FakeCallboard(participants={"alice": "human"})
    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor(max_workers=1) as relay_thread:

        async def in_relay_thread[T](step: Callable[[], T]) -> T:
            return await loop.run_in_executor(relay_thread, step)

        async with running(config) as h:
            relay, state = await in_relay_thread(
                lambda: open_relay(config, board, tmp_path / "relay.sqlite")
            )
            try:
                await h.feed([topic_text(41, message_id=501, text="hi there")])
                await in_relay_thread(relay.setup.run)
                await in_relay_thread(relay.inbound.run)
                [post] = board.group_messages("tg-ops")
                assert post["body"].split("\n")[1:3] == [
                    "Telegram · ops · Alice Example · 10:00 UTC (#1):",
                    "hi there",
                ]
                assert (await h.call("inbound.pending", wait=0))["messages"] == []
                reply = board.post("group:tg-ops", "alice", "on it", parent=post["id"])
                await in_relay_thread(relay.replies.run)
                [sent] = h.fake.sent
                assert (sent["message_thread_id"], sent["text"]) == (3, "alice: on it")
                assert sent["reply_parameters"]["message_id"] == 501
                key = f"cb:{reply['id']}"
                replayed = await h.call("send", room="ops", text="on it", client_key=key)
                assert replayed["platform_message_ids"] == [9001]
                cursor = await in_relay_thread(lambda: state.cursor("tg-ops"))
                assert cursor.last_message_id == reply["id"]
            finally:
                await in_relay_thread(state.close)
