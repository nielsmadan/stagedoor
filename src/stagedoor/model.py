from collections.abc import Mapping
from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class InboundMessage:
    id: int
    channel: str
    room: str
    sender_id: int
    sender_name: str
    text: str
    platform_message_id: int
    sent_at: str
    received_at: str


def inbound_to_json(msg: InboundMessage) -> dict[str, Any]:
    return asdict(msg)


def inbound_from_json(data: Mapping[str, Any]) -> InboundMessage:
    return InboundMessage(
        id=data["id"],
        channel=data["channel"],
        room=data["room"],
        sender_id=data["sender_id"],
        sender_name=data["sender_name"],
        text=data["text"],
        platform_message_id=data["platform_message_id"],
        sent_at=data["sent_at"],
        received_at=data["received_at"],
    )


@dataclass(frozen=True)
class OutboundRequest:
    room: str
    text: str
    silent: bool = False
    sender: str | None = None
    reply_to: int | None = None
    client_key: str | None = None
    markdown: bool = False
