import json

from stagedoor.model import InboundMessage, OutboundRequest, inbound_from_json, inbound_to_json


def make_message() -> InboundMessage:
    return InboundMessage(
        id=42,
        channel="home",
        room="ops",
        sender_id=111111111,
        sender_name="Alice Example",
        text="hello",
        platform_message_id=7,
        sent_at="2026-12-10T14:02:00Z",
        received_at="2026-12-10T14:02:01Z",
    )


def test_inbound_round_trips_through_json() -> None:
    msg = make_message()
    wire = json.loads(json.dumps(inbound_to_json(msg)))
    assert inbound_from_json(wire) == msg


def test_inbound_json_has_every_field() -> None:
    assert inbound_to_json(make_message()) == {
        "id": 42,
        "channel": "home",
        "room": "ops",
        "sender_id": 111111111,
        "sender_name": "Alice Example",
        "text": "hello",
        "platform_message_id": 7,
        "sent_at": "2026-12-10T14:02:00Z",
        "received_at": "2026-12-10T14:02:01Z",
    }


def test_outbound_request_defaults() -> None:
    req = OutboundRequest(room="ops", text="hi")
    assert (req.silent, req.sender, req.reply_to, req.client_key, req.markdown) == (
        False,
        None,
        None,
        None,
        False,
    )
