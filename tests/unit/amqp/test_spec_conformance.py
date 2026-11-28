from __future__ import annotations

import asyncio
import logging
from typing import Any, cast
from unittest.mock import patch

import pytest

from repid.connections.amqp._uamqp import _decode as decode
from repid.connections.amqp._uamqp import _encode as encode
from repid.connections.amqp._uamqp import endpoints, message, outcomes, performatives
from repid.connections.amqp._uamqp.amqptypes import AMQPTypes, FieldDefinition
from repid.connections.amqp._uamqp.endpoints import Source
from repid.connections.amqp._uamqp.outcomes import Accepted
from repid.connections.amqp._uamqp.performatives import (
    AttachFrame,
    BeginFrame,
    DetachFrame,
    Error,
    FlowFrame,
    OpenFrame,
    SASLMechanism,
    SASLOutcome,
    SenderSettleMode,
)
from repid.connections.amqp.protocol.connection import AmqpConnection, ConnectionConfig
from repid.connections.amqp.protocol.links import SenderLink
from repid.connections.amqp.protocol.session import Session, SessionError
from tests.waiting import wait_until

from .utils import FakeConnection

# Byte vectors follow OASIS AMQP 1.0 Part 1 §1.6. The composite frames below were produced by
# Apache Qpid Proton 0.41, an independent implementation, to pin down what peers put on the wire.
PROTON_OPEN_WITH_EMPTY_CAPABILITIES = bytes.fromhex(
    "005310c0230aa10163404040404040e00200b340c11202a30770726f64756374a10670726f746f6e",
)
PROTON_SASL_MECHANISMS_SINGLE_SYMBOL = bytes.fromhex("005340c00801a305504c41494e")
PROTON_ATTACH_SYMBOLIC_DESCRIPTOR = bytes.fromhex(
    "00a310616d71703a6174746163683a6c697374c00903a1046c696e6b4341",
)
PROTON_ACCEPTED_SYMBOLIC_DESCRIPTOR = bytes.fromhex("00a312616d71703a61636365707465643a6c69737445")
ATTACH_WITH_MID_LIST_NULLS = bytes.fromhex("005312c0100aa1046c696e6b434140404040404043")


def _frame(body: bytes, frame_type: int = 0) -> bytes:
    return (8 + len(body)).to_bytes(4, "big") + bytes([2, frame_type, 0, 0]) + body


def _decode_value(wire: bytes) -> object:
    buffer = memoryview(wire)
    rest, value = decode._DECODE_MAP[buffer[0]](buffer[1:])
    assert rest.tobytes() == b"", "decoder must consume exactly one encoded value"
    return value


# Part 1 §1.6: a decoder must accept every valid encoding, not only the narrowest one.
@pytest.mark.parametrize(
    ("wire", "expected"),
    [
        pytest.param("40", None, id="null"),
        pytest.param("41", True, id="true"),
        pytest.param("42", False, id="false"),
        pytest.param("5601", True, id="boolean_byte_true"),
        pytest.param("5600", False, id="boolean_byte_false"),
        pytest.param("50ff", 255, id="ubyte"),
        pytest.param("5180", -128, id="byte"),
        pytest.param("60ffff", 65535, id="ushort"),
        pytest.param("618000", -32768, id="short"),
        pytest.param("43", 0, id="uint0"),
        pytest.param("5205", 5, id="smalluint"),
        pytest.param("7000000005", 5, id="uint"),
        pytest.param("44", 0, id="ulong0"),
        pytest.param("5305", 5, id="smallulong"),
        pytest.param("800000000000000005", 5, id="ulong"),
        pytest.param("54fe", -2, id="smallint"),
        pytest.param("71fffffffe", -2, id="int"),
        pytest.param("55fe", -2, id="smalllong"),
        pytest.param("81fffffffffffffffe", -2, id="long"),
        pytest.param("833ff0000000000000", 0x3FF0000000000000, id="timestamp"),
        pytest.param("a0026869", b"hi", id="vbin8"),
        pytest.param("b0000000026869", b"hi", id="vbin32"),
        pytest.param("a1026869", "hi", id="str8"),
        pytest.param("b1000000026869", "hi", id="str32"),
        pytest.param("a3026869", "hi", id="sym8"),
        pytest.param("b3000000026869", "hi", id="sym32"),
        pytest.param("45", [], id="list0"),
        pytest.param("c00100", [], id="list8_empty"),
        pytest.param("d00000000400000000", [], id="list32_empty"),
        pytest.param("d00000000700000002435207", [0, 7], id="list32"),
        pytest.param("c10702a3016ba10176", {"k": "v"}, id="map8"),
        pytest.param("d10000000a00000002a3016ba10176", {"k": "v"}, id="map32"),
        pytest.param("e0050352010203", [1, 2, 3], id="array8_smalluint"),
        pytest.param("e00b02700000000100000002", [1, 2], id="array8_uint"),
        pytest.param("e0030243", [0, 0], id="array8_uint0"),
        pytest.param("f00000000a00000002a30161026263", ["a", "bc"], id="array32_sym8"),
    ],
)
def test_spec_decodes_every_valid_encoding(wire: str, expected: object) -> None:
    assert _decode_value(bytes.fromhex(wire)) == expected


@pytest.mark.parametrize(
    "wire",
    [pytest.param("e00200b3", id="array8"), pytest.param("f0000000050000000052", id="array32")],
)
def test_spec_decodes_empty_array(wire: str) -> None:
    assert _decode_value(bytes.fromhex(wire)) == []


def test_spec_decodes_peer_open_with_empty_capability_array() -> None:
    frame = cast(
        OpenFrame,
        decode.bytes_to_performative(_frame(PROTON_OPEN_WITH_EMPTY_CAPABILITIES)),
    )

    assert (frame.container_id, frame.offered_capabilities, frame.properties) == (
        "c",
        [],
        {"product": "proton"},
    )


@pytest.mark.parametrize(
    ("value", "amqp_type", "wire"),
    [
        pytest.param(0, AMQPTypes.uint, "43", id="uint0"),
        pytest.param(255, AMQPTypes.uint, "52ff", id="smalluint"),
        pytest.param(256, AMQPTypes.uint, "7000000100", id="uint"),
        pytest.param(0, AMQPTypes.ulong, "44", id="ulong0"),
        pytest.param(0x10, AMQPTypes.ulong, "5310", id="smallulong"),
        pytest.param(-1, AMQPTypes.int, "54ff", id="smallint"),
        pytest.param(True, AMQPTypes.boolean, "5601", id="boolean"),
        pytest.param("hi", AMQPTypes.string, "a1026869", id="str8"),
        pytest.param("hi", AMQPTypes.symbol, "a3026869", id="sym8"),
        pytest.param(b"hi", AMQPTypes.binary, "a0026869", id="vbin8"),
        pytest.param([], AMQPTypes.list, "45", id="list0"),
    ],
)
def test_spec_encodes_canonical_bytes(value: object, amqp_type: AMQPTypes, wire: str) -> None:
    output = bytearray()
    encode._ENCODE_MAP[amqp_type.value](output, value)

    assert output.hex() == wire


def test_spec_encodes_empty_array_with_element_constructor() -> None:
    output = bytearray()
    encode._encode_typed_array(output, [], AMQPTypes.symbol)

    assert bytes(output)[:3] == bytes.fromhex("e00200")
    assert bytes(output)[3] in {0xA3, 0xB3}


def test_spec_encodes_empty_untyped_array_with_null_constructor() -> None:
    output = bytearray()
    encode._encode_array(output, [])

    assert output.hex() == "e0020040"


def test_spec_decodes_empty_array_from_peers_that_omit_the_constructor() -> None:
    # Older repid versions wrote empty arrays without a constructor; the size still bounds them.
    assert _decode_value(bytes.fromhex("e00100")) == []


# Part 2 §2.7, Part 3 §3.2, §3.4, §3.5 and Part 5 §5.3: descriptor codes and field order.
SPEC_COMPOSITES: list[tuple[type[Any], int, list[str]]] = [
    (
        performatives.OpenFrame,
        0x10,
        [
            "container-id",
            "hostname",
            "max-frame-size",
            "channel-max",
            "idle-time-out",
            "outgoing-locales",
            "incoming-locales",
            "offered-capabilities",
            "desired-capabilities",
            "properties",
        ],
    ),
    (
        performatives.BeginFrame,
        0x11,
        [
            "remote-channel",
            "next-outgoing-id",
            "incoming-window",
            "outgoing-window",
            "handle-max",
            "offered-capabilities",
            "desired-capabilities",
            "properties",
        ],
    ),
    (
        performatives.AttachFrame,
        0x12,
        [
            "name",
            "handle",
            "role",
            "snd-settle-mode",
            "rcv-settle-mode",
            "source",
            "target",
            "unsettled",
            "incomplete-unsettled",
            "initial-delivery-count",
            "max-message-size",
            "offered-capabilities",
            "desired-capabilities",
            "properties",
        ],
    ),
    (
        performatives.FlowFrame,
        0x13,
        [
            "next-incoming-id",
            "incoming-window",
            "next-outgoing-id",
            "outgoing-window",
            "handle",
            "delivery-count",
            "link-credit",
            "available",
            "drain",
            "echo",
            "properties",
        ],
    ),
    (
        performatives.TransferFrame,
        0x14,
        [
            "handle",
            "delivery-id",
            "delivery-tag",
            "message-format",
            "settled",
            "more",
            "rcv-settle-mode",
            "state",
            "resume",
            "aborted",
            "batchable",
        ],
    ),
    (
        performatives.DispositionFrame,
        0x15,
        ["role", "first", "last", "settled", "state", "batchable"],
    ),
    (performatives.DetachFrame, 0x16, ["handle", "closed", "error"]),
    (performatives.EndFrame, 0x17, ["error"]),
    (performatives.CloseFrame, 0x18, ["error"]),
    (performatives.Error, 0x1D, ["condition", "description", "info"]),
    (performatives.SASLMechanism, 0x40, ["sasl-server-mechanisms"]),
    (performatives.SASLInit, 0x41, ["mechanism", "initial-response", "hostname"]),
    (performatives.SASLChallenge, 0x42, ["challenge"]),
    (performatives.SASLResponse, 0x43, ["response"]),
    (performatives.SASLOutcome, 0x44, ["code", "additional-data"]),
    (message.Header, 0x70, ["durable", "priority", "ttl", "first-acquirer", "delivery-count"]),
    (
        message.Properties,
        0x73,
        [
            "message-id",
            "user-id",
            "to",
            "subject",
            "reply-to",
            "correlation-id",
            "content-type",
            "content-encoding",
            "absolute-expiry-time",
            "creation-time",
            "group-id",
            "group-sequence",
            "reply-to-group-id",
        ],
    ),
    (outcomes.Received, 0x23, ["section-number", "section-offset"]),
    (outcomes.Accepted, 0x24, []),
    (outcomes.Rejected, 0x25, ["error"]),
    (outcomes.Released, 0x26, []),
    (outcomes.Modified, 0x27, ["delivery-failed", "undeliverable-here", "message-annotations"]),
    (
        endpoints.Source,
        0x28,
        [
            "address",
            "durable",
            "expiry-policy",
            "timeout",
            "dynamic",
            "dynamic-node-properties",
            "distribution-mode",
            "filter",
            "default-outcome",
            "outcomes",
            "capabilities",
        ],
    ),
    (
        endpoints.Target,
        0x29,
        [
            "address",
            "durable",
            "expiry-policy",
            "timeout",
            "dynamic",
            "dynamic-node-properties",
            "capabilities",
        ],
    ),
]
# Python names that differ from the spec's field names; the wire format is positional.
FIELD_ALIASES = {
    "idle_timeout": "idle-time-out",
    "send_settle_mode": "snd-settle-mode",
    "filters": "filter",
}


@pytest.mark.parametrize(
    ("cls", "code", "spec_fields"),
    [
        pytest.param(cls, code, spec_fields, id=cls.__name__)
        for cls, code, spec_fields in SPEC_COMPOSITES
    ],
)
def test_spec_composite_descriptor_and_field_order(
    cls: type[Any],
    code: int,
    spec_fields: list[str],
) -> None:
    fields = [
        FIELD_ALIASES.get(name, name.replace("_", "-"))
        for name, _ in encode._get_performative_fields(cls)
    ]

    assert (cls.CODE, fields) == (code, spec_fields)


# Part 2 §2.8: restricted types travel as their primitive type.
@pytest.mark.parametrize(
    ("field_type", "primitive"),
    [
        pytest.param(FieldDefinition.handle, AMQPTypes.uint, id="handle"),
        pytest.param(FieldDefinition.seconds, AMQPTypes.uint, id="seconds"),
        pytest.param(FieldDefinition.milliseconds, AMQPTypes.uint, id="milliseconds"),
        pytest.param(FieldDefinition.delivery_tag, AMQPTypes.binary, id="delivery_tag"),
        pytest.param(FieldDefinition.delivery_number, AMQPTypes.uint, id="delivery_number"),
        pytest.param(FieldDefinition.transfer_number, AMQPTypes.uint, id="transfer_number"),
        pytest.param(FieldDefinition.sequence_no, AMQPTypes.uint, id="sequence_no"),
        pytest.param(FieldDefinition.message_format, AMQPTypes.uint, id="message_format"),
        pytest.param(FieldDefinition.role, AMQPTypes.boolean, id="role"),
        pytest.param(FieldDefinition.sender_settle_mode, AMQPTypes.ubyte, id="sender_settle_mode"),
        pytest.param(
            FieldDefinition.receiver_settle_mode,
            AMQPTypes.ubyte,
            id="receiver_settle_mode",
        ),
        pytest.param(FieldDefinition.sasl_code, AMQPTypes.ubyte, id="sasl_code"),
        pytest.param(FieldDefinition.terminus_durability, AMQPTypes.uint, id="terminus_durability"),
        pytest.param(FieldDefinition.expiry_policy, AMQPTypes.symbol, id="expiry_policy"),
        pytest.param(FieldDefinition.ietf_language_tag, AMQPTypes.symbol, id="ietf_language_tag"),
    ],
)
def test_spec_restricted_type_wire_primitive(
    field_type: FieldDefinition,
    primitive: AMQPTypes,
) -> None:
    assert encode._FIELD_DEFINITION_TO_AMQP_TYPE[field_type] is primitive


def test_spec_frame_header_and_heartbeat() -> None:
    open_frame = encode.performative_to_bytes(OpenFrame(container_id="c"), channel=3)
    sasl_frame = encode.performative_to_bytes(SASLOutcome(code=0))

    assert (int.from_bytes(open_frame[:4], "big"), open_frame[4:8]) == (
        len(open_frame),
        bytes([2, 0, 0, 3]),
    )
    assert sasl_frame[4:6] == bytes([2, 1])
    assert encode.performative_to_bytes(performatives.EmptyFrame(), channel=5) == bytes.fromhex(
        "0000000802000005",
    )


def test_spec_composite_with_fewer_fields_takes_defaults() -> None:
    attach = cast(
        AttachFrame,
        decode.bytes_to_performative(
            _frame(
                bytes.fromhex("005312c00903a1046c696e6b4341"),
            ),
        ),
    )

    assert (attach.send_settle_mode, attach.rcv_settle_mode, attach.incomplete_unsettled) == (
        SenderSettleMode.mixed,
        performatives.ReceiverSettleMode.first,
        False,
    )


# Part 1 §1.4: a null field is absent, so the field's default applies.
def test_spec_composite_null_field_takes_default() -> None:
    attach = cast(AttachFrame, decode.bytes_to_performative(_frame(ATTACH_WITH_MID_LIST_NULLS)))

    assert (attach.send_settle_mode, attach.rcv_settle_mode, attach.incomplete_unsettled) == (
        SenderSettleMode.mixed,
        performatives.ReceiverSettleMode.first,
        False,
    )


def test_spec_null_mandatory_field_without_default_stays_none() -> None:
    mechanisms = decode.bytes_to_performative(_frame(bytes.fromhex("005340c0020140"), 1))

    assert isinstance(mechanisms, SASLMechanism)
    assert mechanisms.sasl_server_mechanisms is None


# Part 1 §1.5: a descriptor is either the type's symbolic name or its numeric code.
def test_spec_decodes_symbolic_performative_descriptor() -> None:
    attach = decode.bytes_to_performative(_frame(PROTON_ATTACH_SYMBOLIC_DESCRIPTOR))

    assert isinstance(attach, AttachFrame)
    assert (attach.name, attach.handle, attach.role) == ("link", 0, True)


def test_spec_decodes_symbolic_outcome_descriptor() -> None:
    assert isinstance(_decode_value(PROTON_ACCEPTED_SYMBOLIC_DESCRIPTOR), Accepted)


# Part 2 §2.8: fields and filter-set maps are keyed by symbols.
def test_spec_fields_keys_are_symbols() -> None:
    body = encode._encode_performative_body(OpenFrame(container_id="c", properties={"k": "v"}))

    assert body.endswith(bytes.fromhex("c10702a3016ba10176"))


def test_spec_filter_set_keys_and_descriptors_are_symbols() -> None:
    selector = "apache.org:selector-filter:string"
    source = Source(address="q", filters={"sel": (selector, "x")})

    body = encode._encode_performative_body(source)

    assert bytes.fromhex("a303") + b"sel" in body
    assert bytes([0x00, 0xA3, len(selector)]) + selector.encode() in body


def test_spec_filter_set_accepts_numeric_descriptors_bytes_keys_and_null_filters() -> None:
    source = Source(address="q", filters={b"num": (0x468C00000004, "x"), "off": None})

    body = encode._encode_performative_body(source)

    assert bytes.fromhex("a3036e756d00800000468c00000004a10178") in body
    assert bytes.fromhex("a3036f666640") in body


def test_spec_fields_keep_non_string_keys() -> None:
    body = encode._encode_performative_body(OpenFrame(container_id="c", properties={1: "v"}))

    assert body.endswith(bytes.fromhex("c106025401a10176"))


# Part 1 §1.4: a field marked multiple may carry a single value instead of an array.
def test_spec_multiple_field_decodes_single_value() -> None:
    mechanisms = decode.bytes_to_performative(_frame(PROTON_SASL_MECHANISMS_SINGLE_SYMBOL, 1))

    assert isinstance(mechanisms, SASLMechanism)
    assert mechanisms.sasl_server_mechanisms == ["PLAIN"]


async def test_spec_sasl_accepts_single_offered_mechanism() -> None:
    connection = AmqpConnection(ConnectionConfig(host="h", username="u", password="p"))
    mechanisms = cast(
        SASLMechanism,
        decode.bytes_to_performative(_frame(PROTON_SASL_MECHANISMS_SINGLE_SYMBOL, 1)),
    )
    sent: list[Any] = []

    async def send_performative(_channel: int, performative: object) -> None:
        sent.append(performative)

    async def read_frame() -> tuple[int, object]:
        return 0, SASLOutcome(code=0)

    with (
        patch.object(connection._transport, "send_performative", side_effect=send_performative),
        patch.object(connection._transport, "read_frame", side_effect=read_frame),
    ):
        await connection._sasl_authenticate(mechanisms.sasl_server_mechanisms)

    assert sent[0].mechanism == "PLAIN"


# Part 2 §2.7.2: a handle must not exceed the partner's handle-max; freed handles can be reused.
async def test_spec_link_handles_respect_handle_max() -> None:
    session = Session(cast(AmqpConnection, FakeConnection()), channel=1)
    await session._state_machine.transition("send_begin")
    await session._handle_begin(
        BeginFrame(
            remote_channel=1,
            next_outgoing_id=0,
            incoming_window=10,
            outgoing_window=10,
            handle_max=0,
        ),
    )
    first = SenderLink(session, "first", "q", session._allocate_handle())
    session._links[first.name] = first
    session._links_by_handle[first._handle] = first

    session._remove_link(first)

    assert session._allocate_handle() == 0


async def _mapped_session(handle_max: int = 0xFFFFFFFF) -> Session:
    session = Session(cast(AmqpConnection, FakeConnection()), channel=1)
    await session._state_machine.transition("send_begin")
    await session._handle_begin(
        BeginFrame(
            remote_channel=1,
            next_outgoing_id=0,
            incoming_window=10,
            outgoing_window=10,
            handle_max=handle_max,
        ),
    )
    return session


def _register_attached(session: Session, name: str, remote_handle: int) -> SenderLink:
    link = SenderLink(session, name, "q", session._allocate_handle())
    session._links[name] = link
    session._links_by_handle[link._handle] = link
    link._remote_handle = remote_handle
    session._links_by_remote_handle[remote_handle] = link
    link._state_machine.transition_sync("send_attach")
    link._state_machine.transition_sync("recv_attach")
    return link


async def test_spec_link_handle_exhaustion_raises() -> None:
    session = await _mapped_session(handle_max=0)
    _register_attached(session, "first", remote_handle=7)

    with pytest.raises(SessionError, match="handle-max is 0"):
        session._allocate_handle()


async def test_spec_link_handle_is_reused_only_after_partner_answers_detach() -> None:
    session = await _mapped_session()
    first = _register_attached(session, "first", remote_handle=7)

    await first.detach()

    assert session._allocate_handle() == 1

    await session._handle_detach(DetachFrame(handle=7, closed=True))

    assert session._allocate_handle() == 0


def _attached_sender() -> tuple[SenderLink, FakeConnection]:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    sender = SenderLink(session, "sender", "q", 0)
    sender._state_machine.transition_sync("send_attach")
    sender._state_machine.transition_sync("recv_attach")
    return sender, connection


def _flow(**kwargs: Any) -> FlowFrame:
    return FlowFrame(
        next_incoming_id=0,
        incoming_window=100,
        next_outgoing_id=0,
        outgoing_window=100,
        handle=0,
        **kwargs,
    )


# Part 2 §2.6.7: a sender with nothing to send answers drain by spending its credit.
async def test_spec_sender_answers_drain_by_advancing_delivery_count() -> None:
    sender, connection = _attached_sender()

    await sender._handle_flow(_flow(delivery_count=0, link_credit=5, drain=True))

    replies = [frame for _, frame in connection.sent if isinstance(frame, FlowFrame)]
    assert [(f.handle, f.delivery_count, f.link_credit, f.drain) for f in replies] == [
        (0, 5, 0, True),
    ]


async def test_spec_sender_answers_echo_with_its_flow_state() -> None:
    sender, connection = _attached_sender()

    await sender._handle_flow(_flow(delivery_count=0, link_credit=5, echo=True))

    assert [type(frame) for _, frame in connection.sent] == [FlowFrame]


# Part 2 §2.6.5: a non-closing detach is answered with a non-closing detach.
async def test_spec_link_answers_suspending_detach_without_closing() -> None:
    sender, connection = _attached_sender()

    await sender._handle_detach(DetachFrame(handle=0, closed=False))

    replies = [frame for _, frame in connection.sent if isinstance(frame, DetachFrame)]
    assert [frame.closed for frame in replies] == [False]


async def test_spec_sender_finishes_drain_once_pending_send_completes() -> None:
    sender, connection = _attached_sender()
    release = asyncio.Event()

    async def slow_send(*_args: object, **_kwargs: object) -> None:
        await release.wait()

    with patch.object(sender, "_send", side_effect=slow_send):
        sending = asyncio.create_task(sender.send(b"x"))
        await wait_until(lambda: sender._pending_sends == 1)

        await sender._handle_flow(_flow(delivery_count=0, link_credit=5, drain=True))
        assert connection.sent == []

        release.set()
        await sending

    replies = [frame for _, frame in connection.sent if isinstance(frame, FlowFrame)]
    assert [(f.delivery_count, f.link_credit, f.drain) for f in replies] == [(5, 0, True)]


async def test_spec_link_logs_partner_detach_error(caplog: pytest.LogCaptureFixture) -> None:
    sender, _ = _attached_sender()

    with caplog.at_level(logging.WARNING):
        await sender._handle_detach(
            DetachFrame(
                handle=0,
                closed=True,
                error=Error(condition="amqp:link:detach-forced", description="bye"),
            ),
        )

    assert [r.message for r in caplog.records] == ["link.detach.error"]


async def test_spec_handle_of_link_detached_before_attach_waits_for_partner() -> None:
    session = await _mapped_session()
    pending = SenderLink(session, "pending", "q", session._allocate_handle())
    session._links[pending.name] = pending
    session._links_by_handle[pending._handle] = pending
    pending._state_machine.transition_sync("send_attach")

    await pending.detach()

    assert session._allocate_handle() == 1

    # The partner's ATTACH crossed our DETACH; the handle stays taken until its DETACH reply.
    await session._handle_attach(AttachFrame(name="pending", handle=9, role=True))
    assert session._allocate_handle() == 1

    await session._handle_detach(DetachFrame(handle=9, closed=True))
    assert session._allocate_handle() == 0


async def test_spec_failed_drain_reply_keeps_send_outcome() -> None:
    sender, connection = _attached_sender()
    release = asyncio.Event()

    async def slow_send(*_args: object, **_kwargs: object) -> None:
        await release.wait()

    with (
        patch.object(sender, "_send", side_effect=slow_send),
        patch.object(connection, "send_performative", side_effect=ConnectionError("gone")),
    ):
        sending = asyncio.create_task(sender.send(b"x"))
        await wait_until(lambda: sender._pending_sends == 1)
        await sender._handle_flow(_flow(delivery_count=0, link_credit=5, drain=True))

        release.set()
        await sending  # must not raise: the delivery itself succeeded

    assert (sender._delivery_count, sender.link_credit) == (5, 0)


def test_spec_empty_array_of_unsupported_type_raises_value_error() -> None:
    with pytest.raises(ValueError, match="empty array of described values"):
        encode._encode_typed_array(bytearray(), [], AMQPTypes.described)
