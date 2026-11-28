from __future__ import annotations

import datetime as dt
import decimal
import struct
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from typing import Annotated, Any, ClassVar
from unittest.mock import patch

import pytest

from repid.connections.amqp._uamqp import _decode as decode
from repid.connections.amqp._uamqp import _encode as encode
from repid.connections.amqp._uamqp import performatives
from repid.connections.amqp._uamqp._decode import (
    _construct_described_value,
    _construct_message,
    bytes_to_performative,
    decode_frame,
    transfer_frames_to_message,
)
from repid.connections.amqp._uamqp._encode import message_to_transfer_frames, performative_to_bytes
from repid.connections.amqp._uamqp.amqptypes import (
    TYPE,
    VALUE,
    AMQPTypes,
    FieldDefinition,
    ObjDefinition,
)
from repid.connections.amqp._uamqp.endpoints import Source
from repid.connections.amqp._uamqp.message import Header, Message, Properties
from repid.connections.amqp._uamqp.outcomes import Accepted
from repid.connections.amqp._uamqp.performatives import (
    AMQPTAnnotation,
    AttachFrame,
    BeginFrame,
    CloseFrame,
    DetachFrame,
    DispositionFrame,
    EndFrame,
    FlowFrame,
    OpenFrame,
    TransferFrame,
)


def test_performative_encoding_various_types() -> None:
    open_frame = OpenFrame(
        container_id="test-container",
        hostname="localhost",
        max_frame_size=65536,
    )
    encoded = performative_to_bytes(open_frame, 0)
    assert len(encoded) > 0

    begin_frame = BeginFrame(next_outgoing_id=1, incoming_window=5000, outgoing_window=5000)
    encoded = performative_to_bytes(begin_frame, 1)
    assert len(encoded) > 0

    empty_frame = performatives.EmptyFrame()
    encoded = performative_to_bytes(empty_frame, 2)
    assert encoded == b"\x00\x00\x00\x08\x02\x00\x00\x02"

    attach_frame = AttachFrame(name="test-link", handle=5, role=True, source=None, target=None)
    encoded = performative_to_bytes(attach_frame, 1)
    assert len(encoded) > 0

    flow_frame = FlowFrame(
        next_incoming_id=10,
        incoming_window=1000,
        next_outgoing_id=5,
        outgoing_window=1000,
        handle=5,
        delivery_count=0,
        link_credit=100,
    )
    encoded = performative_to_bytes(flow_frame, 1)
    assert len(encoded) > 0

    disposition_frame = DispositionFrame(
        role=True,
        first=1,
        last=10,
        settled=True,
        state=None,
        batchable=False,
    )
    encoded = performative_to_bytes(disposition_frame, 1)
    assert len(encoded) > 0

    detach_frame = DetachFrame(handle=5, closed=True, error=None)
    encoded = performative_to_bytes(detach_frame, 1)
    assert len(encoded) > 0

    end_frame = EndFrame(error=None)
    encoded = performative_to_bytes(end_frame, 1)
    assert len(encoded) > 0

    close_frame = CloseFrame(error=None)
    encoded = performative_to_bytes(close_frame, 0)
    assert len(encoded) > 0


def test_decode_frame_round_trip() -> None:
    payload = b"payload"
    msg = Message(data=[payload])
    frames = list(
        message_to_transfer_frames(
            message=msg,
            handle=0,
            delivery_id=1,
            delivery_tag=b"1",
            settled=True,
            max_frame_size=512,
        ),
    )

    encoded = performative_to_bytes(frames[0], 0)
    channel, performative = decode_frame(encoded)
    assert channel == 0
    assert isinstance(performative, TransferFrame)

    decoded_msg = transfer_frames_to_message(frames)
    assert decoded_msg.data == [payload]


def test_decode_described_known_descriptor_with_non_list_value() -> None:
    assert _construct_described_value(Accepted.CODE, "accepted") == "accepted"


def test_bytes_to_performative_rejects_too_small_frame() -> None:
    with pytest.raises(ValueError, match="Invalid frame size"):
        bytes_to_performative(struct.pack(">IBBH", 7, 2, 0, 0))


def test_bytes_to_performative_rejects_too_small_doff() -> None:
    with pytest.raises(ValueError, match="data offset"):
        bytes_to_performative(struct.pack(">IBBH", 8, 1, 0, 0))


def test_bytes_to_performative_rejects_size_smaller_than_doff() -> None:
    with pytest.raises(ValueError, match="smaller than data offset"):
        bytes_to_performative(struct.pack(">IBBH", 8, 3, 0, 0))


def test_decimal32_encoder_encodes_bytes() -> None:
    output = bytearray()
    encode._encode_decimal32(output, b"1234")

    assert output == b"\x741234"


def test_decimal32_encoder_rejects_decimal_instances() -> None:
    with pytest.raises(TypeError, match="not implemented"):
        encode._encode_decimal32(bytearray(), decimal.Decimal("1.0"))


def test_decimal32_encoder_rejects_wrong_width() -> None:
    with pytest.raises(ValueError, match="4 bytes"):
        encode._encode_decimal32(bytearray(), b"123")


def test_decimal64_encoder_encodes_bytes() -> None:
    output = bytearray()
    encode._encode_decimal64(output, b"12345678")

    assert output == b"\x8412345678"


def test_decimal64_encoder_rejects_decimal_instances() -> None:
    with pytest.raises(TypeError, match="not implemented"):
        encode._encode_decimal64(bytearray(), decimal.Decimal("1.0"))


def test_decimal64_encoder_rejects_wrong_width() -> None:
    with pytest.raises(ValueError, match="8 bytes"):
        encode._encode_decimal64(bytearray(), b"123")


def test_decimal128_encoder_encodes_bytes() -> None:
    output = bytearray()
    encode._encode_decimal128(output, b"1234567890abcdef")

    assert output == b"\x941234567890abcdef"


def test_decimal128_encoder_rejects_decimal_instances() -> None:
    with pytest.raises(TypeError, match="not implemented"):
        encode._encode_decimal128(bytearray(), decimal.Decimal("1.0"))


def test_decimal128_encoder_rejects_wrong_width() -> None:
    with pytest.raises(ValueError, match="16 bytes"):
        encode._encode_decimal128(bytearray(), b"123")


def test_char_encoder_encodes_single_character_string() -> None:
    output = bytearray()
    encode._encode_char(output, "A")

    assert output == b"\x73\x00\x00\x00A"


def test_char_encoder_rejects_multi_character_string() -> None:
    with pytest.raises(ValueError, match="single Unicode character"):
        encode._encode_char(bytearray(), "ab")


def test_char_encoder_rejects_out_of_range_code_point() -> None:
    with pytest.raises(ValueError, match="out of range"):
        encode._encode_char(bytearray(), 0x110000)


def test_symbol_encoder_rejects_non_ascii_bytes() -> None:
    with pytest.raises(UnicodeEncodeError):
        encode._encode_symbol(bytearray(), b"\xff")


def test_large_typed_array_uses_array32_encoding() -> None:
    output = bytearray()
    encode._encode_typed_array(output, list(range(256)), AMQPTypes.uint)

    assert output[0] == 0xF0


def test_message_id_encoder_encodes_uuid() -> None:
    output = bytearray()
    encode._encode_message_id(output, uuid.UUID(int=0))

    assert output.startswith(b"\x98")


def test_message_id_encoder_encodes_binary() -> None:
    output = bytearray()
    encode._encode_message_id(output, b"id")

    assert output.startswith(b"\xa0")


def test_annotations_encoder_accepts_ulong_keys() -> None:
    output = bytearray()
    encode._encode_annotations(output, [(1, "value")])

    assert output


def test_annotations_encoder_rejects_boolean_keys() -> None:
    with pytest.raises(TypeError, match="annotation keys"):
        encode._encode_annotations(bytearray(), [(False, "value")])


def test_application_properties_encoder_rejects_non_string_keys() -> None:
    with pytest.raises(TypeError, match="application-properties keys"):
        encode._encode_application_properties(bytearray(), [(1, "value")])


def test_performative_value_encoder_encodes_annotations_field() -> None:
    output = bytearray()
    encode._encode_performative_value(output, {"key": "value"}, FieldDefinition.annotations)

    assert output


def test_performative_value_encoder_encodes_application_properties_field() -> None:
    output = bytearray()
    encode._encode_performative_value(output, {"key": "value"}, FieldDefinition.app_properties)

    assert output


def test_encode_null() -> None:
    out = bytearray()
    encode._encode_null(out)
    assert out == b"\x40"


def test_encode_boolean() -> None:
    out = bytearray()
    encode._encode_boolean(out, True)
    assert out == b"\x56\x01"  # 0x56 is boolean, 0x41 is true, 0x42 is false.

    out = bytearray()
    encode._encode_boolean(out, True, with_constructor=False)
    assert out == b"\x01"

    out = bytearray()
    encode._encode_boolean(out, False, with_constructor=False)
    assert out == b"\x00"


def test_encode_ubyte() -> None:
    out = bytearray()
    encode._encode_ubyte(out, 255)
    assert out == b"\x50\xff"

    # Error case
    with pytest.raises(ValueError, match="Unsigned byte value"):
        encode._encode_ubyte(bytearray(), 256)

    with pytest.raises(ValueError, match="Unsigned byte value"):
        encode._encode_ubyte(bytearray(), -1)

    # Bytes input coverage
    out = bytearray()
    encode._encode_ubyte(out, b"a")  # ord('a') = 97
    assert out == b"\x50\x61"


def test_encode_ushort() -> None:
    out = bytearray()
    encode._encode_ushort(out, 65535)
    assert out == b"\x60\xff\xff"

    with pytest.raises(ValueError, match="Unsigned short value"):
        encode._encode_ushort(out, 70000)


def test_encode_uint() -> None:
    out = bytearray()
    encode._encode_uint(out, 0)
    assert out == b"\x43"  # uint0

    out = bytearray()
    encode._encode_uint(out, 10, use_smallest=True)
    assert out == b"\x52\x0a"  # smalluint

    out = bytearray()
    encode._encode_uint(out, 10, use_smallest=False)
    assert out == b"\x70\x00\x00\x00\x0a"  # uint

    out = bytearray()
    encode._encode_uint(out, 300)
    assert out == b"\x70\x00\x00\x01\x2c"

    with pytest.raises(ValueError, match="Unsigned int value"):
        encode._encode_uint(bytearray(), 2**32)


def test_encode_ulong() -> None:
    out = bytearray()
    encode._encode_ulong(out, 0)
    assert out == b"\x44"  # ulong0

    out = bytearray()
    encode._encode_ulong(out, 10, use_smallest=True)
    assert out == b"\x53\x0a"

    out = bytearray()
    encode._encode_ulong(out, 10, use_smallest=False)
    assert out == b"\x80\x00\x00\x00\x00\x00\x00\x00\x0a"

    with pytest.raises(ValueError, match="Unsigned long value"):
        encode._encode_ulong(bytearray(), 2**64)


def test_encode_byte() -> None:
    out = bytearray()
    encode._encode_byte(out, -1)
    assert out == b"\x51\xff"

    with pytest.raises(ValueError, match="Byte value must be -128-127"):
        encode._encode_byte(bytearray(), 128)


def test_encode_short() -> None:
    out = bytearray()
    encode._encode_short(out, -1)
    assert out == b"\x61\xff\xff"

    with pytest.raises(ValueError, match="Short value must be -32768-32767"):
        encode._encode_short(bytearray(), 40000)


def test_encode_int() -> None:
    out = bytearray()
    encode._encode_int(out, 10, use_smallest=True)
    assert out == b"\x54\x0a"  # smallint

    out = bytearray()
    encode._encode_int(out, 10, use_smallest=False)
    assert out == b"\x71\x00\x00\x00\x0a"

    with pytest.raises(ValueError, match="int invalid"):
        encode._encode_int(bytearray(), 2**31)


def test_encode_long() -> None:
    out = bytearray()
    encode._encode_long(out, 10, use_smallest=True)
    assert out == b"\x55\x0a"

    out = bytearray()
    long_dt = dt.datetime.fromtimestamp(100, dt.UTC)
    # 100 * 1000 = 100000 ms
    encode._encode_long(out, long_dt, use_smallest=False)
    # Should convert dt to int ms
    assert len(out) > 0

    with pytest.raises(ValueError, match="long invalid"):
        encode._encode_long(bytearray(), 2**63)


def test_encode_float() -> None:
    out = bytearray()
    encode._encode_float(out, 1.0)
    assert out == b"\x72\x3f\x80\x00\x00"


def test_encode_double() -> None:
    out = bytearray()
    encode._encode_double(out, 1.0)
    assert out == b"\x82\x3f\xf0\x00\x00\x00\x00\x00\x00"


def test_encode_timestamp() -> None:
    out = bytearray()
    encode._encode_timestamp(out, 1000)
    assert out == b"\x83\x00\x00\x00\x00\x00\x00\x03\xe8"

    out = bytearray()
    timestamp_dt = dt.datetime.fromtimestamp(100, dt.UTC)
    encode._encode_timestamp(out, timestamp_dt)
    assert len(out) == 9


def test_encode_uuid() -> None:
    u = uuid.uuid4()
    out = bytearray()
    encode._encode_uuid(out, u)
    assert out[0] == 0x98
    assert len(out) == 17

    # str
    out = bytearray()
    encode._encode_uuid(out, str(u))
    assert out[0] == 0x98

    # bytes
    out = bytearray()
    encode._encode_uuid(out, u.bytes)
    assert out[0] == 0x98

    with pytest.raises(TypeError):
        encode._encode_uuid(bytearray(), 123)  # pyrefly: ignore[bad-argument-type]


def test_encode_binary() -> None:
    out = bytearray()
    encode._encode_binary(out, b"123", use_smallest=True)
    assert out == b"\xa0\x03123"

    out = bytearray()
    encode._encode_binary(out, b"123", use_smallest=False)
    assert out == b"\xb0\x00\x00\x00\x03123"

    with (
        patch.object(struct, "pack", side_effect=struct.error),
        pytest.raises(
            ValueError,
            match="Binary data to long to encode",
        ),
    ):
        # Over 255 bytes forces the 32-bit size encoding
        encode._encode_binary(bytearray(), b"x" * 300)


def test_encode_string() -> None:
    out = bytearray()
    encode._encode_string(out, "abc", use_smallest=True)
    assert out == b"\xa1\x03abc"

    out = bytearray()
    encode._encode_string(out, "abc", use_smallest=False)
    assert out == b"\xb1\x00\x00\x00\x03abc"

    with (
        patch.object(struct, "pack", side_effect=struct.error),
        pytest.raises(
            ValueError,
            match=r"String value too long to encode\.",
        ),
    ):
        encode._encode_string(bytearray(), "x" * 300)


def test_encode_symbol() -> None:
    out = bytearray()
    encode._encode_symbol(out, "abc", use_smallest=True)
    assert out == b"\xa3\x03abc"

    out = bytearray()
    encode._encode_symbol(out, "abc", use_smallest=False)
    assert out == b"\xb3\x00\x00\x00\x03abc"

    with (
        patch.object(struct, "pack", side_effect=struct.error),
        pytest.raises(
            ValueError,
            match=r"Symbol value too long to encode\.",
        ),
    ):
        encode._encode_symbol(bytearray(), "x" * 300)

    with pytest.raises(UnicodeEncodeError):
        encode._encode_symbol(bytearray(), "snowman-☃")


def test_encode_multiple_symbol_field_as_array() -> None:
    encoded = performative_to_bytes(
        OpenFrame(container_id="cid", offered_capabilities=["ANONYMOUS-RELAY"]),
        0,
    )
    assert b"\xe0" in encoded


def test_encode_annotation_keys_as_symbols() -> None:
    frames = list(
        message_to_transfer_frames(
            Message(data=[b"x"], message_annotations={"x-opt-key": "v"}),
            512,
            0,
            b"tag",
            1,
        ),
    )
    assert frames[0].payload is not None
    assert b"\xa3\tx-opt-key" in frames[0].payload


def test_application_properties_reject_nested_values() -> None:
    with pytest.raises(TypeError, match="simple AMQP types"):
        list(
            message_to_transfer_frames(
                Message(data=[b"x"], application_properties={"nested": {"x": 1}}),
                512,
                0,
                b"tag",
                1,
            ),
        )


def test_message_id_int_encodes_as_ulong() -> None:
    frames = list(
        message_to_transfer_frames(
            Message(properties=Properties(message_id=1), data=[b"x"]),
            512,
            0,
            b"tag",
            1,
        ),
    )
    assert frames[0].payload is not None
    assert b"\x53\x01" in frames[0].payload


def test_message_id_rejects_float() -> None:
    with pytest.raises(TypeError, match="message-id"):
        list(
            message_to_transfer_frames(
                Message(properties=Properties(message_id=1.2), data=[b"x"]),
                512,
                0,
                b"tag",
                1,
            ),
        )


def test_encode_list() -> None:
    out = bytearray()
    encode._encode_list(out, [], use_smallest=True)
    assert out == b"\x45"

    items = [1, 2]
    out = bytearray()
    encode._encode_list(out, items, use_smallest=True)
    assert out[0] == 0xC0

    out = bytearray()
    encode._encode_list(out, items, use_smallest=False)
    assert out[0] == 0xD0

    with (
        patch.object(
            encode.struct,
            "pack",
            side_effect=struct.error,
        ),
        pytest.raises(ValueError, match=r".+"),
    ):
        # Over 255 elements forces the 32-bit size encoding
        encode._encode_list(bytearray(), [1] * 300)


def test_encode_map() -> None:
    m = {"a": 1}
    out = bytearray()
    encode._encode_map(out, m, use_smallest=True)
    assert out[0] == 0xC1

    out = bytearray()
    encode._encode_map(out, m, use_smallest=False)
    assert out[0] == 0xD1

    # Iterable input
    out = bytearray()
    encode._encode_map(out, [("a", 1)], use_smallest=True)
    assert out[0] == 0xC1

    original_pack = struct.pack

    with patch.object(encode.struct, "pack") as mock_pack:

        def side_effect(fmt: str, *args: Any) -> bytes:
            if fmt == ">L" and len(args) == 1 and args[0] >= 4:  # Map header packing
                raise struct.error("Map too big")
            return original_pack(fmt, *args)

        mock_pack.side_effect = side_effect

        with pytest.raises(ValueError, match="Map is too large"):
            encode._encode_map(bytearray(), {"a": 1}, use_smallest=False)


def test_encode_array() -> None:
    items = [1, 2]
    out = bytearray()
    encode._encode_array(out, items, use_smallest=True)
    assert out[0] == 0xE0

    out = bytearray()
    encode._encode_array(out, [True, False], use_smallest=True)
    assert out == b"\xe0\x04\x02\x56\x01\x00"

    out = bytearray()
    encode._encode_array(out, [0, 1], use_smallest=True)
    assert out.startswith(b"\xe0")

    out = bytearray()
    encode._encode_array(out, items, use_smallest=False)
    assert out[0] == 0xF0

    with pytest.raises(TypeError, match="All elements in an array must be the same type"):
        encode._encode_array(bytearray(), [1, "a"])

    # Type check logic: item1=1 (int), item2 (dict).
    # item2["TYPE"] mismatch int -> raise TypeErr.
    # Caught. isinstance(item2, int) -> False.
    item1 = 1
    item2 = {"TYPE": "FLOAT", "value": 2.0}
    with pytest.raises(TypeError, match="All elements in an array must be the same type"):
        encode._encode_array(bytearray(), [item1, item2])

    with (
        patch.object(
            encode.struct,
            "pack",
            side_effect=struct.error,
        ),
        pytest.raises(ValueError, match=r".+"),
    ):
        encode._encode_array(bytearray(), [1], use_smallest=False)

    out = bytearray()
    encode._encode_array(out, [None])
    assert out[0] == 0xE0


def test_encode_unknown() -> None:
    out = bytearray()
    encode._encode_unknown(out, None)
    assert out == b"\x40"

    with pytest.raises(TypeError, match="Unable to encode unknown value"):
        encode._encode_unknown(bytearray(), object())

    out = bytearray()
    encode._encode_unknown(out, 123)  # int
    assert out[0] == 0x54  # smallint

    out = bytearray()
    encode._encode_unknown(out, 2**40)  # large int -> long
    assert out[0] == 0x81  # long


def test_encode_performative_body() -> None:
    perf = performatives.TransferFrame(handle=1)
    out = encode._encode_performative_body(perf)
    assert len(out) > 0


def test_encode_array_with_type_hint() -> None:

    # Item with TYPE
    item1 = {TYPE: AMQPTypes.int.value, VALUE: 1}
    item2 = {TYPE: AMQPTypes.int.value, VALUE: 2}

    arr = [item1, item2]
    out = bytearray()
    encode._encode_array(out, arr)
    assert len(out) > 0
    assert out[0] in (0xE0, 0xF0)


def test_encode_performative_body_large() -> None:
    # Trigger list_large in performative body

    @dataclass
    class LargePerformative:
        CODE: ClassVar[int] = 0
        FRAME_TYPE: ClassVar[bytes] = b"\x00"
        FRAME_OFFSET: ClassVar[bytes] = b"\x00"

        f1: Annotated[bytes, AMQPTAnnotation(AMQPTypes.binary)] = b""

    # 300 bytes > 255 -> list_large
    p = LargePerformative(f1=b"x" * 300)
    out = encode._encode_performative_body(p)
    assert len(out) > 300
    assert out[2] == 0xD0


def test_encode_unknown_coverage() -> None:
    # bytes
    out = bytearray()
    encode._encode_unknown(out, b"123")
    assert out[0] in (0xA0, 0xB0)

    # tuple
    out = bytearray()
    encode._encode_unknown(out, (0x00, "val"))
    assert out[0] == 0x00

    # float
    out = bytearray()
    encode._encode_unknown(out, 1.23)
    assert out[0] == 0x82


class DummyEnum(Enum):
    Unknown = "unknown"


def test_encode_performative_body_complex() -> None:
    @dataclass
    class FakePerformative:
        CODE: ClassVar[int] = 0
        FRAME_TYPE: ClassVar[bytes] = b"\x00"
        FRAME_OFFSET: ClassVar[bytes] = b"\x00"

        # Use FieldDefinition
        f1: Annotated[int, AMQPTAnnotation(FieldDefinition.handle)] = 1
        # Use ObjDefinition
        f2: Annotated[Source | None, AMQPTAnnotation(ObjDefinition.source)] = None

    p = FakePerformative(f1=1, f2=Source(address="addr"))
    out = encode._encode_performative_body(p)
    assert len(out) > 0

    # Now test failure with unknown type
    @dataclass
    class BadPerformative:
        CODE: ClassVar[int] = 0
        FRAME_TYPE: ClassVar[bytes] = b"\x00"
        FRAME_OFFSET: ClassVar[bytes] = b"\x00"

        f1: Annotated[int, AMQPTAnnotation(DummyEnum.Unknown)] = 1

    p_bad = BadPerformative()
    with pytest.raises(ValueError, match="No encoder for type"):
        encode._encode_performative_body(p_bad)


def test_message_to_transfer_frames_full() -> None:
    msg = Message()
    msg.header = Header(durable=True)
    msg.delivery_annotations = {"da": 1}
    msg.message_annotations = {"ma": 1}
    msg.properties = Properties(message_id="1")
    msg.application_properties = {"ap": 1}
    msg.footer = {"footer": 1}
    msg.data = [b"data"]

    frames = list(encode.message_to_transfer_frames(msg, max_frame_size=4096, handle=1))
    assert len(frames) >= 1


def test_message_to_transfer_frames_split() -> None:
    msg = Message(data=[b"x" * 1000])
    frames = list(encode.message_to_transfer_frames(msg, max_frame_size=200, handle=1))
    assert len(frames) > 1
    assert frames[0].more is True
    assert frames[-1].more is False


def test_message_to_transfer_frames() -> None:
    msg = Message()
    msg.data = [b"data"]

    frames = list(encode.message_to_transfer_frames(msg, max_frame_size=1024, handle=1))
    assert len(frames) >= 1

    msg = Message(sequence=[[1, 2]])
    frames = list(encode.message_to_transfer_frames(msg, max_frame_size=1024, handle=1))

    msg = Message(value="val")
    frames = list(encode.message_to_transfer_frames(msg, max_frame_size=1024, handle=1))

    with pytest.raises(ValueError, match="Frame size too small"):
        list(encode.message_to_transfer_frames(msg, max_frame_size=10, handle=1))


def test_performative_to_bytes() -> None:
    perf = performatives.OpenFrame(container_id="test")
    data = encode.performative_to_bytes(perf)
    assert len(data) > 8


def test_encode_string_accepts_bytes() -> None:
    output = bytearray()
    encode._encode_string(output, b"abc")
    assert bytes(output) == b"\xa1\x03abc"


def test_encode_empty_list_without_constructor_writes_nothing() -> None:
    output = bytearray()
    encode._encode_list(output, [], with_constructor=False)
    assert output == bytearray()


@dataclass
class _FieldsSample:
    plain: int
    documented: Annotated[int, "not an AMQP annotation"]
    typed: Annotated[int, "first", AMQPTAnnotation(AMQPTypes.uint)]


def test_performative_fields_without_amqp_annotation_have_no_type() -> None:
    assert encode._get_performative_fields(_FieldsSample) == [
        ("plain", None),
        ("documented", None),
        ("typed", AMQPTypes.uint),
    ]


def test_empty_message_round_trips_without_body_sections() -> None:
    frames = list(encode.message_to_transfer_frames(Message(), max_frame_size=1024, handle=1))

    assert len(frames) == 1
    assert frames[0].payload == b""


def test_decode_collects_sequences_and_skips_unknown_sections() -> None:
    payload = bytearray()
    for frame in encode.message_to_transfer_frames(
        Message(sequence=[[1], [2]]),
        max_frame_size=1024,
        handle=1,
    ):
        payload.extend(frame.payload or b"")
    # A section with an unrecognized descriptor is ignored.
    payload.extend(b"\x00")
    encode._encode_ulong(payload, 0x00000079)
    encode._encode_unknown(payload, "ignored")

    message = _construct_message(bytes(payload))

    assert message.sequence == [[1], [2]]
    assert message.footer is None


@pytest.mark.parametrize("tag_size", [0, 1, 32, 300])
def test_transfer_overhead_bound_covers_the_widest_fields(tag_size: int) -> None:
    widest = performatives.TransferFrame(
        handle=2**32 - 1,
        delivery_id=2**32 - 1,
        delivery_tag=b"t" * tag_size,
        message_format=2**32 - 1,
        settled=True,
        more=True,
        rcv_settle_mode=255,
        resume=True,
        aborted=True,
        batchable=True,
    )

    overhead = len(performative_to_bytes(widest))

    assert overhead <= encode._TRANSFER_OVERHEAD_BOUND + tag_size


@pytest.mark.parametrize("rcv_settle_mode", [None, 1])
def test_message_that_fits_one_frame_fills_it_exactly(rcv_settle_mode: int | None) -> None:
    payload_size = 400
    frames = list(
        message_to_transfer_frames(
            Message(data=[b"x" * payload_size]),
            max_frame_size=512,
            handle=0,
            delivery_tag=b"1",
            delivery_id=1,
            more=True,
            rcv_settle_mode=rcv_settle_mode,
        ),
    )

    assert len(frames) == 1
    assert frames[0].more is True
    assert frames[0].rcv_settle_mode == rcv_settle_mode
    assert len(performative_to_bytes(frames[0])) <= 512
    assert transfer_frames_to_message(frames).data == [b"x" * payload_size]


def test_message_rejects_an_rcv_settle_mode_beyond_a_ubyte() -> None:
    with pytest.raises(ValueError, match="Unsigned byte"):
        list(
            message_to_transfer_frames(
                Message(data=[b"x"]),
                max_frame_size=512,
                handle=0,
                delivery_tag=b"1",
                delivery_id=1,
                rcv_settle_mode=256,
            ),
        )


def test_message_split_across_frames_reassembles() -> None:
    body = bytes(range(256)) * 8
    frames = list(
        message_to_transfer_frames(
            Message(data=[body]),
            max_frame_size=512,
            handle=0,
            delivery_tag=b"1",
            delivery_id=1,
        ),
    )

    assert len(frames) > 1
    assert [frame.more for frame in frames] == [True] * (len(frames) - 1) + [False]
    assert all(len(performative_to_bytes(frame)) <= 512 for frame in frames)
    assert transfer_frames_to_message(frames).data == [body]


def test_single_frame_without_payload_decodes_an_empty_message() -> None:
    message = transfer_frames_to_message([performatives.TransferFrame(handle=0)])

    assert message.data is None


def test_list_decoding_matches_the_general_decoders_for_every_item_kind() -> None:
    items = [
        b"\x40",  # null
        b"\x41",  # true
        b"\x42",  # false
        b"\x43",  # uint0
        b"\x44",  # ulong0
        b"\x50\x07",  # ubyte
        b"\x52\x08",  # smalluint
        b"\x53\x09",  # smallulong
        b"\x56\x01",  # boolean true
        b"\x56\x00",  # boolean false
        b"\x70\x00\x00\x01\x02",  # uint
        b"\xa0\x02ab",  # vbin8
        b"\xa1\x03h\xc3\xa9",  # str8-utf8
        b"\xa3\x03sym",  # sym8
        b"\x71\xff\xff\xff\xff",  # int, through the general decoders
        b"\xc0\x03\x01\x52\x05",  # nested list
    ]
    body = b"".join(items)
    tail = b"\xde\xad"
    small = bytes([0xC0, len(body) + 1, len(items)]) + body + tail
    large = b"\xd0" + struct.pack(">II", len(body) + 4, len(items)) + body + tail

    expected = []
    for item in items:
        rest, value = decode._DECODE_MAP[item[0]](memoryview(item)[1:])
        assert len(rest) == 0
        expected.append(value)

    for encoded in (small, large):
        rest, values = decode._DECODE_MAP[encoded[0]](memoryview(encoded)[1:])
        assert values == expected
        assert rest.tobytes() == tail
    assert expected[:4] == [None, True, False, 0]
    assert expected[10:14] == [258, b"ab", "hé", "sym"]


@pytest.mark.parametrize(
    "descriptor",
    [
        pytest.param(b"\x53\x75", id="smallulong"),
        pytest.param(b"\x80" + struct.pack(">Q", 0x75), id="ulong"),
        pytest.param(b"\xa3\x10amqp:data:binary", id="symbol"),
    ],
)
def test_message_section_descriptor_forms_decode_alike(descriptor: bytes) -> None:
    message = _construct_message(b"\x00" + descriptor + b"\xa0\x02ok")

    assert message.data == [b"ok"]


@pytest.mark.parametrize(
    ("encoder", "value", "expected"),
    [
        pytest.param(encode._encode_uint, 5, b"\x05", id="uint"),
        pytest.param(encode._encode_uint, True, b"\x01", id="uint_from_bool"),
        pytest.param(encode._encode_ulong, 5, b"\x05", id="ulong"),
        pytest.param(encode._encode_binary, b"ab", b"\x02ab", id="binary"),
        pytest.param(encode._encode_string, "ab", b"\x02ab", id="string"),
        pytest.param(encode._encode_symbol, "ab", b"\x02ab", id="symbol"),
        pytest.param(encode._encode_map, {}, b"\x01\x00", id="map"),
    ],
)
def test_small_values_encode_without_constructor(
    encoder: Callable[..., None],
    value: object,
    expected: bytes,
) -> None:
    # Array elements share one constructor, so each element omits its own.
    output = bytearray()

    encoder(output, value, with_constructor=False)

    assert bytes(output) == expected


def test_small_ulong_from_bool_takes_the_checked_path() -> None:
    output = bytearray()

    encode._encode_ulong(output, True)

    assert bytes(output) == b"\x53\x01"


def test_field_that_may_hold_an_array_also_takes_one_value() -> None:
    single = performatives.OpenFrame(container_id="c", offered_capabilities=["cap"])
    one = performatives.OpenFrame(container_id="c")
    one.offered_capabilities = "cap"  # pyrefly: ignore[bad-assignment]

    body = performative_to_bytes(one)

    assert body != performative_to_bytes(single)
    assert b"\xa3\x03cap" in body
