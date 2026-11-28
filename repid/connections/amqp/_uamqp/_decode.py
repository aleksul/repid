from __future__ import annotations

import struct
import uuid
from collections.abc import Callable
from dataclasses import MISSING, Field, fields
from functools import cache
from types import UnionType
from typing import TYPE_CHECKING, Any, Literal, TypeVar, Union, get_args, get_origin, get_type_hints

from . import endpoints, outcomes, performatives
from .message import Header, Message, Properties

if TYPE_CHECKING:
    from _typeshed import DataclassInstance

FRAME_HEADER_SIZE = 8
MIN_DOFF = 2

# Maps fixed-width constructor bytes to the number of data bytes to skip.
# Used to advance past the descriptor in a described type without allocating a Python object.
_DESCRIPTOR_SKIP_SIZES: dict[int, int] = {
    0x40: 0,
    0x41: 0,
    0x42: 0,
    0x43: 0,
    0x44: 0,
    0x45: 0,
    0x50: 1,
    0x51: 1,
    0x52: 1,
    0x53: 1,
    0x54: 1,
    0x55: 1,
    0x56: 1,
    0x60: 2,
    0x61: 2,
    0x70: 4,
    0x71: 4,
    0x72: 4,
    0x80: 8,
    0x81: 8,
    0x82: 8,
    0x83: 8,
    0x98: 16,
}

c_unsigned_char = struct.Struct(">B")
c_signed_char = struct.Struct(">b")
c_unsigned_short = struct.Struct(">H")
c_signed_short = struct.Struct(">h")
c_unsigned_int = struct.Struct(">I")
c_signed_int = struct.Struct(">i")
c_unsigned_long = struct.Struct(">L")
c_unsigned_long_long = struct.Struct(">Q")
c_signed_long_long = struct.Struct(">q")
c_float = struct.Struct(">f")
c_double = struct.Struct(">d")


def _decode_null(buffer: memoryview) -> tuple[memoryview, None]:
    return buffer, None


def _decode_true(buffer: memoryview) -> tuple[memoryview, Literal[True]]:
    return buffer, True


def _decode_false(buffer: memoryview) -> tuple[memoryview, Literal[False]]:
    return buffer, False


def _decode_zero(buffer: memoryview) -> tuple[memoryview, Literal[0]]:
    return buffer, 0


def _decode_empty(buffer: memoryview) -> tuple[memoryview, list[Any]]:
    return buffer, []


def _decode_boolean(buffer: memoryview) -> tuple[memoryview, bool]:
    return buffer[1:], buffer[:1] == b"\x01"


def _decode_ubyte(buffer: memoryview) -> tuple[memoryview, int]:
    return buffer[1:], buffer[0]


def _decode_ushort(buffer: memoryview) -> tuple[memoryview, int]:
    return buffer[2:], c_unsigned_short.unpack(buffer[:2])[0]


def _decode_uint_small(buffer: memoryview) -> tuple[memoryview, int]:
    return buffer[1:], buffer[0]


def _decode_uint_large(buffer: memoryview) -> tuple[memoryview, int]:
    return buffer[4:], c_unsigned_int.unpack(buffer[:4])[0]


def _decode_ulong_small(buffer: memoryview) -> tuple[memoryview, int]:
    return buffer[1:], buffer[0]


def _decode_ulong_large(buffer: memoryview) -> tuple[memoryview, int]:
    return buffer[8:], c_unsigned_long_long.unpack(buffer[:8])[0]


def _decode_byte(buffer: memoryview) -> tuple[memoryview, int]:
    return buffer[1:], c_signed_char.unpack(buffer[:1])[0]


def _decode_short(buffer: memoryview) -> tuple[memoryview, int]:
    return buffer[2:], c_signed_short.unpack(buffer[:2])[0]


def _decode_int_small(buffer: memoryview) -> tuple[memoryview, int]:
    return buffer[1:], c_signed_char.unpack(buffer[:1])[0]


def _decode_int_large(buffer: memoryview) -> tuple[memoryview, int]:
    return buffer[4:], c_signed_int.unpack(buffer[:4])[0]


def _decode_long_small(buffer: memoryview) -> tuple[memoryview, int]:
    return buffer[1:], c_signed_char.unpack(buffer[:1])[0]


def _decode_long_large(buffer: memoryview) -> tuple[memoryview, int]:
    return buffer[8:], c_signed_long_long.unpack(buffer[:8])[0]


def _decode_float(buffer: memoryview) -> tuple[memoryview, float]:
    return buffer[4:], c_float.unpack(buffer[:4])[0]


def _decode_double(buffer: memoryview) -> tuple[memoryview, float]:
    return buffer[8:], c_double.unpack(buffer[:8])[0]


def _decode_timestamp(buffer: memoryview) -> tuple[memoryview, int]:
    return buffer[8:], c_signed_long_long.unpack(buffer[:8])[0]


def _decode_char(buffer: memoryview) -> tuple[memoryview, str]:
    return buffer[4:], chr(c_unsigned_int.unpack(buffer[:4])[0])


def _decode_decimal32(buffer: memoryview) -> tuple[memoryview, bytes]:
    return buffer[4:], buffer[:4].tobytes()


def _decode_decimal64(buffer: memoryview) -> tuple[memoryview, bytes]:
    return buffer[8:], buffer[:8].tobytes()


def _decode_decimal128(buffer: memoryview) -> tuple[memoryview, bytes]:
    return buffer[16:], buffer[:16].tobytes()


def _decode_uuid(buffer: memoryview) -> tuple[memoryview, uuid.UUID]:
    return buffer[16:], uuid.UUID(bytes=buffer[:16].tobytes())


def _decode_binary_small(buffer: memoryview) -> tuple[memoryview, bytes]:
    length_index = buffer[0] + 1
    return buffer[length_index:], buffer[1:length_index].tobytes()


def _decode_binary_large(buffer: memoryview) -> tuple[memoryview, bytes]:
    length_index = c_unsigned_long.unpack(buffer[:4])[0] + 4
    return buffer[length_index:], buffer[4:length_index].tobytes()


def _decode_list_small(buffer: memoryview) -> tuple[memoryview, list[Any]]:
    count = buffer[1]
    buffer = buffer[2:]
    values = [None] * count
    for i in range(count):
        buffer, values[i] = _DECODE_MAP[buffer[0]](buffer[1:])
    return buffer, values


def _decode_list_large(buffer: memoryview) -> tuple[memoryview, list[Any]]:
    count = c_unsigned_long.unpack(buffer[4:8])[0]
    buffer = buffer[8:]
    values = [None] * count
    for i in range(count):
        buffer, values[i] = _DECODE_MAP[buffer[0]](buffer[1:])
    return buffer, values


def _decode_map_small(buffer: memoryview) -> tuple[memoryview, dict[Any, Any]]:
    count = int(buffer[1] / 2)
    buffer = buffer[2:]
    values = {}
    for _ in range(count):
        buffer, key = _DECODE_MAP[buffer[0]](buffer[1:])
        buffer, value = _DECODE_MAP[buffer[0]](buffer[1:])
        values[key] = value
    return buffer, values


def _decode_map_large(buffer: memoryview) -> tuple[memoryview, dict[Any, Any]]:
    count = int(c_unsigned_long.unpack(buffer[4:8])[0] / 2)
    buffer = buffer[8:]
    values = {}
    for _ in range(count):
        buffer, key = _DECODE_MAP[buffer[0]](buffer[1:])
        buffer, value = _DECODE_MAP[buffer[0]](buffer[1:])
        values[key] = value
    return buffer, values


def _decode_array_small(buffer: memoryview) -> tuple[memoryview, list[Any]]:
    count = buffer[1]
    if count:
        return _decode_array_values(buffer[2], buffer[3:], count)
    # An empty array still carries its element constructor (Part 1 §1.6.22); the size covers it.
    return buffer[1 + buffer[0] :], []


def _decode_array_large(buffer: memoryview) -> tuple[memoryview, list[Any]]:
    count = c_unsigned_long.unpack(buffer[4:8])[0]
    if count:
        return _decode_array_values(buffer[8], buffer[9:], count)
    return buffer[4 + c_unsigned_long.unpack(buffer[:4])[0] :], []


def _decode_array_values(
    subconstructor: int,
    buffer: memoryview,
    count: int,
) -> tuple[memoryview, list[Any]]:
    descriptor: Any | None = None
    if subconstructor == 0x00:
        descriptor_constructor = buffer[0]
        buffer, descriptor = _DECODE_MAP[descriptor_constructor](buffer[1:])
        subconstructor = buffer[0]
        buffer = buffer[1:]

    values = [None] * count
    decoder = _DECODE_MAP[subconstructor]
    for i in range(count):
        buffer, value = decoder(buffer)
        if descriptor is not None:
            value = _construct_described_value(descriptor, value)
        values[i] = value
    return buffer, values


def _decode_described(buffer: memoryview) -> tuple[memoryview, object]:
    constructor = buffer[0]
    buffer, descriptor = _DECODE_MAP[constructor](buffer[1:])
    buffer, value = _DECODE_MAP[buffer[0]](buffer[1:])
    return buffer, _construct_described_value(descriptor, value)


def _construct_described_value(descriptor: Any, value: Any) -> object:
    cls = DESCRIBED_TYPES_MAP.get(_descriptor_code(descriptor))
    if cls is None:
        return (descriptor, value)
    if isinstance(value, list):
        return _list_to_dataclass(cls, value)
    return value


def _decode_string_small(buffer: memoryview) -> tuple[memoryview, str]:
    length = buffer[0]
    value = buffer[1 : 1 + length].tobytes().decode("utf-8")
    return buffer[1 + length :], value


def _decode_string_large(buffer: memoryview) -> tuple[memoryview, str]:
    length = c_unsigned_int.unpack(buffer[:4])[0]
    value = buffer[4 : 4 + length].tobytes().decode("utf-8")
    return buffer[4 + length :], value


def _decode_symbol_small(buffer: memoryview) -> tuple[memoryview, str]:
    length = buffer[0]
    value = buffer[1 : 1 + length].tobytes().decode("ascii")
    return buffer[1 + length :], value


def _decode_symbol_large(buffer: memoryview) -> tuple[memoryview, str]:
    length = c_unsigned_int.unpack(buffer[:4])[0]
    value = buffer[4 : 4 + length].tobytes().decode("ascii")
    return buffer[4 + length :], value


_DECODE_MAP: dict[int, Callable[..., Any]] = {
    0x00000000: _decode_described,
    0x00000040: _decode_null,
    0x00000041: _decode_true,
    0x00000042: _decode_false,
    0x00000043: _decode_zero,
    0x00000044: _decode_zero,
    0x00000045: _decode_empty,
    0x00000050: _decode_ubyte,
    0x00000051: _decode_byte,
    0x00000052: _decode_uint_small,
    0x00000053: _decode_ulong_small,
    0x00000054: _decode_int_small,
    0x00000055: _decode_long_small,
    0x00000056: _decode_boolean,
    0x00000060: _decode_ushort,
    0x00000061: _decode_short,
    0x00000070: _decode_uint_large,
    0x00000071: _decode_int_large,
    0x00000072: _decode_float,
    0x00000073: _decode_char,
    0x00000074: _decode_decimal32,
    0x00000080: _decode_ulong_large,
    0x00000081: _decode_long_large,
    0x00000082: _decode_double,
    0x00000083: _decode_timestamp,
    0x00000084: _decode_decimal64,
    0x00000094: _decode_decimal128,
    0x00000098: _decode_uuid,
    0x000000A0: _decode_binary_small,
    0x000000A1: _decode_string_small,
    0x000000A3: _decode_symbol_small,
    0x000000B0: _decode_binary_large,
    0x000000B1: _decode_string_large,
    0x000000B3: _decode_symbol_large,
    0x000000C0: _decode_list_small,
    0x000000C1: _decode_map_small,
    0x000000D0: _decode_list_large,
    0x000000D1: _decode_map_large,
    0x000000E0: _decode_array_small,
    0x000000F0: _decode_array_large,
}

ListToDataclassT = TypeVar("ListToDataclassT", bound="DataclassInstance")


DESCRIBED_TYPES_MAP: dict[int, type[DataclassInstance]] = {
    performatives.Error.CODE: performatives.Error,
    endpoints.Source.CODE: endpoints.Source,
    endpoints.Target.CODE: endpoints.Target,
    outcomes.Received.CODE: outcomes.Received,
    outcomes.Accepted.CODE: outcomes.Accepted,
    outcomes.Rejected.CODE: outcomes.Rejected,
    outcomes.Released.CODE: outcomes.Released,
    outcomes.Modified.CODE: outcomes.Modified,
}


# Part 1 §1.5: a descriptor is either a symbolic name or a numeric code; both name the same type.
_SYMBOLIC_DESCRIPTORS: dict[str, int] = {
    "amqp:open:list": 0x10,
    "amqp:begin:list": 0x11,
    "amqp:attach:list": 0x12,
    "amqp:flow:list": 0x13,
    "amqp:transfer:list": 0x14,
    "amqp:disposition:list": 0x15,
    "amqp:detach:list": 0x16,
    "amqp:end:list": 0x17,
    "amqp:close:list": 0x18,
    "amqp:error:list": 0x1D,
    "amqp:received:list": 0x23,
    "amqp:accepted:list": 0x24,
    "amqp:rejected:list": 0x25,
    "amqp:released:list": 0x26,
    "amqp:modified:list": 0x27,
    "amqp:source:list": 0x28,
    "amqp:target:list": 0x29,
    "amqp:sasl-mechanisms:list": 0x40,
    "amqp:sasl-init:list": 0x41,
    "amqp:sasl-challenge:list": 0x42,
    "amqp:sasl-response:list": 0x43,
    "amqp:sasl-outcome:list": 0x44,
    "amqp:header:list": 0x70,
    "amqp:delivery-annotations:map": 0x71,
    "amqp:message-annotations:map": 0x72,
    "amqp:properties:list": 0x73,
    "amqp:application-properties:map": 0x74,
    "amqp:data:binary": 0x75,
    "amqp:amqp-sequence:list": 0x76,
    "amqp:amqp-value:*": 0x77,
    "amqp:footer:map": 0x78,
}


def _descriptor_code(descriptor: Any) -> Any:
    if isinstance(descriptor, str):
        return _SYMBOLIC_DESCRIPTORS.get(descriptor, descriptor)
    return descriptor


def _is_list_annotation(annotation: object) -> bool:
    if get_origin(annotation) in (Union, UnionType):
        return any(_is_list_annotation(arg) for arg in get_args(annotation))
    return annotation is list or get_origin(annotation) is list


@cache
def _composite_fields(cls: type[DataclassInstance]) -> tuple[tuple[Field[Any], bool], ...]:
    """Return the wire fields of a composite, each with whether it is marked multiple."""
    hints = get_type_hints(cls)
    return tuple(
        (f, _is_list_annotation(hints[f.name])) for f in fields(cls) if f.name != "payload"
    )


def _has_default(f: Field[Any]) -> bool:
    return f.default is not MISSING or f.default_factory is not MISSING


@cache
def _composite_layout(cls: type[DataclassInstance]) -> tuple[tuple[str, bool, bool], ...]:
    """Return the name of each wire field, whether it is multiple and whether it has a default."""
    return tuple((f.name, multiple, _has_default(f)) for f, multiple in _composite_fields(cls))


def _list_to_dataclass(cls: type[ListToDataclassT], fields_list: list[Any]) -> ListToDataclassT:
    kwargs: dict[str, Any] = {}
    for (name, multiple, has_default), value in zip(
        _composite_layout(cls),
        fields_list,
        strict=False,
    ):
        if value is None:
            # Part 1 §1.4: a null field is absent, so the field's default applies.
            if not has_default:
                kwargs[name] = None
            continue
        if multiple and not isinstance(value, list):
            # Part 1 §1.4: a field marked multiple may carry a single value instead of an array.
            value = [value]  # noqa: PLW2901
        kwargs[name] = value
    return cls(**kwargs)


def bytes_to_performative(data: bytes) -> performatives.Performative:
    buffer = memoryview(data)
    # Header
    size = struct.unpack(">I", buffer[:4])[0]
    doff = buffer[4]
    # type_ = buffer[5]
    # channel = struct.unpack(">H", buffer[6:8])[0]

    # Body
    if size < FRAME_HEADER_SIZE:
        raise ValueError(f"Invalid frame size: {size}")
    if doff < MIN_DOFF:
        raise ValueError(f"Invalid frame data offset: {doff}")
    body_start = doff * 4
    if size < body_start:
        raise ValueError(f"Frame size {size} smaller than data offset {body_start}")
    return frame_body_to_performative(buffer[body_start:size])


def frame_body_to_performative(body: bytes | memoryview) -> performatives.Performative:
    """Decode the body of a frame, the bytes after its header and extended header."""
    body_buffer = memoryview(body)

    if len(body_buffer) == 0:
        return performatives.EmptyFrame()

    # Decode Described Type
    # Expect 0x00
    if body_buffer[0] != 0x00:
        raise ValueError("Invalid frame body")

    # Descriptor: almost always a smallulong performative code, read in place.
    if body_buffer[1] == 0x53:  # noqa: PLR2004
        descriptor = body_buffer[2]
        body_buffer = body_buffer[3:]
    else:
        constructor = body_buffer[1]
        decoder = _DECODE_MAP[constructor]
        if decoder is None:
            raise ValueError(f"Unknown constructor: {constructor}")
        body_buffer, descriptor = decoder(body_buffer[2:])
        descriptor = _descriptor_code(descriptor)

    # Find class
    cls = performatives.PERFORMATIVES_MAP.get(descriptor)
    if not cls:
        raise ValueError(f"Unknown performative: {descriptor}")

    # List
    # The value of the described type is a list.
    # We decode it as a python list using existing decoders.
    constructor = body_buffer[0]
    decoder = _DECODE_MAP[constructor]
    if decoder is None:
        raise ValueError(f"Unknown constructor: {constructor}")
    body_buffer, fields_list = decoder(body_buffer[1:])

    performative = _list_to_dataclass(cls, fields_list)

    # Payload
    # If TransferFrame, remaining body_buffer is payload.
    if isinstance(performative, performatives.TransferFrame) and len(body_buffer) > 0:
        performative.payload = body_buffer.tobytes()

    return performative


def _construct_message(payload: bytes) -> Message:  # noqa: C901, PLR0912
    buffer = memoryview(payload)
    message = Message()

    while len(buffer) > 0:
        # Decode Described Type
        # Expect 0x00
        if buffer[0] != 0x00:
            raise ValueError("Invalid message section")

        # Descriptor: almost always a smallulong section code, read in place.
        if buffer[1] == 0x53:  # noqa: PLR2004
            descriptor = buffer[2]
            buffer = buffer[3:]
        else:
            constructor = buffer[1]
            decoder = _DECODE_MAP[constructor]
            if decoder is None:
                raise ValueError(f"Unknown constructor: {constructor}")
            buffer, descriptor = decoder(buffer[2:])
            descriptor = _descriptor_code(descriptor)

        # Value
        constructor = buffer[0]
        decoder = _DECODE_MAP[constructor]
        if decoder is None:
            raise ValueError(f"Unknown constructor: {constructor}")
        buffer, value = decoder(buffer[1:])

        # Map descriptor to section
        if descriptor == 0x00000070:  # Header  # noqa: PLR2004
            message.header = _list_to_dataclass(Header, value)
        elif descriptor == 0x00000071:  # Delivery Annotations  # noqa: PLR2004
            message.delivery_annotations = value
        elif descriptor == 0x00000072:  # Message Annotations  # noqa: PLR2004
            message.message_annotations = value
        elif descriptor == 0x00000073:  # Properties  # noqa: PLR2004
            message.properties = _list_to_dataclass(Properties, value)
        elif descriptor == 0x00000074:  # Application Properties  # noqa: PLR2004
            message.application_properties = value
        elif descriptor == 0x00000075:  # Data  # noqa: PLR2004
            if message.data is None:
                message.data = []
            message.data.append(value)
        elif descriptor == 0x00000076:  # Sequence  # noqa: PLR2004
            if message.sequence is None:
                message.sequence = []
            message.sequence.append(value)
        elif descriptor == 0x00000077:  # Value  # noqa: PLR2004
            message.value = value
        elif descriptor == 0x00000078:  # Footer  # noqa: PLR2004
            message.footer = value

    return message


def transfer_frames_to_message(frames: list[performatives.TransferFrame]) -> Message:
    if len(frames) == 1:
        # Most messages fit one frame: decode its payload without copying it.
        return _construct_message(frames[0].payload or b"")
    return _construct_message(b"".join(frame.payload for frame in frames if frame.payload))


def decode_frame(data: bytes) -> tuple[int, performatives.Performative]:
    buffer = memoryview(data)
    channel = struct.unpack(">H", buffer[6:8])[0]
    performative = bytes_to_performative(data)
    return channel, performative
