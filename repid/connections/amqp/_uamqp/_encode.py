from __future__ import annotations

import calendar
import decimal
import struct
import uuid
from collections.abc import Callable, Generator, Iterable, Sequence, Sized
from dataclasses import fields
from datetime import datetime
from functools import cache
from operator import attrgetter
from typing import Any, ClassVar, Protocol, cast, get_type_hints

from . import performatives
from .amqptypes import (
    TYPE,
    VALUE,
    AMQPTypes,
    ConstructorBytes,
    FieldDefinition,
    ObjDefinition,
)
from .constants import INT32_MAX, INT32_MIN, MIN_MAX_LIST_SIZE
from .message import Message, MessageBodyType

UINT8_MAX = 2**8 - 1
UINT16_MAX = 2**16 - 1
UINT32_MAX = 2**32 - 1
UINT64_MAX = 2**64 - 1
DECIMAL32_WIDTH = 4
DECIMAL64_WIDTH = 8
DECIMAL128_WIDTH = 16
MAX_UNICODE_CODE_POINT = 0x10FFFF
MAX_ASCII_BYTE = 0x7F


class EncodableT(Protocol):
    CODE: ClassVar[int]
    FRAME_TYPE: ClassVar[bytes]
    FRAME_OFFSET: ClassVar[bytes]


AQMPSimpleType = bool | float | str | bytes | uuid.UUID | None


def _construct(byte: bytes, construct: bool) -> bytes:
    return byte if construct else b""


def _encode_null(
    output: bytearray,
    *args: Any,  # noqa: ARG001
    **kwargs: Any,  # noqa: ARG001
) -> None:
    """
    encoding code="0x40" category="fixed" width="0" label="the null value"

    :param bytearray output: The output buffer to write to.
    :param any args: Ignored.
    """
    output.extend(ConstructorBytes.null)


_BOOL_TRUE = ConstructorBytes.bool + b"\x01"
_BOOL_FALSE = ConstructorBytes.bool + b"\x00"


def _encode_boolean(
    output: bytearray,
    value: bool,
    with_constructor: bool = True,
    **kwargs: Any,  # noqa: ARG001
) -> None:
    """
    <encoding name="true" code="0x41" category="fixed" width="0" label="the boolean value true"/>
    <encoding name="false" code="0x42" category="fixed" width="0" label="the boolean value false"/>
    <encoding code="0x56" category="fixed" width="1"
        label="boolean with the octet 0x00 being false and octet 0x01 being true"/>

    :param bytearray output: The output buffer to write to.
    :param bool value: The boolean to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    """
    if with_constructor:
        output += _BOOL_TRUE if value else _BOOL_FALSE
    else:
        output += b"\x01" if value else b"\x00"


def _require_unsigned(value: int, max_value: int, name: str) -> int:
    value = int(value)
    if value < 0 or value > max_value:
        raise ValueError(f"{name} value must be 0-{max_value}")
    return value


def _encode_ubyte(
    output: bytearray,
    value: int | bytes,
    with_constructor: bool = True,
    **kwargs: Any,  # noqa: ARG001
) -> None:
    """
    <encoding code="0x50" category="fixed" width="1" label="8-bit unsigned integer"/>

    :param bytearray output: The output buffer to write to.
    :param int or bytes value: The ubyte to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    """
    try:
        value = int(value)
    except ValueError:  # pragma: no cover
        value = cast(bytes, value)
        value = ord(value)
    value = _require_unsigned(value, UINT8_MAX, "Unsigned byte")
    try:
        output.extend(_construct(ConstructorBytes.ubyte, with_constructor))
        output.extend(struct.pack(">B", value))
    except struct.error as exc:  # pragma: no cover
        raise ValueError("Unsigned byte value must be 0-255") from exc


def _encode_ushort(
    output: bytearray,
    value: int,
    with_constructor: bool = True,
    **kwargs: Any,  # noqa: ARG001
) -> None:
    """
    <encoding code="0x60" category="fixed" width="2" label="16-bit unsigned integer in network byte order"/>

    :param bytearray output: The output buffer to write to.
    :param int value: The ushort to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    """
    value = _require_unsigned(value, UINT16_MAX, "Unsigned short")
    try:
        output.extend(_construct(ConstructorBytes.ushort, with_constructor))
        output.extend(struct.pack(">H", value))
    except struct.error as exc:  # pragma: no cover
        raise ValueError("Unsigned byte value must be 0-65535") from exc


# The smallest encodings of the unsigned values 0 to 255: uint0/ulong0, then smalluint/smallulong.
_SMALL_UINTS = (
    ConstructorBytes.uint_0,
    *(ConstructorBytes.uint_small + bytes((n,)) for n in range(1, 256)),
)
_SMALL_ULONGS = (
    ConstructorBytes.ulong_0,
    *(ConstructorBytes.ulong_small + bytes((n,)) for n in range(1, 256)),
)


def _encode_uint(
    output: bytearray,
    value: int,
    with_constructor: bool = True,
    use_smallest: bool = True,
) -> None:
    """
    <encoding name="uint0" code="0x43" category="fixed" width="0" label="the uint value 0"/>
    <encoding name="smalluint" code="0x52" category="fixed" width="1"
        label="unsigned integer value in the range 0 to 255 inclusive"/>
    <encoding code="0x70" category="fixed" width="4" label="32-bit unsigned integer in network byte order"/>

    :param bytearray output: The output buffer to write to.
    :param int value: The uint to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    :param bool use_smallest: Whether to use the smallest possible encoding.
    """
    if with_constructor and use_smallest and type(value) is int and 0 <= value <= UINT8_MAX:
        # Handles, delivery ids and counts are mostly small: encode from a table.
        output += _SMALL_UINTS[value]
        return
    value = _require_unsigned(value, UINT32_MAX, "Unsigned int")
    try:
        if use_smallest and value <= 255:  # noqa: PLR2004
            output.extend(_construct(ConstructorBytes.uint_small, with_constructor))
            output.extend(struct.pack(">B", value))
            return
        output.extend(_construct(ConstructorBytes.uint_large, with_constructor))
        output.extend(struct.pack(">I", value))
    except struct.error as exc:  # pragma: no cover
        raise ValueError(f"Value supplied for unsigned int invalid: {value}") from exc


def _encode_ulong(
    output: bytearray,
    value: int,
    with_constructor: bool = True,
    use_smallest: bool = True,
) -> None:
    """
    <encoding name="ulong0" code="0x44" category="fixed" width="0" label="the ulong value 0"/>
    <encoding name="smallulong" code="0x53" category="fixed" width="1"
        label="unsigned long value in the range 0 to 255 inclusive"/>
    <encoding code="0x80" category="fixed" width="8" label="64-bit unsigned integer in network byte order"/>

    :param bytearray output: The output buffer to write to.
    :param int value: The ulong to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    :param bool use_smallest: Whether to use the smallest possible encoding.
    """
    if with_constructor and use_smallest and type(value) is int and 0 <= value <= UINT8_MAX:
        output += _SMALL_ULONGS[value]
        return
    value = _require_unsigned(value, UINT64_MAX, "Unsigned long")
    try:
        if use_smallest and value <= 255:  # noqa: PLR2004
            output.extend(_construct(ConstructorBytes.ulong_small, with_constructor))
            output.extend(struct.pack(">B", value))
            return
        output.extend(_construct(ConstructorBytes.ulong_large, with_constructor))
        output.extend(struct.pack(">Q", value))
    except struct.error as exc:  # pragma: no cover
        raise ValueError(f"Value supplied for unsigned long invalid: {value}") from exc


def _encode_byte(
    output: bytearray,
    value: int,
    with_constructor: bool = True,
    **kwargs: Any,  # noqa: ARG001
) -> None:
    """
    <encoding code="0x51" category="fixed" width="1" label="8-bit two's-complement integer"/>

    :param bytearray output: The output buffer to write to.
    :param byte value: The byte to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    """
    value = int(value)
    try:
        output.extend(_construct(ConstructorBytes.byte, with_constructor))
        output.extend(struct.pack(">b", value))
    except struct.error as exc:  # pragma: no cover
        raise ValueError("Byte value must be -128-127") from exc


def _encode_short(
    output: bytearray,
    value: int,
    with_constructor: bool = True,
    **kwargs: Any,  # noqa: ARG001
) -> None:
    """
    <encoding code="0x61" category="fixed" width="2" label="16-bit two's-complement integer in network byte order"/>

    :param bytearray output: The output buffer to write to.
    :param int value: The short to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    """
    value = int(value)
    try:
        output.extend(_construct(ConstructorBytes.short, with_constructor))
        output.extend(struct.pack(">h", value))
    except struct.error as exc:  # pragma: no cover
        raise ValueError("Short value must be -32768-32767") from exc


def _encode_int(
    output: bytearray,
    value: int,
    with_constructor: bool = True,
    use_smallest: bool = True,
) -> None:
    """
    <encoding name="smallint" code="0x54" category="fixed" width="1" label="8-bit two's-complement integer"/>
    <encoding code="0x71" category="fixed" width="4" label="32-bit two's-complement integer in network byte order"/>

    :param bytearray output: The output buffer to write to.
    :param int value: The int to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    :param bool use_smallest: Whether to use the smallest possible encoding.
    """
    value = int(value)
    try:
        if use_smallest and (-128 <= value <= 127):  # noqa: PLR2004
            output.extend(_construct(ConstructorBytes.int_small, with_constructor))
            output.extend(struct.pack(">b", value))
            return
        output.extend(_construct(ConstructorBytes.int_large, with_constructor))
        output.extend(struct.pack(">i", value))
    except struct.error as exc:  # pragma: no cover
        raise ValueError(f"Value supplied for int invalid: {value}") from exc


def _encode_long(
    output: bytearray,
    value: int | datetime,
    with_constructor: bool = True,
    use_smallest: bool = True,
) -> None:
    """
    <encoding name="smalllong" code="0x55" category="fixed" width="1" label="8-bit two's-complement integer"/>
    <encoding code="0x81" category="fixed" width="8" label="64-bit two's-complement integer in network byte order"/>

    :param bytearray output: The output buffer to write to.
    :param int or datetime value: The UUID to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    :param bool use_smallest: Whether to use the smallest possible encoding.
    """
    if isinstance(value, datetime):
        value = int((calendar.timegm(value.utctimetuple()) * 1000) + (value.microsecond / 1000))
    try:
        if use_smallest and (-128 <= value <= 127):  # noqa: PLR2004
            output.extend(_construct(ConstructorBytes.long_small, with_constructor))
            output.extend(struct.pack(">b", value))
            return
        output.extend(_construct(ConstructorBytes.long_large, with_constructor))
        output.extend(struct.pack(">q", value))
    except struct.error as exc:  # pragma: no cover
        raise ValueError(f"Value supplied for long invalid: {value}") from exc


def _encode_float(
    output: bytearray,
    value: float,
    with_constructor: bool = True,
    **kwargs: Any,  # noqa: ARG001
) -> None:
    """
    <encoding name="ieee-754" code="0x72" category="fixed" width="4" label="IEEE 754-2008 binary32"/>

    :param bytearray output: The output buffer to write to.
    :param float value: The value to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    """
    value = float(value)
    output.extend(_construct(ConstructorBytes.float, with_constructor))
    output.extend(struct.pack(">f", value))


def _encode_double(
    output: bytearray,
    value: float,
    with_constructor: bool = True,
    **kwargs: Any,  # noqa: ARG001
) -> None:
    """
    <encoding name="ieee-754" code="0x82" category="fixed" width="8" label="IEEE 754-2008 binary64"/>

    :param bytearray output: The output buffer to write to.
    :param float value: The double to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    """
    value = float(value)
    output.extend(_construct(ConstructorBytes.double, with_constructor))
    output.extend(struct.pack(">d", value))


def _encode_timestamp(
    output: bytearray,
    value: int | datetime,
    with_constructor: bool = True,
    **kwargs: Any,  # noqa: ARG001
) -> None:
    """
    <encoding name="ms64" code="0x83" category="fixed" width="8"
        label="64-bit two's-complement integer representing milliseconds since the unix epoch"/>

    :param bytearray output: The output buffer to write to.
    :param int or datetime value: The timestamp to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    """
    if isinstance(value, datetime):
        value = int((calendar.timegm(value.utctimetuple()) * 1000) + (value.microsecond / 1000))

    value = int(value)
    output.extend(_construct(ConstructorBytes.timestamp, with_constructor))
    output.extend(struct.pack(">q", value))


def _encode_decimal32(
    output: bytearray,
    value: bytes | bytearray | decimal.Decimal,
    with_constructor: bool = True,
    **kwargs: Any,  # noqa: ARG001
) -> None:
    if isinstance(value, decimal.Decimal):
        raise TypeError("decimal.Decimal AMQP decimal encoding is not implemented")
    if len(value) != DECIMAL32_WIDTH:
        raise ValueError("Decimal32 value must be 4 bytes")
    output.extend(_construct(b"\x74", with_constructor))
    output.extend(value)


def _encode_char(
    output: bytearray,
    value: str | int,
    with_constructor: bool = True,
    **kwargs: Any,  # noqa: ARG001
) -> None:
    if isinstance(value, str):
        if len(value) != 1:
            raise ValueError("Char value must be a single Unicode character")
        value = ord(value)
    value = int(value)
    if value < 0 or value > MAX_UNICODE_CODE_POINT:
        raise ValueError("Char code point out of range")
    output.extend(_construct(b"\x73", with_constructor))
    output.extend(struct.pack(">I", value))


def _encode_decimal64(
    output: bytearray,
    value: bytes | bytearray | decimal.Decimal,
    with_constructor: bool = True,
    **kwargs: Any,  # noqa: ARG001
) -> None:
    if isinstance(value, decimal.Decimal):
        raise TypeError("decimal.Decimal AMQP decimal encoding is not implemented")
    if len(value) != DECIMAL64_WIDTH:
        raise ValueError("Decimal64 value must be 8 bytes")
    output.extend(_construct(b"\x84", with_constructor))
    output.extend(value)


def _encode_decimal128(
    output: bytearray,
    value: bytes | bytearray | decimal.Decimal,
    with_constructor: bool = True,
    **kwargs: Any,  # noqa: ARG001
) -> None:
    if isinstance(value, decimal.Decimal):
        raise TypeError("decimal.Decimal AMQP decimal encoding is not implemented")
    if len(value) != DECIMAL128_WIDTH:
        raise ValueError("Decimal128 value must be 16 bytes")
    output.extend(_construct(b"\x94", with_constructor))
    output.extend(value)


def _encode_uuid(
    output: bytearray,
    value: uuid.UUID | str | bytes,
    with_constructor: bool = True,
    **kwargs: Any,  # noqa: ARG001
) -> None:
    """
    <encoding code="0x98" category="fixed" width="16" label="UUID as defined in section 4.1.2 of RFC-4122"/>

    :param bytearray output: The output buffer to write to.
    :param uuid.UUID or str or bytes value: The UUID to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    """
    if isinstance(value, str):
        value = uuid.UUID(value).bytes
    elif isinstance(value, uuid.UUID):
        value = value.bytes
    elif isinstance(value, bytes):
        value = uuid.UUID(bytes=value).bytes
    else:
        raise TypeError(f"Invalid UUID type: {type(value)}")
    output.extend(_construct(ConstructorBytes.uuid, with_constructor))
    output.extend(value)


def _encode_binary(
    output: bytearray,
    value: bytes | bytearray,
    with_constructor: bool = True,
    use_smallest: bool = True,
) -> None:
    """
    <encoding name="vbin8" code="0xa0" category="variable" width="1" label="up to 2^8 - 1 octets of binary data"/>
    <encoding name="vbin32" code="0xb0" category="variable" width="4" label="up to 2^32 - 1 octets of binary data"/>

    :param bytearray output: The output buffer to write to.
    :param bytes or bytearray value: The value to encode.
    :param bool with_constructor: Whether to include the constructor in the output.
    :param bool use_smallest: Whether to use the smallest possible encoding.
    """
    length = len(value)
    if use_smallest and length <= UINT8_MAX:
        if with_constructor:
            output += ConstructorBytes.binary_small
        output.append(length)
        output += value
        return
    try:
        output.extend(_construct(ConstructorBytes.binary_large, with_constructor))
        output.extend(struct.pack(">L", length))
        output.extend(value)
    except struct.error as exc:  # pragma: no cover
        raise ValueError("Binary data to long to encode") from exc


def _encode_string(
    output: bytearray,
    value: bytes | str,
    with_constructor: bool = True,
    use_smallest: bool = True,
) -> None:
    """
    <encoding name="str8-utf8" code="0xa1" category="variable" width="1"
        label="up to 2^8 - 1 octets worth of UTF-8 Unicode (with no byte order mark)"/>
    <encoding name="str32-utf8" code="0xb1" category="variable" width="4"
        label="up to 2^32 - 1 octets worth of UTF-8 Unicode (with no byte order mark)"/>

    :param bytearray output: The output buffer to write to.
    :param str value: The string to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    :param bool use_smallest: Whether to use the smallest possible encoding.
    """
    if isinstance(value, str):
        value = value.encode("utf-8")
    length = len(value)
    if use_smallest and length <= UINT8_MAX:
        if with_constructor:
            output += ConstructorBytes.string_small
        output.append(length)
        output += value
        return
    try:
        output.extend(_construct(ConstructorBytes.string_large, with_constructor))
        output.extend(struct.pack(">L", length))
        output.extend(value)
    except struct.error as exc:  # pragma: no cover
        raise ValueError("String value too long to encode.") from exc


def _encode_symbol(
    output: bytearray,
    value: bytes | str,
    with_constructor: bool = True,
    use_smallest: bool = True,
) -> None:
    """
    <encoding name="sym8" code="0xa3" category="variable" width="1"
        label="up to 2^8 - 1 seven bit ASCII characters representing a symbolic value"/>
    <encoding name="sym32" code="0xb3" category="variable" width="4"
        label="up to 2^32 - 1 seven bit ASCII characters representing a symbolic value"/>

    :param bytearray output: The output buffer to write to.
    :param bytes or str value: The value to encode.
    :param bool with_constructor: Whether to include the constructor byte.
    :param bool use_smallest: Whether to use the smallest possible encoding.
    """
    if isinstance(value, str):
        value = value.encode("ascii")
    elif any(byte > MAX_ASCII_BYTE for byte in value):
        raise UnicodeEncodeError(
            "ascii",
            bytes(value).decode("latin1"),
            0,
            1,
            "ordinal not in range(128)",
        )
    length = len(value)
    if use_smallest and length <= UINT8_MAX:
        if with_constructor:
            output += ConstructorBytes.symbol_small
        output.append(length)
        output += value
        return
    try:
        output.extend(_construct(ConstructorBytes.symbol_large, with_constructor))
        output.extend(struct.pack(">L", length))
        output.extend(value)
    except struct.error as exc:  # pragma: no cover
        raise ValueError("Symbol value too long to encode.") from exc


def _encode_list(
    output: bytearray,
    value: Sequence[Any],
    with_constructor: bool = True,
    use_smallest: bool = True,
) -> None:
    """
    <encoding name="list0" code="0x45" category="fixed" width="0"
        label="the empty list (i.e. the list with no elements)"/>
    <encoding name="list8" code="0xc0" category="compound" width="1"
        label="up to 2^8 - 1 list elements with total size less than 2^8 octets"/>
    <encoding name="list32" code="0xd0" category="compound" width="4"
        label="up to 2^32 - 1 list elements with total size less than 2^32 octets"/>

    :param bytearray output: The output buffer to write to.
    :param sequence value: The list to encode.
    :param bool with_constructor: Whether to include the constructor in the output.
    :param bool use_smallest: Whether to use the smallest possible encoding.
    """
    count = len(cast(Sized, value))
    if count == 0:
        if with_constructor:
            output.extend(ConstructorBytes.list_0)
        return
    encoded_size = 0
    encoded_values = bytearray()
    for item in value:
        _encode_value(encoded_values, item, with_constructor=True)
    encoded_size += len(encoded_values)
    if use_smallest and count <= 255 and encoded_size < 255:  # noqa: PLR2004
        output.extend(_construct(ConstructorBytes.list_small, with_constructor))
        output.extend(struct.pack(">B", encoded_size + 1))
        output.extend(struct.pack(">B", count))
    else:
        try:
            output.extend(_construct(ConstructorBytes.list_large, with_constructor))
            output.extend(struct.pack(">L", encoded_size + 4))
            output.extend(struct.pack(">L", count))
        except struct.error as exc:  # pragma: no cover
            raise ValueError("List is too large or too long to be encoded.") from exc
    output.extend(encoded_values)


def _encode_map(
    output: bytearray,
    value: dict[Any, Any] | Iterable[tuple[Any, Any]],
    with_constructor: bool = True,
    use_smallest: bool = True,
) -> None:
    """
    <encoding name="map8" code="0xc1" category="compound" width="1"
        label="up to 2^8 - 1 octets of encoded map data"/>
    <encoding name="map32" code="0xd1" category="compound" width="4"
        label="up to 2^32 - 1 octets of encoded map data"/>

    :param bytearray output: The output buffer to write to.
    :param dict value: The value to encode.
    :param bool with_constructor: Whether to include the constructor in the output.
    :param bool use_smallest: Whether to use the smallest possible encoding.
    """
    count = len(cast(Sized, value)) * 2
    encoded_size = 0
    encoded_values = bytearray()
    if isinstance(value, dict):
        items: Iterable[Any] = value.items()
    else:
        items = value

    for key, data in items:
        _encode_value(encoded_values, key, with_constructor=True)
        _encode_value(encoded_values, data, with_constructor=True)
    encoded_size = len(encoded_values)
    if use_smallest and count <= UINT8_MAX and encoded_size < UINT8_MAX:
        if with_constructor:
            output += ConstructorBytes.map_small
        output.append(encoded_size + 1)
        output.append(count)
    else:
        try:
            output.extend(_construct(ConstructorBytes.map_large, with_constructor))
            output.extend(struct.pack(">L", encoded_size + 4))
            output.extend(struct.pack(">L", count))
        except struct.error as exc:  # pragma: no cover
            raise ValueError("Map is too large or too long to be encoded.") from exc
    output.extend(encoded_values)


def _check_element_type(item: dict[str, Any], element_type: Any) -> Any:
    if not element_type:
        try:
            return item["TYPE"]
        except (KeyError, TypeError):
            return type(item)
    try:
        if item["TYPE"] != element_type:
            raise TypeError("All elements in an array must be the same type.")
    except (KeyError, TypeError) as exc:
        if not isinstance(item, element_type):
            raise TypeError("All elements in an array must be the same type.") from exc
    return element_type


def _encode_array(
    output: bytearray,
    value: Sequence[Any],
    with_constructor: bool = True,
    use_smallest: bool = True,
) -> None:
    """
    <encoding name="array8" code="0xe0" category="array" width="1"
        label="up to 2^8 - 1 array elements with total size less than 2^8 octets"/>
    <encoding name="array32" code="0xf0" category="array" width="4"
        label="up to 2^32 - 1 array elements with total size less than 2^32 octets"/>

    :param bytearray output: The output buffer to write to.
    :param sequence value: The array to encode.
    :param bool with_constructor: Whether to include the constructor in the output.
    :param bool use_smallest: Whether to use the smallest possible encoding.
    """
    count = len(cast(Sized, value))
    encoded_size = 0
    encoded_values = bytearray()
    if count == 0:
        # An array always carries one element constructor (Part 1 §1.6.22), even when empty.
        encoded_values.extend(ConstructorBytes.null)
    first_item = True
    element_type = None
    for item in value:
        element_type = _check_element_type(item, element_type)
        _encode_value(encoded_values, item, with_constructor=first_item, use_smallest=False)
        first_item = False
        if item is None:
            encoded_size -= 1
            break
    encoded_size += len(encoded_values)
    if use_smallest and count <= 255 and encoded_size < 255:  # noqa: PLR2004
        output.extend(_construct(ConstructorBytes.array_small, with_constructor))
        output.extend(struct.pack(">B", encoded_size + 1))
        output.extend(struct.pack(">B", count))
    else:
        try:
            output.extend(_construct(ConstructorBytes.array_large, with_constructor))
            output.extend(struct.pack(">L", encoded_size + 4))
            output.extend(struct.pack(">L", count))
        except struct.error as exc:  # pragma: no cover
            raise ValueError("Array is too large or too long to be encoded.") from exc
    output.extend(encoded_values)


def _encode_typed_array(
    output: bytearray,
    value: Sequence[Any],
    amqp_type: AMQPTypes,
    with_constructor: bool = True,
) -> None:
    encoder = _ENCODE_MAP[amqp_type.value]
    encoded_values = bytearray()
    for index, item in enumerate(value):
        encoder(encoded_values, item, with_constructor=index == 0, use_smallest=False)
    count = len(value)
    if count == 0:
        # An array always carries one element constructor (Part 1 §1.6.22), even when empty.
        constructor = _EMPTY_ARRAY_CONSTRUCTORS.get(amqp_type)
        if constructor is None:
            raise ValueError(f"Cannot encode an empty array of {amqp_type.name} values.")
        encoded_values.extend(constructor)
    if count <= MIN_MAX_LIST_SIZE and len(encoded_values) < MIN_MAX_LIST_SIZE:
        output.extend(_construct(ConstructorBytes.array_small, with_constructor))
        output.extend(struct.pack(">B", len(encoded_values) + 1))
        output.extend(struct.pack(">B", count))
    else:
        output.extend(_construct(ConstructorBytes.array_large, with_constructor))
        output.extend(struct.pack(">L", len(encoded_values) + 4))
        output.extend(struct.pack(">L", count))
    output.extend(encoded_values)


# The constructor an element of each type gets in an array (the wide form, as for non-empty ones).
_EMPTY_ARRAY_CONSTRUCTORS: dict[AMQPTypes, bytes] = {
    AMQPTypes.null: ConstructorBytes.null,
    AMQPTypes.boolean: ConstructorBytes.bool,
    AMQPTypes.ubyte: ConstructorBytes.ubyte,
    AMQPTypes.byte: ConstructorBytes.byte,
    AMQPTypes.ushort: ConstructorBytes.ushort,
    AMQPTypes.short: ConstructorBytes.short,
    AMQPTypes.uint: ConstructorBytes.uint_large,
    AMQPTypes.int: ConstructorBytes.int_large,
    AMQPTypes.ulong: ConstructorBytes.ulong_large,
    AMQPTypes.long: ConstructorBytes.long_large,
    AMQPTypes.float: ConstructorBytes.float,
    AMQPTypes.double: ConstructorBytes.double,
    AMQPTypes.decimal32: b"\x74",
    AMQPTypes.decimal64: b"\x84",
    AMQPTypes.decimal128: b"\x94",
    AMQPTypes.char: b"\x73",
    AMQPTypes.timestamp: ConstructorBytes.timestamp,
    AMQPTypes.uuid: ConstructorBytes.uuid,
    AMQPTypes.binary: ConstructorBytes.binary_large,
    AMQPTypes.string: ConstructorBytes.string_large,
    AMQPTypes.symbol: ConstructorBytes.symbol_large,
    AMQPTypes.list: ConstructorBytes.list_large,
    AMQPTypes.map: ConstructorBytes.map_large,
    AMQPTypes.array: ConstructorBytes.array_large,
}


def _encode_described(
    output: bytearray,
    value: tuple[Any, Any],
    _: bool | None = None,
    **kwargs: Any,
) -> None:
    output.extend(ConstructorBytes.descriptor)
    _encode_value(output, value[0], **kwargs)
    _encode_value(output, value[1], **kwargs)


def _encode_unknown(  # noqa: C901, PLR0912
    output: bytearray,
    value: object | None,
    **kwargs: Any,
) -> None:
    """
    Dynamic encoding according to the type of `value`.
    :param bytearray output: The output buffer.
    :param any value: The value to encode.
    """
    if value is None:
        _encode_null(output, **kwargs)
    elif isinstance(value, bool):
        _encode_boolean(output, value, **kwargs)
    elif isinstance(value, str):
        _encode_string(output, value, **kwargs)
    elif isinstance(value, uuid.UUID):
        _encode_uuid(output, value, **kwargs)
    elif isinstance(value, (bytearray, bytes)):
        _encode_binary(output, value, **kwargs)
    elif isinstance(value, float):
        _encode_double(output, value, **kwargs)
    elif isinstance(value, int):
        # if the value fits within AMQP 1.0 32-bit signed integer bounds, encode as an int
        if INT32_MIN <= value <= INT32_MAX:
            _encode_int(output, value, **kwargs)
        else:  # otherwise, we'll assume it fits in a 64-bit long
            _encode_long(output, value, **kwargs)
    elif isinstance(value, datetime):
        _encode_timestamp(output, value, **kwargs)
    elif isinstance(value, list):
        _encode_list(output, value, **kwargs)
    elif isinstance(value, tuple):
        _encode_described(output, cast(tuple[Any, Any], value), **kwargs)
    elif isinstance(value, dict):
        _encode_map(output, value, **kwargs)
    else:
        raise TypeError(f"Unable to encode unknown value: {value}")


_ENCODE_MAP: dict[str | None, Callable[..., Any]] = {
    None: _encode_unknown,
    AMQPTypes.null.value: _encode_null,
    AMQPTypes.boolean.value: _encode_boolean,
    AMQPTypes.ubyte.value: _encode_ubyte,
    AMQPTypes.byte.value: _encode_byte,
    AMQPTypes.ushort.value: _encode_ushort,
    AMQPTypes.short.value: _encode_short,
    AMQPTypes.uint.value: _encode_uint,
    AMQPTypes.int.value: _encode_int,
    AMQPTypes.ulong.value: _encode_ulong,
    AMQPTypes.long.value: _encode_long,
    AMQPTypes.float.value: _encode_float,
    AMQPTypes.double.value: _encode_double,
    AMQPTypes.decimal32.value: _encode_decimal32,
    AMQPTypes.decimal64.value: _encode_decimal64,
    AMQPTypes.decimal128.value: _encode_decimal128,
    AMQPTypes.char.value: _encode_char,
    AMQPTypes.timestamp.value: _encode_timestamp,
    AMQPTypes.uuid.value: _encode_uuid,
    AMQPTypes.binary.value: _encode_binary,
    AMQPTypes.string.value: _encode_string,
    AMQPTypes.symbol.value: _encode_symbol,
    AMQPTypes.list.value: _encode_list,
    AMQPTypes.map.value: _encode_map,
    AMQPTypes.array.value: _encode_array,
    AMQPTypes.described.value: _encode_described,
}


_FIELD_DEFINITION_TO_AMQP_TYPE = {
    FieldDefinition.role: AMQPTypes.boolean,
    FieldDefinition.sender_settle_mode: AMQPTypes.ubyte,
    FieldDefinition.receiver_settle_mode: AMQPTypes.ubyte,
    FieldDefinition.handle: AMQPTypes.uint,
    FieldDefinition.seconds: AMQPTypes.uint,
    FieldDefinition.milliseconds: AMQPTypes.uint,
    FieldDefinition.delivery_tag: AMQPTypes.binary,
    FieldDefinition.delivery_number: AMQPTypes.uint,
    FieldDefinition.transfer_number: AMQPTypes.uint,
    FieldDefinition.sequence_no: AMQPTypes.uint,
    FieldDefinition.message_format: AMQPTypes.uint,
    FieldDefinition.ietf_language_tag: AMQPTypes.symbol,
    FieldDefinition.sasl_code: AMQPTypes.ubyte,
    FieldDefinition.terminus_durability: AMQPTypes.uint,
    FieldDefinition.expiry_policy: AMQPTypes.symbol,
    FieldDefinition.distribution_mode: AMQPTypes.symbol,
    FieldDefinition.fields: AMQPTypes.map,
    FieldDefinition.annotations: AMQPTypes.map,
    FieldDefinition.app_properties: AMQPTypes.map,
    FieldDefinition.node_properties: AMQPTypes.map,
    FieldDefinition.filter_set: AMQPTypes.map,
}


def _encode_message_id(output: bytearray, value: Any) -> None:
    if isinstance(value, uuid.UUID):
        _encode_uuid(output, value)
    elif isinstance(value, str):
        _encode_string(output, value)
    elif isinstance(value, (bytes, bytearray)):
        _encode_binary(output, value)
    elif isinstance(value, int) and not isinstance(value, bool):
        _encode_ulong(output, value)
    else:
        raise TypeError("message-id must be ulong, uuid, binary, or string")


def _encode_annotations(
    output: bytearray,
    value: dict[Any, Any] | Iterable[tuple[Any, Any]],
) -> None:
    items = value.items() if isinstance(value, dict) else value
    typed_items: list[tuple[dict[str, Any], Any]] = []
    for key, data in items:
        if isinstance(key, str):
            typed_items.append(({TYPE: AMQPTypes.symbol.value, VALUE: key}, data))
        elif isinstance(key, int) and not isinstance(key, bool):
            typed_items.append(({TYPE: AMQPTypes.ulong.value, VALUE: key}, data))
        else:
            raise TypeError("annotation keys must be symbol or ulong")
    _encode_map(output, typed_items)


def _symbol_key(key: Any) -> Any:
    if isinstance(key, str):
        return {TYPE: AMQPTypes.symbol.value, VALUE: key}
    if isinstance(key, (bytes, bytearray)):
        return {TYPE: AMQPTypes.symbol.value, VALUE: bytes(key)}
    return key


def _encode_fields(
    output: bytearray,
    value: dict[Any, Any] | Iterable[tuple[Any, Any]],
) -> None:
    """Encode a `fields` map, whose keys are symbols (Part 2 §2.8.16)."""
    items = value.items() if isinstance(value, dict) else value
    _encode_map(output, [(_symbol_key(key), data) for key, data in items])


def _encode_filter_set(
    output: bytearray,
    value: dict[Any, Any] | Iterable[tuple[Any, Any]],
) -> None:
    """Encode a filter-set: symbol keys, described filters with symbol or ulong descriptors."""
    items = value.items() if isinstance(value, dict) else value
    normalized: list[tuple[Any, Any]] = []
    for key, data in items:
        if isinstance(data, tuple):
            descriptor, filter_value = cast(tuple[Any, Any], data)
            if isinstance(descriptor, int) and not isinstance(descriptor, bool):
                descriptor = {TYPE: AMQPTypes.ulong.value, VALUE: descriptor}
            else:
                descriptor = _symbol_key(descriptor)
            data = {TYPE: AMQPTypes.described.value, VALUE: (descriptor, filter_value)}  # noqa: PLW2901
        normalized.append((_symbol_key(key), data))
    _encode_map(output, normalized)


def _encode_application_properties(
    output: bytearray,
    value: dict[Any, Any] | Iterable[tuple[Any, Any]],
) -> None:
    items = value.items() if isinstance(value, dict) else value
    normalized = []
    for key, data in items:
        if not isinstance(key, str):
            raise TypeError("application-properties keys must be strings")
        if isinstance(data, (dict, list, tuple)):
            raise TypeError("application-properties values must be simple AMQP types")
        normalized.append((key, data))
    _encode_map(output, normalized)


def _encode_value(output: bytearray, value: Any, **kwargs: Any) -> None:
    # Only a {TYPE: ..., VALUE: ...} dict carries an explicit type; skip raising for the rest.
    if not isinstance(value, dict):
        _encode_unknown(output, value, **kwargs)
        return
    try:
        _ENCODE_MAP[value[TYPE]](output, value[VALUE], **kwargs)
    except (KeyError, TypeError):
        _encode_unknown(output, value, **kwargs)


@cache
def _get_performative_fields(
    performative_type: type[EncodableT],
) -> list[tuple[str, AMQPTypes | FieldDefinition | ObjDefinition | None]]:
    cached_fields = []
    type_hints = get_type_hints(performative_type, include_extras=True)
    current_fields = fields(performative_type)  # pyrefly: ignore[bad-argument-type]
    for f in current_fields:
        if f.name == "payload":
            continue

        # Get annotation
        hint = type_hints[f.name]
        # Extract AMQPTAnnotation
        amqp_type = None
        if hasattr(hint, "__metadata__"):
            for meta in hint.__metadata__:
                if isinstance(meta, performatives.AMQPTAnnotation):
                    amqp_type = meta.type_
                    break
        cached_fields.append((f.name, amqp_type))
    return cached_fields


def _encode_performative_field(output: bytearray, value: Any) -> None:
    _encode_performative_into(output, value)


_FieldEncoder = Callable[[bytearray, Any], None]


# Field definitions whose values need more than the encoder of their AMQP type.
_FIELD_DEFINITION_ENCODERS: dict[FieldDefinition, _FieldEncoder] = {
    FieldDefinition.message_id: _encode_message_id,
    FieldDefinition.annotations: _encode_annotations,
    FieldDefinition.app_properties: _encode_application_properties,
    FieldDefinition.fields: _encode_fields,
    FieldDefinition.node_properties: _encode_fields,
    FieldDefinition.filter_set: _encode_filter_set,
}


@cache
def _field_encoder(
    type_: AMQPTypes | FieldDefinition | ObjDefinition | None,
) -> _FieldEncoder:
    """Resolve the encoder of a performative field once per field type."""
    if isinstance(type_, FieldDefinition) and type_ in _FIELD_DEFINITION_ENCODERS:
        return _FIELD_DEFINITION_ENCODERS[type_]

    encoder = _ENCODE_MAP.get(type_.value if type_ is not None else None)
    if encoder is None and isinstance(type_, FieldDefinition):
        field_definition_type = _FIELD_DEFINITION_TO_AMQP_TYPE.get(type_)
        encoder = _ENCODE_MAP.get(
            field_definition_type.value if field_definition_type is not None else None,
        )
    elif encoder is None and isinstance(type_, ObjDefinition):
        encoder = _encode_performative_field

    if encoder is None:

        def missing_encoder(_output: bytearray, value: Any) -> None:
            raise ValueError(f"No encoder for type {type_} value {value}")

        return missing_encoder

    if isinstance(type_, AMQPTypes):
        amqp_type = type_
        encode_single = encoder

        def encode_amqp_type(output: bytearray, value: Any) -> None:
            # A field of an AMQP type may carry an array of that type.
            if isinstance(value, list):
                _encode_typed_array(output, cast(list[Any], value), amqp_type)
            else:
                encode_single(output, value)

        return encode_amqp_type
    return encoder


def _encode_performative_value(
    output: bytearray,
    value: Any,
    type_: AMQPTypes | FieldDefinition | ObjDefinition | None,
) -> None:
    _field_encoder(type_)(output, value)


@cache
def _performative_layout(
    performative_type: type[EncodableT],
) -> tuple[bytes, Callable[[EncodableT], tuple[Any, ...]], tuple[_FieldEncoder, ...]]:
    """Return the encoded descriptor, a field reader and the field encoders of a composite."""
    descriptor = bytearray(b"\x00")
    _encode_ulong(descriptor, cast(int, performative_type.CODE))
    cached_fields = _get_performative_fields(performative_type)
    names = [name for name, _ in cached_fields]
    match len(names):
        case 0:

            def read_fields(_performative: EncodableT) -> tuple[Any, ...]:
                return ()

        case 1:
            read_one = attrgetter(names[0])

            def read_fields(performative: EncodableT) -> tuple[Any, ...]:
                return (read_one(performative),)

        case _:
            # Dynamic attribute access, confirmed as an exception to the getattr rule:
            # one C call reads every field, about 0.25 µs faster per composite than a loop.
            read_fields = cast(Callable[[EncodableT], tuple[Any, ...]], attrgetter(*names))
    encoders = tuple(_field_encoder(amqp_type) for _, amqp_type in cached_fields)
    return bytes(descriptor), read_fields, encoders


_EMPTY_LIST = ConstructorBytes.list_small + b"\x01\x00"


def _encode_performative_into(output: bytearray, performative: EncodableT) -> None:
    descriptor, read_fields, encoders = _performative_layout(performative.__class__)
    output += descriptor
    if not encoders:
        # A composite without fields, such as the accepted outcome, is an empty list.
        output += _EMPTY_LIST
        return

    values = read_fields(performative)
    # Trim trailing Nones
    count = len(values)
    while count and values[count - 1] is None:
        count -= 1

    list_body = bytearray()
    for index in range(count):
        value = values[index]
        if value is None:
            list_body += ConstructorBytes.null
        else:
            encoders[index](list_body, value)

    size = len(list_body)
    if size + 1 < MIN_MAX_LIST_SIZE and count < MIN_MAX_LIST_SIZE:
        output += ConstructorBytes.list_small
        output.append(size + 1)
        output.append(count)
    else:
        output += ConstructorBytes.list_large
        output += (size + 4).to_bytes(4, "big")
        output += count.to_bytes(4, "big")
    output += list_body


def _encode_performative_body(performative: EncodableT) -> bytes:
    output = bytearray()
    _encode_performative_into(output, performative)
    return bytes(output)


def performative_to_bytes(performative: EncodableT, channel: int = 0) -> bytes:
    if isinstance(performative, performatives.EmptyFrame):
        return b"\x00\x00\x00\x08\x02\x00" + channel.to_bytes(2, "big")

    # Header: SIZE (4) DOFF (1) TYPE (1) CHANNEL (2), with DOFF = 2 (8 bytes).
    # Encode the body after a placeholder header and fill it in, so the frame is built in place.
    output = bytearray(8)
    _encode_performative_into(output, performative)

    if isinstance(performative, performatives.TransferFrame) and performative.payload:
        output += performative.payload

    output[0:4] = len(output).to_bytes(4, "big")
    output[4] = 2  # DOFF
    output[5:6] = performative.FRAME_TYPE
    output[6:8] = channel.to_bytes(2, "big")
    return bytes(output)


# Frame header (8) + transfer descriptor and list header (at most 18) + every field at its
# widest except delivery-tag, with state absent and rcv-settle-mode at most a ubyte (at most 33).
_TRANSFER_OVERHEAD_BOUND = 8 + 18 + 33


def _is_ubyte(value: int) -> bool:
    return isinstance(value, int) and 0 <= value <= UINT8_MAX


def message_to_transfer_frames(  # noqa: C901, PLR0912, PLR0915, PLR0917
    message: Message,
    max_frame_size: int,
    handle: int,
    delivery_tag: bytes | None = None,
    delivery_id: int | None = None,
    message_format: int = 0,
    settled: bool | None = None,
    more: bool = False,
    rcv_settle_mode: Any | None = None,
    state: Any | None = None,
    resume: bool = False,
    aborted: bool = False,
    batchable: bool = False,
) -> Generator[performatives.TransferFrame, None, None]:
    payload = bytearray()

    # Header
    if message.header:
        # header follows EncodableT protocol
        payload.extend(_encode_performative_body(message.header))

    # Delivery Annotations
    if message.delivery_annotations:
        payload.extend(b"\x00")
        _encode_ulong(payload, 0x00000071)
        _encode_annotations(payload, message.delivery_annotations)

    # Message Annotations
    if message.message_annotations:
        payload.extend(b"\x00")
        _encode_ulong(payload, 0x00000072)
        _encode_annotations(payload, message.message_annotations)

    # Properties
    if message.properties:
        # properties follow EncodableT protocol
        payload.extend(_encode_performative_body(message.properties))

    # Application Properties
    if message.application_properties:
        payload.extend(b"\x00")
        _encode_ulong(payload, 0x00000074)
        _encode_application_properties(payload, message.application_properties)

    # Body
    if message.body_type == MessageBodyType.DATA:
        for data_section in cast(list[bytes], message.data):
            payload.extend(b"\x00")
            _encode_ulong(payload, 0x00000075)
            _encode_binary(payload, data_section)
    elif message.body_type == MessageBodyType.SEQUENCE:
        for seq_section in cast(list[list[Any]], message.sequence):
            payload.extend(b"\x00")
            _encode_ulong(payload, 0x00000076)
            _encode_list(payload, seq_section)
    elif message.body_type == MessageBodyType.VALUE:
        payload.extend(b"\x00")
        _encode_ulong(payload, 0x00000077)
        _encode_unknown(payload, message.value)

    # Footer
    if isinstance(message, Message) and message.footer:
        payload.extend(b"\x00")
        _encode_ulong(payload, 0x00000078)
        _encode_annotations(payload, message.footer)

    # Split into frames
    payload_bytes = bytes(payload)
    total = len(payload_bytes)

    # Most messages fit one frame: skip encoding a transfer just to measure its overhead.
    if (
        state is None
        and (rcv_settle_mode is None or _is_ubyte(rcv_settle_mode))
        and total + _TRANSFER_OVERHEAD_BOUND + len(delivery_tag or b"") <= max_frame_size
    ):
        yield performatives.TransferFrame(
            handle=handle,
            delivery_id=delivery_id,
            delivery_tag=delivery_tag,
            message_format=message_format,
            settled=settled,
            more=more,
            rcv_settle_mode=rcv_settle_mode,
            state=state,
            resume=resume,
            aborted=aborted,
            batchable=batchable,
            payload=payload_bytes,
        )
        return

    offset = 0
    first = True

    # An empty payload still yields one frame; the loop breaks after the last chunk.
    while True:
        # Construct Transfer
        transfer = performatives.TransferFrame(
            handle=handle,
            delivery_id=delivery_id if first else None,
            delivery_tag=delivery_tag if first else None,
            message_format=message_format if first else None,
            settled=settled,
            more=True,  # Placeholder
            rcv_settle_mode=rcv_settle_mode if first else None,
            state=state if first else None,
            resume=resume if first else False,
            aborted=aborted,
            batchable=batchable,
        )

        # Calculate overhead
        # A boolean always encodes to the same size, so the placeholder does not change it.
        transfer_bytes = _encode_performative_body(transfer)
        overhead = 8 + len(transfer_bytes)

        available = max_frame_size - overhead
        if available <= 0:
            raise ValueError("Frame size too small for Transfer frame overhead")

        # Slice from the original buffer so each byte is copied once, not once per frame.
        chunk = payload_bytes[offset : offset + available]
        offset += len(chunk)
        last = offset >= total

        transfer.more = more if last else True
        transfer.payload = chunk
        yield transfer

        first = False
        if last:
            break
