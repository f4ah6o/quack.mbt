"""Exact Quack v3 BinarySerializer wire codec and minimal HTTP RPC client."""

from __future__ import annotations

import http.client
import struct
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

MEDIA_TYPE = "application/vnd.duckdb"
END_OBJECT = 0xFFFF
UNSET_INDEX = 0xFFFFFFFFFFFFFFFF
MAX_MESSAGE_BYTES = 8 * 1024 * 1024
MAX_COLUMNS = 256
MAX_CHUNKS = 64
MAX_CELLS = 524288
MAX_CHUNK_ROWS = 2048
MAX_NESTING_DEPTH = 16

VECTOR_FLAT = 0
VECTOR_FSST = 1
VECTOR_CONSTANT = 2
VECTOR_DICTIONARY = 3
VECTOR_SEQUENCE = 4
VECTOR_SHREDDED = 5

VECTOR_TYPE_NAMES = {
    VECTOR_FLAT: "FLAT_VECTOR",
    VECTOR_FSST: "FSST_VECTOR",
    VECTOR_CONSTANT: "CONSTANT_VECTOR",
    VECTOR_DICTIONARY: "DICTIONARY_VECTOR",
    VECTOR_SEQUENCE: "SEQUENCE_VECTOR",
    VECTOR_SHREDDED: "SHREDDED_VECTOR",
}

MSG_CONNECTION_REQUEST = 1
MSG_CONNECTION_RESPONSE = 2
MSG_PREPARE_REQUEST = 3
MSG_PREPARE_RESPONSE = 4
MSG_FETCH_REQUEST = 7
MSG_FETCH_RESPONSE = 8
MSG_SEND_DATA_REQUEST = 9
MSG_SUCCESS_RESPONSE = 10
MSG_DISCONNECT_MESSAGE = 11
MSG_CANCEL_REQUEST = 12
MSG_SEND_DATA_RESPONSE = 14
MSG_ACKNOWLEDGEMENT = 15
MSG_HEARTBEAT_REQUEST = 16
MSG_ERROR_RESPONSE = 100

MESSAGE_NAMES = {
    MSG_CONNECTION_REQUEST: "CONNECTION_REQUEST",
    MSG_CONNECTION_RESPONSE: "CONNECTION_RESPONSE",
    MSG_PREPARE_REQUEST: "PREPARE_REQUEST",
    MSG_PREPARE_RESPONSE: "PREPARE_RESPONSE",
    MSG_FETCH_REQUEST: "FETCH_REQUEST",
    MSG_FETCH_RESPONSE: "FETCH_RESPONSE",
    MSG_SEND_DATA_REQUEST: "SEND_DATA_REQUEST",
    MSG_SUCCESS_RESPONSE: "SUCCESS_RESPONSE",
    MSG_DISCONNECT_MESSAGE: "DISCONNECT_MESSAGE",
    MSG_CANCEL_REQUEST: "CANCEL_REQUEST",
    MSG_SEND_DATA_RESPONSE: "SEND_DATA_RESPONSE",
    MSG_ACKNOWLEDGEMENT: "ACKNOWLEDGEMENT",
    MSG_HEARTBEAT_REQUEST: "HEARTBEAT_REQUEST",
    MSG_ERROR_RESPONSE: "ERROR_RESPONSE",
}

TYPE_SQLNULL = 1
TYPE_BOOLEAN = 10
TYPE_TINYINT = 11
TYPE_SMALLINT = 12
TYPE_INTEGER = 13
TYPE_BIGINT = 14
TYPE_DATE = 15
TYPE_TIME = 16
TYPE_TIMESTAMP = 19
TYPE_DECIMAL = 21
TYPE_FLOAT = 22
TYPE_DOUBLE = 23
TYPE_VARCHAR = 25
TYPE_BLOB = 26
TYPE_INTERVAL = 27
TYPE_UTINYINT = 28
TYPE_USMALLINT = 29
TYPE_UINTEGER = 30
TYPE_UBIGINT = 31
TYPE_STRUCT = 100
TYPE_LIST = 101
TYPE_MAP = 102
TYPE_ENUM = 104
TYPE_UNION = 107
TYPE_ARRAY = 108
TYPE_VARIANT = 109
TYPE_TUPLE = 110

TYPE_INFO_INVALID = 0
TYPE_INFO_GENERIC = 1
TYPE_INFO_DECIMAL = 2
TYPE_INFO_STRING = 3
TYPE_INFO_LIST = 4
TYPE_INFO_STRUCT = 5
TYPE_INFO_ENUM = 6
TYPE_INFO_UNBOUND = 7
TYPE_INFO_LEGACY_AGGREGATE_STATE = 8
TYPE_INFO_ARRAY = 9
TYPE_INFO_ANY = 10
TYPE_INFO_INTEGER_LITERAL = 11
TYPE_INFO_TEMPLATE = 12
TYPE_INFO_GEO = 13

TYPE_INFO_NAMES = {
    TYPE_INFO_INVALID: "INVALID_TYPE_INFO",
    TYPE_INFO_GENERIC: "GENERIC_TYPE_INFO",
    TYPE_INFO_DECIMAL: "DECIMAL_TYPE_INFO",
    TYPE_INFO_STRING: "STRING_TYPE_INFO",
    TYPE_INFO_LIST: "LIST_TYPE_INFO",
    TYPE_INFO_STRUCT: "STRUCT_TYPE_INFO",
    TYPE_INFO_ENUM: "ENUM_TYPE_INFO",
    TYPE_INFO_UNBOUND: "UNBOUND_TYPE_INFO",
    TYPE_INFO_LEGACY_AGGREGATE_STATE: "LEGACY_AGGREGATE_STATE_TYPE_INFO",
    TYPE_INFO_ARRAY: "ARRAY_TYPE_INFO",
    TYPE_INFO_ANY: "ANY_TYPE_INFO",
    TYPE_INFO_INTEGER_LITERAL: "INTEGER_LITERAL_TYPE_INFO",
    TYPE_INFO_TEMPLATE: "TEMPLATE_TYPE_INFO",
    TYPE_INFO_GEO: "GEO_TYPE_INFO",
}

TYPE_NAMES = {
    TYPE_SQLNULL: "SQLNull",
    TYPE_BOOLEAN: "Boolean",
    TYPE_TINYINT: "TinyInt",
    TYPE_SMALLINT: "SmallInt",
    TYPE_INTEGER: "Integer",
    TYPE_BIGINT: "BigInt",
    TYPE_DATE: "Date",
    TYPE_TIME: "Time",
    TYPE_TIMESTAMP: "Timestamp",
    TYPE_FLOAT: "Float",
    TYPE_DOUBLE: "Double",
    TYPE_VARCHAR: "Varchar",
    TYPE_BLOB: "Blob",
    TYPE_INTERVAL: "Interval",
    TYPE_UTINYINT: "UTinyInt",
    TYPE_USMALLINT: "USmallInt",
    TYPE_UINTEGER: "UInteger",
    TYPE_UBIGINT: "UBigInt",
}

TYPE_WIDTHS = {
    TYPE_BOOLEAN: 1,
    TYPE_TINYINT: 1,
    TYPE_UTINYINT: 1,
    TYPE_SMALLINT: 2,
    TYPE_USMALLINT: 2,
    TYPE_SQLNULL: 4,
    TYPE_INTEGER: 4,
    TYPE_UINTEGER: 4,
    TYPE_DATE: 4,
    TYPE_FLOAT: 4,
    TYPE_BIGINT: 8,
    TYPE_UBIGINT: 8,
    TYPE_TIME: 8,
    TYPE_TIMESTAMP: 8,
    TYPE_DOUBLE: 8,
    TYPE_INTERVAL: 16,
    TYPE_VARCHAR: 0,
    TYPE_BLOB: 0,
}

SEQUENCE_SIGNED_INT_BOUNDS = {
    TYPE_TINYINT: (-(1 << 7), (1 << 7) - 1),
    TYPE_SMALLINT: (-(1 << 15), (1 << 15) - 1),
    TYPE_INTEGER: (-(1 << 31), (1 << 31) - 1),
    TYPE_BIGINT: (-(1 << 63), (1 << 63) - 1),
}


class WireError(Exception):
    """Raised when Quack wire serialization/deserialization fails."""


@dataclass(frozen=True)
class DecimalType:
    """Parameterized SQL DECIMAL(width, scale) logical type."""

    width: int
    scale: int

    def __post_init__(self) -> None:
        if not (1 <= self.width <= 38) or not (0 <= self.scale <= self.width):
            raise WireError(f"invalid DECIMAL({self.width}, {self.scale})")


@dataclass(frozen=True)
class ListType:
    """Parameterized SQL LIST logical type (`child[]`)."""

    child: LogicalType


@dataclass(frozen=True)
class StructType:
    """Parameterized SQL STRUCT logical type with ordered named fields."""

    fields: tuple[tuple[str, LogicalType], ...]

    def __post_init__(self) -> None:
        normalized = tuple((name, typ) for name, typ in self.fields)
        if not normalized:
            raise WireError("STRUCT must have at least one field")
        for name, _typ in normalized:
            if not isinstance(name, str):
                raise WireError(f"STRUCT field name must be str, got {name!r}")
        object.__setattr__(self, "fields", normalized)


@dataclass(frozen=True)
class MapType:
    """Parameterized SQL MAP(key, value) logical type."""

    key: LogicalType
    value: LogicalType


LogicalType = int | DecimalType | ListType | StructType | MapType


@dataclass(frozen=True)
class IntervalValue:
    """DuckDB INTERVAL value with independent months, days, and microseconds."""

    months: int
    days: int
    micros: int

    def __post_init__(self) -> None:
        if not (-(1 << 31) <= self.months < (1 << 31)):
            raise WireError(f"INTERVAL months out of int32 range: {self.months}")
        if not (-(1 << 31) <= self.days < (1 << 31)):
            raise WireError(f"INTERVAL days out of int32 range: {self.days}")
        if not (-(1 << 63) <= self.micros < (1 << 63)):
            raise WireError(f"INTERVAL micros out of int64 range: {self.micros}")


def decimal_physical_width(width: int) -> int:
    """Return physical byte width for DECIMAL(width, _)."""
    if 1 <= width <= 4:
        return 2
    if 5 <= width <= 9:
        return 4
    if 10 <= width <= 18:
        return 8
    if 19 <= width <= 38:
        return 16
    raise WireError(f"invalid DECIMAL width {width}")


def type_width(typ: LogicalType) -> int:
    """Return fixed physical byte width for a scalar LogicalType (0 for variable-width)."""
    if isinstance(typ, (ListType, StructType, MapType)):
        raise WireError(f"nested logical type {type_name(typ)} has no scalar width")
    if isinstance(typ, DecimalType):
        return decimal_physical_width(typ.width)
    if typ not in TYPE_WIDTHS:
        raise WireError(f"unsupported logical type {typ}")
    return TYPE_WIDTHS[typ]


def type_name(typ: LogicalType) -> str:
    """Return canonical type name for diagnostics and traces."""
    if isinstance(typ, DecimalType):
        return f"DECIMAL({typ.width},{typ.scale})"
    if isinstance(typ, ListType):
        return f"LIST({type_name(typ.child)})"
    if isinstance(typ, StructType):
        inner = ", ".join(f"{name}: {type_name(ftyp)}" for name, ftyp in typ.fields)
        return f"STRUCT({inner})"
    if isinstance(typ, MapType):
        return f"MAP({type_name(typ.key)}, {type_name(typ.value)})"
    return TYPE_NAMES.get(typ, f"UNKNOWN({typ})")


def decimal_to_unscaled(value: str | int | Decimal, width: int, scale: int) -> int:
    """Convert an exact decimal literal/integer into an unscaled integer for DECIMAL(width, scale)."""
    DecimalType(width, scale)
    if isinstance(value, bool):
        raise WireError("bool cannot be converted to DECIMAL")
    if isinstance(value, int):
        unscaled = value * (10**scale)
    else:
        dec = value if isinstance(value, Decimal) else Decimal(value)
        if not dec.is_finite():
            raise WireError(f"non-finite DECIMAL literal: {value!r}")
        sign, digits, exponent = dec.as_tuple()
        assert isinstance(exponent, int)
        if exponent < -scale:
            raise WireError(f"DECIMAL value {value!r} exceeds scale {scale}")
        mag = 0
        for d in digits:
            mag = mag * 10 + d
        mag *= 10 ** (exponent + scale)
        unscaled = -mag if sign else mag
    if abs(unscaled) >= 10**width:
        raise WireError(f"DECIMAL value {value!r} overflows DECIMAL({width}, {scale})")
    return unscaled


def format_decimal(unscaled: int, scale: int) -> str:
    """Format an unscaled integer at `scale` using DuckDB canonical DECIMAL text."""
    if scale == 0:
        return str(unscaled)
    sign = "-" if unscaled < 0 else ""
    digits = str(abs(unscaled)).rjust(scale + 1, "0")
    cut = len(digits) - scale
    return f"{sign}{digits[:cut]}.{digits[cut:]}"


@dataclass(frozen=True)
class QueryId:
    upper: int
    lower: int

    def to_dict(self) -> dict[str, int]:
        return {"upper": self.upper, "lower": self.lower}


QUERY_ID_ZERO = QueryId(0, 0)


@dataclass
class Connect:
    token: str
    version: str = "quack-oracle-py"
    platform: str = "Python"
    minimum: int = 3
    maximum: int = 3
    client_id: str = ""
    heartbeat: int = 60


@dataclass
class Connected:
    version: str
    platform: str
    protocol: int
    heartbeat: int


@dataclass
class Prepare:
    sql: str
    query_uuid: QueryId
    inline_rows: int | None = None


@dataclass(frozen=True)
class VectorSpec:
    """Optional encoding specification for BinaryWriter (including nested children)."""

    encoding: int = VECTOR_FLAT
    seq_params: tuple[int, int] | None = None
    dict_spec: tuple[list[int], list[Any]] | None = None
    children: tuple[VectorSpec, ...] = ()


@dataclass
class Chunk:
    rows: int
    types: list[LogicalType]
    columns: list[list[Any]]
    constant_columns: set[int] = field(default_factory=set, compare=False, repr=False)
    column_encodings: dict[int, int] = field(default_factory=dict, compare=False, repr=False)
    vector_specs: dict[int, VectorSpec] = field(default_factory=dict, compare=False, repr=False)
    all_encodings: set[int] = field(default_factory=set, compare=False, repr=False)

    def __post_init__(self) -> None:
        self.constant_columns = set(self.constant_columns)
        self.column_encodings = dict(self.column_encodings)
        self.vector_specs = dict(self.vector_specs)
        self.all_encodings = set(self.all_encodings)
        for idx in self.constant_columns:
            self.column_encodings.setdefault(idx, VECTOR_CONSTANT)
        for idx, spec in self.vector_specs.items():
            self.column_encodings.setdefault(idx, spec.encoding)
        for idx, enc in self.column_encodings.items():
            if enc == VECTOR_CONSTANT:
                self.constant_columns.add(idx)


@dataclass
class Prepared:
    types: list[LogicalType]
    names: list[str]
    more: bool
    chunks: list[Chunk]
    query_uuid: QueryId


@dataclass
class Fetch:
    query_uuid: QueryId
    batch_index: int = 0
    ack_index: int = 0


@dataclass
class Fetched:
    chunk_count: int
    total_batches: int | None
    batch_index: int | None
    types: list[LogicalType] = field(default_factory=list)
    chunks: list[Chunk] = field(default_factory=list)


@dataclass
class SendData:
    stream_id: str
    chunks: list[Chunk] = field(default_factory=list)
    total_batches: int | None = None
    batch_index: int | None = None
    types: list[LogicalType] = field(default_factory=list)


@dataclass
class SendDataResponse:
    accept_budget: int | None = None


@dataclass
class Cancel:
    query_uuid: QueryId


@dataclass
class Ack:
    query_uuid: QueryId = QUERY_ID_ZERO


@dataclass
class Disconnect:
    pass


@dataclass
class Heartbeat:
    pass


@dataclass
class Success:
    pass


@dataclass
class RemoteError:
    message: str
    kind: str
    details: list[tuple[str, str]]
    invalidates: bool


Body = (
    Connect
    | Connected
    | Prepare
    | Prepared
    | Fetch
    | Fetched
    | SendData
    | SendDataResponse
    | Cancel
    | Ack
    | Disconnect
    | Heartbeat
    | Success
    | RemoteError
)


@dataclass
class Message:
    body: Body
    connection: str = ""
    query: int | None = None

    @property
    def tag(self) -> int:
        b = self.body
        if isinstance(b, Connect):
            return MSG_CONNECTION_REQUEST
        if isinstance(b, Connected):
            return MSG_CONNECTION_RESPONSE
        if isinstance(b, Prepare):
            return MSG_PREPARE_REQUEST
        if isinstance(b, Prepared):
            return MSG_PREPARE_RESPONSE
        if isinstance(b, Fetch):
            return MSG_FETCH_REQUEST
        if isinstance(b, Fetched):
            return MSG_FETCH_RESPONSE
        if isinstance(b, SendData):
            return MSG_SEND_DATA_REQUEST
        if isinstance(b, SendDataResponse):
            return MSG_SEND_DATA_RESPONSE
        if isinstance(b, Success):
            return MSG_SUCCESS_RESPONSE
        if isinstance(b, Disconnect):
            return MSG_DISCONNECT_MESSAGE
        if isinstance(b, Cancel):
            return MSG_CANCEL_REQUEST
        if isinstance(b, Ack):
            return MSG_ACKNOWLEDGEMENT
        if isinstance(b, Heartbeat):
            return MSG_HEARTBEAT_REQUEST
        if isinstance(b, RemoteError):
            return MSG_ERROR_RESPONSE
        raise WireError(f"Unsupported body type: {type(b).__name__}")


def _validate_sequence(typ: LogicalType, rows: int, seq_start: int, seq_increment: int) -> None:
    if isinstance(typ, (DecimalType, ListType, StructType, MapType)) or typ not in SEQUENCE_SIGNED_INT_BOUNDS:
        raise WireError(f"SEQUENCE_VECTOR unsupported for non-signed-integer type {type_name(typ)}")
    min_v, max_v = SEQUENCE_SIGNED_INT_BOUNDS[typ]
    if isinstance(seq_start, bool) or not (min_v <= seq_start <= max_v):
        raise WireError(f"SEQUENCE_VECTOR start {seq_start} out of range for {type_name(typ)}")
    if isinstance(seq_increment, bool) or not (min_v <= seq_increment <= max_v):
        raise WireError(f"SEQUENCE_VECTOR increment {seq_increment} out of range for {type_name(typ)}")
    if rows > 0:
        last = seq_start + (rows - 1) * seq_increment
        if not (min_v <= last <= max_v):
            raise WireError(f"SEQUENCE_VECTOR value {last} overflows {type_name(typ)}")


def _value_key(value: Any) -> Any:
    if value is None:
        return ("N",)
    if isinstance(value, bool):
        return ("B", value)
    if isinstance(value, int):
        return ("I", value)
    if isinstance(value, float):
        return ("F", struct.pack("<d", value))
    if isinstance(value, str):
        return ("S", value)
    if isinstance(value, (bytes, bytearray)):
        return ("Y", bytes(value))
    if isinstance(value, IntervalValue):
        return ("IV", value.months, value.days, value.micros)
    if isinstance(value, list):
        return ("L", tuple(_value_key(item) for item in value))
    if isinstance(value, dict):
        return ("D", tuple((k, _value_key(v)) for k, v in value.items()))
    if isinstance(value, tuple):
        return ("T", tuple(_value_key(item) for item in value))
    return ("O", value)


def _compute_dictionary_weights(
    sel_indices: tuple[int, ...] | list[int],
    dict_count: int,
    row_weights: list[int] | None,
    budget_left: int,
) -> list[int]:
    if dict_count > MAX_CELLS or dict_count > budget_left:
        raise WireError("result exceeds cell budget")
    dict_weights = [0] * dict_count
    if row_weights is None:
        for idx in sel_indices:
            if idx < 0 or idx >= dict_count:
                raise WireError(f"dictionary selection index {idx} out of range for dict_count={dict_count}")
            dict_weights[idx] += 1
    else:
        for r_idx, idx in enumerate(sel_indices):
            if idx < 0 or idx >= dict_count:
                raise WireError(f"dictionary selection index {idx} out of range for dict_count={dict_count}")
            dict_weights[idx] += row_weights[r_idx]
    total = 0
    for j in range(dict_count):
        if dict_weights[j] == 0:
            dict_weights[j] = 1
        total += dict_weights[j]
    if total > budget_left:
        raise WireError("result exceeds cell budget")
    return dict_weights


def _compute_list_child_weights(
    entries: list[tuple[int, int]],
    list_size: int,
    is_valid: Callable[[int], bool],
    payload_weights: list[int] | None,
    budget_left: int,
) -> list[int]:
    if list_size > MAX_CELLS or list_size > budget_left:
        raise WireError("result exceeds cell budget")
    weighted_slice_total = 0
    for i, (_off, ln) in enumerate(entries):
        if is_valid(i):
            w_i = 1 if payload_weights is None else payload_weights[i]
            weighted_slice_total += ln * w_i
            if weighted_slice_total > budget_left:
                raise WireError("result exceeds cell budget")
    if list_size == 0:
        return []
    diff = [0] * (list_size + 1)
    for i, (off, ln) in enumerate(entries):
        if is_valid(i) and ln > 0:
            w_i = 1 if payload_weights is None else payload_weights[i]
            diff[off] += w_i
            diff[off + ln] -= w_i
    child_weights: list[int] = []
    cur = 0
    total_child_weight = 0
    for j in range(list_size):
        cur += diff[j]
        w_j = cur if cur > 1 else 1
        child_weights.append(w_j)
        total_child_weight += w_j
    if total_child_weight > budget_left:
        raise WireError("result exceeds cell budget")
    return child_weights


class BinaryWriter:
    def __init__(self) -> None:
        self.buf = bytearray()

    def fixed(self, value: int, size: int) -> None:
        self.buf.extend(int(value).to_bytes(size, "little", signed=False))

    def fixed_s(self, value: int, size: int) -> None:
        self.buf.extend(int(value).to_bytes(size, "little", signed=True))

    def float32(self, value: float) -> None:
        self.buf.extend(struct.pack("<f", value))

    def float64(self, value: float) -> None:
        self.buf.extend(struct.pack("<d", value))

    def field(self, field_id: int) -> None:
        self.fixed(field_id, 2)

    def end_object(self) -> None:
        self.field(END_OBJECT)

    def uleb(self, value: int) -> None:
        if value < 0 or value > UNSET_INDEX:
            raise WireError(f"ULEB128 value out of range: {value}")
        rem = value
        while rem >= 0x80:
            self.buf.append((rem & 0x7F) | 0x80)
            rem >>= 7
        self.buf.append(rem)

    def sleb(self, value: int) -> None:
        if value < -(1 << 63) or value >= (1 << 63):
            raise WireError(f"SLEB128 value out of range: {value}")
        rem = value
        while True:
            bits = rem & 0x7F
            rem >>= 7
            if (rem == 0 and bits < 0x40) or (rem == -1 and bits >= 0x40):
                self.buf.append(bits)
                break
            self.buf.append(bits | 0x80)

    def bool(self, value: bool) -> None:
        self.buf.append(1 if value else 0)

    def blob(self, data: bytes) -> None:
        self.uleb(len(data))
        self.buf.extend(data)

    def text(self, value: str) -> None:
        self.blob(value.encode("utf-8"))

    def text_field(self, field_id: int, value: str) -> None:
        if value != "":
            self.field(field_id)
            self.text(value)

    def index_field(self, field_id: int, value: int) -> None:
        self.field(field_id)
        self.uleb(value)

    def query_id(self, field_id: int, qid: QueryId) -> None:
        self.field(field_id)
        self.sleb(qid.upper)
        self.uleb(qid.lower)

    def _write_struct_type_info(
        self,
        fields: tuple[tuple[str, LogicalType], ...],
        *,
        _depth: int,
    ) -> None:
        self.index_field(100, TYPE_INFO_STRUCT)
        self.index_field(200, len(fields))
        for name, child_typ in fields:
            self.field(0)
            self.text(name)
            self.field(1)
            self.logical_type(child_typ, _depth=_depth + 1)
            self.end_object()
        self.end_object()

    def logical_type(self, typ: LogicalType, *, _depth: int = 0) -> None:
        if _depth > MAX_NESTING_DEPTH:
            raise WireError(f"logical type nesting depth {_depth} exceeds max {MAX_NESTING_DEPTH}")
        if isinstance(typ, DecimalType):
            self.index_field(100, TYPE_DECIMAL)
            self.field(101)
            self.bool(True)
            self.index_field(100, TYPE_INFO_DECIMAL)
            self.index_field(200, typ.width)
            if typ.scale != 0:
                self.index_field(201, typ.scale)
            self.end_object()
            self.end_object()
            return
        if isinstance(typ, StructType):
            self.index_field(100, TYPE_STRUCT)
            self.field(101)
            self.bool(True)
            self._write_struct_type_info(typ.fields, _depth=_depth)
            self.end_object()
            return
        if isinstance(typ, ListType):
            self.index_field(100, TYPE_LIST)
            self.field(101)
            self.bool(True)
            self.index_field(100, TYPE_INFO_LIST)
            self.field(200)
            self.logical_type(typ.child, _depth=_depth + 1)
            self.end_object()
            self.end_object()
            return
        if isinstance(typ, MapType):
            if _depth + 1 > MAX_NESTING_DEPTH:
                raise WireError(f"logical type nesting depth {_depth + 1} exceeds max {MAX_NESTING_DEPTH}")
            self.index_field(100, TYPE_MAP)
            self.field(101)
            self.bool(True)
            self.index_field(100, TYPE_INFO_LIST)
            self.field(200)
            self.index_field(100, TYPE_STRUCT)
            self.field(101)
            self.bool(True)
            self._write_struct_type_info((("key", typ.key), ("value", typ.value)), _depth=_depth + 1)
            self.end_object()
            self.end_object()
            self.end_object()
            return
        if typ not in TYPE_NAMES:
            raise WireError(f"unsupported logical type {typ}")
        self.index_field(100, typ)
        self.end_object()

    def _write_fixed_element(self, typ: LogicalType, value: Any, width: int) -> None:
        if typ == TYPE_SQLNULL:
            if value is not None:
                raise WireError("SQLNULL column cannot contain non-null values")
            self.fixed_s(-(1 << 31), 4)
            return
        if isinstance(typ, DecimalType):
            if value is None:
                if width == 16:
                    self.fixed(0, 8)
                    self.fixed_s(-(1 << 63), 8)
                else:
                    self.fixed_s(-(1 << (width * 8 - 1)), width)
                return
            if isinstance(value, bool) or not isinstance(value, int):
                raise WireError(f"DECIMAL value must be unscaled int or None, got {value!r}")
            limit = 10**typ.width
            if not (-limit < value < limit):
                raise WireError(f"DECIMAL value {value} out of range for DECIMAL({typ.width}, {typ.scale})")
            if width == 16:
                self.fixed(value & 0xFFFFFFFFFFFFFFFF, 8)
                self.fixed_s(value >> 64, 8)
            else:
                self.fixed_s(value, width)
            return
        if typ == TYPE_INTERVAL:
            if value is None:
                self.buf.extend(struct.pack("<iiq", -(1 << 31), -(1 << 31), -(1 << 63)))
                return
            if not isinstance(value, IntervalValue):
                raise WireError(f"INTERVAL value must be IntervalValue or None, got {value!r}")
            self.buf.extend(struct.pack("<iiq", value.months, value.days, value.micros))
            return
        if typ == TYPE_BOOLEAN:
            self.fixed(0 if value is None else (1 if value else 0), 1)
            return
        if typ == TYPE_FLOAT:
            self.float32(float("nan") if value is None else float(value))
            return
        if typ == TYPE_DOUBLE:
            self.float64(float("nan") if value is None else float(value))
            return
        if typ in (TYPE_UTINYINT, TYPE_USMALLINT, TYPE_UINTEGER, TYPE_UBIGINT):
            if value is None:
                self.fixed(0, width)
                return
            max_u = (1 << (width * 8)) - 1
            if isinstance(value, bool) or not isinstance(value, int) or not (0 <= value <= max_u):
                raise WireError(f"unsigned value {value!r} out of {width}-byte range")
            self.fixed(value, width)
            return
        # Signed integer and temporal scalars (TinyInt..BigInt, Date, Time, Timestamp)
        min_s = -(1 << (width * 8 - 1))
        max_s = (1 << (width * 8 - 1)) - 1
        if value is None:
            self.fixed_s(min_s, width)
            return
        if isinstance(value, bool) or not isinstance(value, int) or not (min_s <= value <= max_s):
            raise WireError(f"signed value {value!r} out of {width}-byte range")
        self.fixed_s(value, width)

    def _consume_cells(self, count: int, budget: list[int]) -> None:
        if count < 0 or count > budget[0]:
            raise WireError("result exceeds cell budget")
        budget[0] -= count

    def _write_list_layout(
        self,
        entries: list[tuple[int, int]],
        row_valid: list[bool],
        child_type: LogicalType,
        child_values: list[Any],
        *,
        child_spec: VectorSpec | None,
        _depth: int,
        _budget: list[int],
        _row_weights: list[int] | None,
    ) -> None:
        list_size = len(child_values)
        child_weights = _compute_list_child_weights(
            entries,
            list_size,
            lambda i: row_valid[i],
            _row_weights,
            _budget[0],
        )
        self.index_field(104, list_size)
        self.index_field(105, len(entries))
        for offset, length in entries:
            self.index_field(100, offset)
            self.index_field(101, length)
            self.end_object()
        self.field(106)
        self.vector(
            child_type,
            child_values,
            spec=child_spec,
            _depth=_depth,
            _budget=_budget,
            _row_weights=child_weights,
        )

    def _write_flat_vector(
        self,
        typ: LogicalType,
        values: list[Any],
        *,
        children: tuple[VectorSpec, ...] = (),
        _depth: int = 0,
        _budget: list[int],
        _row_weights: list[int] | None = None,
    ) -> None:
        if typ == TYPE_SQLNULL:
            if any(v is not None for v in values):
                raise WireError("SQLNULL column cannot contain non-null values")
            has_mask = len(values) > 0
        else:
            has_mask = len(values) > 0 and any(v is None for v in values)

        self.field(100)
        self.bool(has_mask)
        if has_mask:
            mask_len = ((len(values) + 63) // 64) * 8
            mask = bytearray([0xFF] * mask_len)
            for idx, item in enumerate(values):
                if item is None:
                    mask[idx // 8] &= ~(1 << (idx % 8))
            self.field(101)
            self.blob(bytes(mask))

        if isinstance(typ, StructType):
            expected_names = [name for name, _ in typ.fields]
            expected_set = set(expected_names)
            for row in values:
                if row is None:
                    continue
                if not isinstance(row, dict):
                    raise WireError(f"STRUCT value must be dict or None, got {row!r}")
                if len(row) != len(typ.fields) or set(row.keys()) != expected_set:
                    raise WireError(f"STRUCT keys {list(row.keys())!r} != {expected_names!r}")
            self.index_field(103, len(typ.fields))
            for f_idx, (name, child_typ) in enumerate(typ.fields):
                child_spec = children[f_idx] if f_idx < len(children) else None
                if (
                    child_spec is not None
                    and child_spec.encoding == VECTOR_SEQUENCE
                    and child_spec.seq_params is not None
                ):
                    seq0, seq_inc = child_spec.seq_params
                    child_vals = [
                        seq0 + r_idx * seq_inc if row is None else row[name]
                        for r_idx, row in enumerate(values)
                    ]
                else:
                    child_vals = [None if row is None else row[name] for row in values]
                self.vector(
                    child_typ,
                    child_vals,
                    spec=child_spec,
                    _depth=_depth + 1,
                    _budget=_budget,
                    _row_weights=_row_weights,
                )
            self.end_object()
            return

        if isinstance(typ, ListType):
            entries: list[tuple[int, int]] = []
            row_valid: list[bool] = []
            child_vals: list[Any] = []
            for row in values:
                if row is None:
                    entries.append((0, 0))
                    row_valid.append(False)
                else:
                    if not isinstance(row, list):
                        raise WireError(f"LIST value must be list or None, got {row!r}")
                    entries.append((len(child_vals), len(row)))
                    row_valid.append(True)
                    child_vals.extend(row)
            child_spec = children[0] if children else None
            self._write_list_layout(
                entries,
                row_valid,
                typ.child,
                child_vals,
                child_spec=child_spec,
                _depth=_depth + 1,
                _budget=_budget,
                _row_weights=_row_weights,
            )
            self.end_object()
            return

        if isinstance(typ, MapType):
            entries = []
            row_valid = []
            child_structs: list[dict[str, Any]] = []
            for row in values:
                if row is None:
                    entries.append((0, 0))
                    row_valid.append(False)
                else:
                    if not isinstance(row, list):
                        raise WireError(f"MAP value must be list of (key, value) pairs or None, got {row!r}")
                    entries.append((len(child_structs), len(row)))
                    row_valid.append(True)
                    for pair in row:
                        if not isinstance(pair, tuple) or len(pair) != 2:
                            raise WireError(f"MAP entry must be (key, value) tuple, got {pair!r}")
                        k, v = pair
                        if k is None:
                            raise WireError("MAP key cannot be NULL")
                        child_structs.append({"key": k, "value": v})
            child_spec = children[0] if children else None
            self._write_list_layout(
                entries,
                row_valid,
                StructType((("key", typ.key), ("value", typ.value))),
                child_structs,
                child_spec=child_spec,
                _depth=_depth + 1,
                _budget=_budget,
                _row_weights=_row_weights,
            )
            self.end_object()
            return

        width = type_width(typ)
        if width > 0:
            self.index_field(102, len(values) * width)
            for item in values:
                self._write_fixed_element(typ, item, width)
        else:
            encoded: list[bytes] = []
            byte_count = 0
            for item in values:
                if item is None:
                    raw = b""
                elif typ == TYPE_VARCHAR:
                    if not isinstance(item, str):
                        raise WireError(f"VARCHAR value must be str or None, got {item!r}")
                    raw = item.encode("utf-8")
                elif typ == TYPE_BLOB:
                    if not isinstance(item, (bytes, bytearray)):
                        raise WireError(f"BLOB value must be bytes or None, got {item!r}")
                    raw = bytes(item)
                else:
                    raise WireError(f"unexpected variable-width type {typ}")
                byte_count += len(raw)
                encoded.append(raw)
            self.index_field(107, byte_count)
            self.index_field(108, len(encoded) * 4)
            for raw in encoded:
                self.fixed(len(raw), 4)
            self.index_field(109, byte_count)
            for raw in encoded:
                self.buf.extend(raw)
        self.end_object()

    def vector(
        self,
        typ: LogicalType,
        values: list[Any],
        *,
        constant: bool = False,
        spec: VectorSpec | None = None,
        _depth: int = 0,
        _budget: list[int] | None = None,
        _row_weights: list[int] | None = None,
    ) -> None:
        if _depth > MAX_NESTING_DEPTH:
            raise WireError(f"vector nesting depth {_depth} exceeds max {MAX_NESTING_DEPTH}")
        if _budget is None:
            _budget = [MAX_CELLS]
        if spec is None:
            eff_spec = VectorSpec(encoding=VECTOR_CONSTANT if constant else VECTOR_FLAT)
        else:
            if constant and spec.encoding != VECTOR_CONSTANT:
                raise WireError(f"conflicting constant=True and spec.encoding={spec.encoding}")
            eff_spec = spec

        total_weight = sum(_row_weights) if _row_weights is not None else len(values)

        if eff_spec.encoding == VECTOR_CONSTANT:
            if not values:
                raise WireError("cannot encode 0-row vector as CONSTANT_VECTOR")
            first = values[0]
            first_key = _value_key(first)
            if any(_value_key(v) != first_key for v in values):
                raise WireError("CONSTANT_VECTOR requires all rows to be equal")
            self._consume_cells(total_weight, _budget)
            self.index_field(90, VECTOR_CONSTANT)
            self._write_flat_vector(
                typ,
                [first],
                children=eff_spec.children,
                _depth=_depth,
                _budget=_budget,
                _row_weights=[total_weight],
            )
            return

        if eff_spec.encoding == VECTOR_SEQUENCE:
            if eff_spec.seq_params is not None:
                seq_start, seq_increment = eff_spec.seq_params
                _validate_sequence(typ, len(values), seq_start, seq_increment)
                for idx, val in enumerate(values):
                    if isinstance(val, bool) or val != seq_start + idx * seq_increment:
                        raise WireError("SEQUENCE_VECTOR values do not match seq_params")
            else:
                if any(v is None or isinstance(v, bool) or not isinstance(v, int) for v in values):
                    raise WireError("SEQUENCE_VECTOR requires non-null signed integer values")
                if not values:
                    seq_start, seq_increment = 0, 1
                elif len(values) == 1:
                    seq_start, seq_increment = values[0], 1
                else:
                    seq_start = values[0]
                    seq_increment = values[1] - values[0]
                    for idx, val in enumerate(values):
                        if val != seq_start + idx * seq_increment:
                            raise WireError("values are not an arithmetic sequence for SEQUENCE_VECTOR")
                _validate_sequence(typ, len(values), seq_start, seq_increment)
            self._consume_cells(total_weight, _budget)
            self.index_field(90, VECTOR_SEQUENCE)
            self.field(91)
            self.sleb(seq_start)
            self.field(92)
            self.sleb(seq_increment)
            self.end_object()
            return

        if eff_spec.encoding == VECTOR_DICTIONARY:
            if eff_spec.dict_spec is not None:
                sel_indices, dict_values = eff_spec.dict_spec
                if len(sel_indices) != len(values):
                    raise WireError(f"DICTIONARY_VECTOR sel length {len(sel_indices)} != {len(values)}")
                if len(values) > 0 and len(dict_values) == 0:
                    raise WireError("DICTIONARY_VECTOR cannot have dict_count=0 when rows > 0")
                for idx, val in zip(sel_indices, values):
                    if idx < 0 or idx >= len(dict_values):
                        raise WireError(
                            f"dictionary selection index {idx} out of range for dict_count={len(dict_values)}"
                        )
                    if _value_key(dict_values[idx]) != _value_key(val):
                        raise WireError("DICTIONARY_VECTOR dict_spec does not reproduce row values")
            else:
                sel_indices = []
                dict_values = []
                seen: dict[Any, int] = {}
                for val in values:
                    key = _value_key(val)
                    pos = seen.get(key)
                    if pos is None:
                        pos = len(dict_values)
                        seen[key] = pos
                        dict_values.append(val)
                    sel_indices.append(pos)
            if total_weight > _budget[0]:
                raise WireError("result exceeds cell budget")
            dict_weights = _compute_dictionary_weights(sel_indices, len(dict_values), _row_weights, _budget[0])
            self._consume_cells(sum(dict_weights), _budget)
            self.index_field(90, VECTOR_DICTIONARY)
            self.field(91)
            self.blob(struct.pack(f"<{len(sel_indices)}I", *sel_indices))
            self.index_field(92, len(dict_values))
            self._write_flat_vector(
                typ,
                dict_values,
                children=eff_spec.children,
                _depth=_depth,
                _budget=_budget,
                _row_weights=dict_weights,
            )
            return

        if eff_spec.encoding == VECTOR_FLAT:
            self._consume_cells(total_weight, _budget)
            self._write_flat_vector(
                typ,
                values,
                children=eff_spec.children,
                _depth=_depth,
                _budget=_budget,
                _row_weights=_row_weights,
            )
            return

        enc_name = VECTOR_TYPE_NAMES.get(eff_spec.encoding, f"UNKNOWN({eff_spec.encoding})")
        raise WireError(f"unsupported vector encoding {enc_name} ({eff_spec.encoding})")

    def chunk(self, chunk: Chunk, *, _budget: list[int] | None = None) -> None:
        if chunk.rows < 0 or chunk.rows > MAX_CHUNK_ROWS:
            raise WireError(f"chunk rows {chunk.rows} out of range")
        col_count = len(chunk.types)
        if col_count == 0 or col_count > MAX_COLUMNS:
            raise WireError(f"invalid column count {col_count}")
        if len(chunk.columns) != col_count:
            raise WireError("chunk column count mismatch")
        if _budget is None:
            _budget = [MAX_CELLS]
        if chunk.rows * col_count > _budget[0]:
            raise WireError("result exceeds cell budget")
        self.index_field(100, chunk.rows)
        self.index_field(101, col_count)
        for typ in chunk.types:
            self.logical_type(typ)
        self.index_field(102, col_count)
        for idx, (typ, col) in enumerate(zip(chunk.types, chunk.columns)):
            if len(col) != chunk.rows:
                raise WireError(f"chunk column {idx} length {len(col)} != {chunk.rows}")
            spec = chunk.vector_specs.get(idx)
            if spec is None:
                if idx in chunk.column_encodings:
                    spec = VectorSpec(encoding=chunk.column_encodings[idx])
                elif idx in chunk.constant_columns:
                    spec = VectorSpec(encoding=VECTOR_CONSTANT)
                else:
                    spec = VectorSpec(encoding=VECTOR_FLAT)
            elif idx in chunk.column_encodings and chunk.column_encodings[idx] != spec.encoding:
                raise WireError(
                    f"chunk column {idx} encoding {chunk.column_encodings[idx]} != vector_specs encoding {spec.encoding}"
                )
            self.vector(typ, col, spec=spec, _depth=0, _budget=_budget)
        self.end_object()


class BinaryReader:
    def __init__(self, data: bytes) -> None:
        self.data = data
        self.pos = 0

    def take(self, size: int) -> bytes:
        if size < 0 or self.pos + size > len(self.data):
            raise WireError("truncated field")
        out = self.data[self.pos : self.pos + size]
        self.pos += size
        return out

    def byte(self) -> int:
        return self.take(1)[0]

    def fixed_u(self, size: int) -> int:
        return int.from_bytes(self.take(size), "little", signed=False)

    def fixed_s(self, size: int) -> int:
        return int.from_bytes(self.take(size), "little", signed=True)

    def peek_field(self) -> int:
        if self.pos + 2 > len(self.data):
            raise WireError("truncated field id")
        return int.from_bytes(self.data[self.pos : self.pos + 2], "little", signed=False)

    def field(self, expected: int) -> None:
        actual = self.fixed_u(2)
        if actual != expected:
            raise WireError(f"expected field {expected}, found {actual}")

    def optional(self, field_id: int) -> bool:
        if self.peek_field() == field_id:
            self.pos += 2
            return True
        return False

    def end_object(self) -> None:
        self.field(END_OBJECT)

    def uleb(self) -> int:
        result = 0
        for i in range(10):
            b = self.byte()
            if i == 9 and b > 1:
                raise WireError("unsigned LEB128 overflow")
            result |= (b & 0x7F) << (7 * i)
            if b < 0x80:
                return result
        raise WireError("unterminated unsigned LEB128")

    def sleb(self) -> int:
        result = 0
        for i in range(10):
            b = self.byte()
            if i == 9 and b not in (0, 0x7F):
                raise WireError("signed LEB128 overflow")
            result = (result | ((b & 0x7F) << (7 * i))) & UNSET_INDEX
            if b < 0x80:
                width = 7 * (i + 1)
                if width < 64 and (b & 0x40) != 0:
                    result |= (~0 << width) & UNSET_INDEX
                if result >= (1 << 63):
                    result -= 1 << 64
                return result
        raise WireError("unterminated signed LEB128")

    def bool(self) -> bool:
        b = self.byte()
        if b == 0:
            return False
        if b == 1:
            return True
        raise WireError(f"invalid boolean byte {b}")

    def blob(self) -> bytes:
        length = self.uleb()
        if length > MAX_MESSAGE_BYTES:
            raise WireError(f"blob length {length} exceeds budget")
        return self.take(length)

    def text(self) -> str:
        try:
            return self.blob().decode("utf-8")
        except UnicodeDecodeError as exc:
            raise WireError(f"invalid UTF-8: {exc}") from exc

    def optional_text(self, field_id: int) -> str:
        return self.text() if self.optional(field_id) else ""

    def optional_index(self, field_id: int, default: int) -> int:
        return self.uleb() if self.optional(field_id) else default

    def query_id(self, field_id: int) -> QueryId:
        self.field(field_id)
        upper = self.sleb()
        lower = self.uleb()
        return QueryId(upper, lower)

    def _read_type_info_header(self, expected_info_type: int, type_label: str) -> None:
        if not self.optional(101):
            raise WireError(f"{type_label} logical type missing LogicalTypeInfo (field 101)")
        if not self.bool():
            raise WireError(f"{type_label} logical type has null LogicalTypeInfo")
        self.field(100)
        info_type = self.uleb()
        if info_type != expected_info_type:
            info_name = TYPE_INFO_NAMES.get(info_type, f"UNKNOWN({info_type})")
            raise WireError(
                f"unexpected LogicalTypeInfoType {info_name} ({info_type}) for {type_label}"
            )
        type_alias = self.optional_text(101)
        if type_alias != "":
            raise WireError(f"unsupported type_alias {type_alias!r} in LogicalTypeInfo")
        if self.optional(103) and self.bool():
            raise WireError("unsupported extension_info in LogicalTypeInfo")

    def _read_struct_fields(self, *, _depth: int) -> tuple[tuple[str, LogicalType], ...]:
        if not self.optional(200):
            raise WireError("empty STRUCT is unsupported")
        count = self.uleb()
        if count == 0:
            raise WireError("empty STRUCT is unsupported")
        if count > MAX_MESSAGE_BYTES:
            raise WireError(f"STRUCT field count {count} exceeds budget")
        fields: list[tuple[str, LogicalType]] = []
        for _ in range(count):
            self.field(0)
            name = self.text()
            self.field(1)
            ftype = self.logical_type(_depth=_depth + 1)
            self.end_object()
            fields.append((name, ftype))
        self.end_object()
        return tuple(fields)

    def logical_type(self, *, _depth: int = 0) -> LogicalType:
        if _depth > MAX_NESTING_DEPTH:
            raise WireError(f"logical type nesting depth {_depth} exceeds max {MAX_NESTING_DEPTH}")
        self.field(100)
        type_id = self.uleb()
        if type_id == TYPE_DECIMAL:
            self._read_type_info_header(TYPE_INFO_DECIMAL, "DECIMAL")
            width = self.optional_index(200, 0)
            scale = self.optional_index(201, 0)
            self.end_object()
            self.end_object()
            return DecimalType(width=width, scale=scale)
        if type_id == TYPE_STRUCT:
            self._read_type_info_header(TYPE_INFO_STRUCT, "STRUCT")
            fields = self._read_struct_fields(_depth=_depth)
            self.end_object()
            return StructType(fields=fields)
        if type_id == TYPE_LIST:
            self._read_type_info_header(TYPE_INFO_LIST, "LIST")
            self.field(200)
            child = self.logical_type(_depth=_depth + 1)
            self.end_object()
            self.end_object()
            return ListType(child=child)
        if type_id == TYPE_MAP:
            self._read_type_info_header(TYPE_INFO_LIST, "MAP")
            if _depth + 1 > MAX_NESTING_DEPTH:
                raise WireError(f"logical type nesting depth {_depth + 1} exceeds max {MAX_NESTING_DEPTH}")
            self.field(200)
            self.field(100)
            child_id = self.uleb()
            if child_id != TYPE_STRUCT:
                raise WireError(f"MAP child logical type must be STRUCT (100), got {child_id}")
            self._read_type_info_header(TYPE_INFO_STRUCT, "MAP child STRUCT")
            fields = self._read_struct_fields(_depth=_depth + 1)
            self.end_object()
            if len(fields) != 2 or fields[0][0] != "key" or fields[1][0] != "value":
                raise WireError(f"MAP child STRUCT must have fields ('key', 'value'), got {fields!r}")
            self.end_object()
            self.end_object()
            return MapType(key=fields[0][1], value=fields[1][1])

        if self.optional(101):
            if self.bool():
                info_desc = "present"
                if self.peek_field() == 100:
                    self.pos += 2
                    info_type = self.uleb()
                    info_name = TYPE_INFO_NAMES.get(info_type, f"UNKNOWN({info_type})")
                    info_desc = f"{info_name} ({info_type})"
                raise WireError(
                    f"unexpected LogicalTypeInfoType {info_desc} for logical type {type_id}"
                )
        self.end_object()
        if type_id not in TYPE_NAMES:
            raise WireError(f"unsupported logical type {type_id}")
        return type_id

    def _read_fixed_element(self, typ: LogicalType, width: int) -> Any:
        if typ == TYPE_BOOLEAN:
            val_bits = self.fixed_u(1)
            if val_bits not in (0, 1):
                raise WireError(f"invalid BOOLEAN value byte {val_bits}")
            return bool(val_bits)
        if typ == TYPE_FLOAT:
            return struct.unpack("<f", self.take(4))[0]
        if typ == TYPE_DOUBLE:
            return struct.unpack("<d", self.take(8))[0]
        if typ == TYPE_INTERVAL:
            months, days, micros = struct.unpack("<iiq", self.take(16))
            return IntervalValue(months=months, days=days, micros=micros)
        if isinstance(typ, DecimalType):
            if width == 16:
                lower = self.fixed_u(8)
                upper = self.fixed_s(8)
                return (upper << 64) | lower
            return self.fixed_s(width)
        if typ in (TYPE_UTINYINT, TYPE_USMALLINT, TYPE_UINTEGER, TYPE_UBIGINT):
            return self.fixed_u(width)
        return self.fixed_s(width)

    def _consume_cells(self, count: int, budget: list[int]) -> None:
        if count < 0 or count > budget[0]:
            raise WireError("result exceeds cell budget")
        budget[0] -= count

    def _read_list_entries(
        self, count: int, list_size: int, is_valid: Callable[[int], bool]
    ) -> list[tuple[int, int]]:
        self.field(105)
        entry_count = self.uleb()
        if entry_count != count:
            raise WireError(f"LIST entry count {entry_count} != {count}")
        entries: list[tuple[int, int]] = []
        for idx in range(entry_count):
            offset = self.optional_index(100, 0)
            length = self.optional_index(101, 0)
            self.end_object()
            if is_valid(idx):
                if offset > list_size or length > list_size - offset:
                    raise WireError(
                        f"LIST entry (offset={offset}, length={length}) out of bounds for list_size={list_size}"
                    )
                entries.append((offset, length))
            else:
                entries.append((0, 0))
        return entries

    def _vector_with_encoding(
        self,
        typ: LogicalType,
        rows: int,
        *,
        _depth: int = 0,
        _budget: list[int] | None = None,
        _row_weights: list[int] | None = None,
    ) -> tuple[list[Any], int, set[int]]:
        if _depth > MAX_NESTING_DEPTH:
            raise WireError(f"vector nesting depth {_depth} exceeds max {MAX_NESTING_DEPTH}")
        if _budget is None:
            _budget = [MAX_CELLS]
        if rows < 0 or rows > MAX_CELLS:
            raise WireError("result exceeds cell budget")
        if _row_weights is not None:
            if len(_row_weights) != rows:
                raise WireError(f"internal row_weights mismatch {len(_row_weights)} != {rows}")
            total_weight = sum(_row_weights)
        else:
            total_weight = rows
        if total_weight > _budget[0]:
            raise WireError("result exceeds cell budget")

        encoding = self.optional_index(90, VECTOR_FLAT)
        if encoding == VECTOR_SEQUENCE:
            self._consume_cells(total_weight, _budget)
            self.field(91)
            seq_start = self.sleb()
            self.field(92)
            seq_increment = self.sleb()
            self.end_object()
            _validate_sequence(typ, rows, seq_start, seq_increment)
            return [seq_start + i * seq_increment for i in range(rows)], encoding, {encoding}

        sel_indices: tuple[int, ...] = ()
        if encoding == VECTOR_FLAT:
            self._consume_cells(total_weight, _budget)
            count = rows
            payload_weights = _row_weights
        elif encoding == VECTOR_CONSTANT and rows > 0:
            self._consume_cells(total_weight, _budget)
            count = 1
            payload_weights = [total_weight]
        elif encoding == VECTOR_DICTIONARY:
            self.field(91)
            sel_blob = self.blob()
            if len(sel_blob) != rows * 4:
                raise WireError(f"incorrect dictionary selection vector size {len(sel_blob)} != {rows * 4}")
            self.field(92)
            dict_count = self.uleb()
            if rows > 0 and dict_count == 0:
                raise WireError("DICTIONARY_VECTOR requires dict_count > 0 when rows > 0")
            if dict_count > MAX_CELLS or dict_count > _budget[0]:
                raise WireError("result exceeds cell budget")
            sel_indices = struct.unpack(f"<{rows}I", sel_blob)
            payload_weights = _compute_dictionary_weights(sel_indices, dict_count, _row_weights, _budget[0])
            self._consume_cells(sum(payload_weights), _budget)
            count = dict_count
        else:
            enc_name = VECTOR_TYPE_NAMES.get(encoding, f"UNKNOWN({encoding})")
            raise WireError(f"unsupported vector encoding {enc_name} ({encoding}) for rows={rows}")

        self.field(100)
        has_mask = self.bool()
        mask: bytes | None = None
        if has_mask:
            self.field(101)
            mask = self.blob()
            expected_mask_len = ((count + 63) // 64) * 8
            if len(mask) != expected_mask_len:
                raise WireError(f"incorrect validity bitmap size {len(mask)} != {expected_mask_len}")

        def is_valid(idx: int) -> bool:
            if mask is None:
                return True
            return ((mask[idx // 8] >> (idx % 8)) & 1) == 1

        if typ == TYPE_SQLNULL and count > 0:
            if not has_mask or any(is_valid(i) for i in range(count)):
                raise WireError("SQLNULL vector cannot contain non-null values")

        encs_seen: set[int] = {encoding}
        values: list[Any] = []
        if isinstance(typ, StructType):
            self.field(103)
            child_count = self.uleb()
            if child_count != len(typ.fields):
                raise WireError(f"STRUCT child vector count {child_count} != {len(typ.fields)}")
            child_cols: list[list[Any]] = []
            for _name, child_typ in typ.fields:
                cvals, _, c_encs = self._vector_with_encoding(
                    child_typ,
                    count,
                    _depth=_depth + 1,
                    _budget=_budget,
                    _row_weights=payload_weights,
                )
                child_cols.append(cvals)
                encs_seen.update(c_encs)
            self.end_object()
            for i in range(count):
                if not is_valid(i):
                    values.append(None)
                else:
                    values.append({name: child_cols[c_idx][i] for c_idx, (name, _) in enumerate(typ.fields)})
        elif isinstance(typ, (ListType, MapType)):
            self.field(104)
            list_size = self.uleb()
            if list_size > MAX_CELLS or list_size > _budget[0]:
                raise WireError("result exceeds cell budget")
            entries = self._read_list_entries(count, list_size, is_valid)
            child_weights = _compute_list_child_weights(
                entries, list_size, is_valid, payload_weights, _budget[0]
            )
            self.field(106)
            if isinstance(typ, ListType):
                child_values, _, c_encs = self._vector_with_encoding(
                    typ.child,
                    list_size,
                    _depth=_depth + 1,
                    _budget=_budget,
                    _row_weights=child_weights,
                )
                encs_seen.update(c_encs)
                self.end_object()
                for i in range(count):
                    if not is_valid(i):
                        values.append(None)
                    else:
                        offset, length = entries[i]
                        values.append(child_values[offset : offset + length])
            else:
                child_structs, _, c_encs = self._vector_with_encoding(
                    StructType((("key", typ.key), ("value", typ.value))),
                    list_size,
                    _depth=_depth + 1,
                    _budget=_budget,
                    _row_weights=child_weights,
                )
                encs_seen.update(c_encs)
                self.end_object()
                for i in range(count):
                    if not is_valid(i):
                        values.append(None)
                        continue
                    offset, length = entries[i]
                    pairs: list[tuple[Any, Any]] = []
                    for elem in child_structs[offset : offset + length]:
                        if elem is None:
                            raise WireError("MAP entry struct cannot be NULL")
                        k = elem["key"]
                        if k is None:
                            raise WireError("MAP key cannot be NULL")
                        pairs.append((k, elem["value"]))
                    values.append(pairs)
        else:
            width = type_width(typ)
            if width > 0:
                self.field(102)
                raw_len = self.uleb()
                if raw_len != count * width:
                    raise WireError(f"incorrect fixed-width data size {raw_len} != {count * width}")
                decimal_limit = 10**typ.width if isinstance(typ, DecimalType) else None
                for i in range(count):
                    val = self._read_fixed_element(typ, width)
                    if not is_valid(i):
                        values.append(None)
                    else:
                        if decimal_limit is not None and abs(val) >= decimal_limit:
                            assert isinstance(typ, DecimalType)
                            raise WireError(
                                f"DECIMAL value {val} out of range for DECIMAL({typ.width}, {typ.scale})"
                            )
                        values.append(val)
            else:
                self.field(107)
                byte_count = self.uleb()
                if byte_count > MAX_MESSAGE_BYTES:
                    raise WireError(f"string byte count {byte_count} exceeds budget")
                self.field(108)
                lengths_size = self.uleb()
                if lengths_size != count * 4:
                    raise WireError(f"incorrect string lengths size {lengths_size} != {count * 4}")
                lengths = [self.fixed_u(4) for _ in range(count)]
                if sum(lengths) != byte_count:
                    raise WireError("string lengths sum mismatch")
                self.field(109)
                data_size = self.uleb()
                if data_size != byte_count:
                    raise WireError("string data size mismatch")
                for i, item_len in enumerate(lengths):
                    if not is_valid(i) and item_len != 0:
                        raise WireError(f"null string entry {i} has non-zero length {item_len}")
                    raw = self.take(item_len)
                    if not is_valid(i):
                        values.append(None)
                    elif typ == TYPE_VARCHAR:
                        try:
                            values.append(raw.decode("utf-8"))
                        except UnicodeDecodeError as exc:
                            raise WireError(f"invalid UTF-8: {exc}") from exc
                    else:
                        values.append(raw)
            self.end_object()

        if encoding == VECTOR_CONSTANT:
            return [values[0]] * rows, encoding, encs_seen
        if encoding == VECTOR_DICTIONARY:
            return [values[idx] for idx in sel_indices], encoding, encs_seen
        return values, encoding, encs_seen

    def vector(
        self,
        typ: LogicalType,
        rows: int,
        *,
        _depth: int = 0,
        _budget: list[int] | None = None,
    ) -> list[Any]:
        values, _, _ = self._vector_with_encoding(typ, rows, _depth=_depth, _budget=_budget)
        return values

    def chunk(self, *, _budget: list[int] | None = None) -> Chunk:
        if _budget is None:
            _budget = [MAX_CELLS]
        self.field(100)
        rows = self.uleb()
        if rows > MAX_CHUNK_ROWS:
            raise WireError(f"chunk rows {rows} exceeds max {MAX_CHUNK_ROWS}")
        self.field(101)
        col_count = self.uleb()
        if col_count == 0 or col_count > MAX_COLUMNS:
            raise WireError(f"invalid column count {col_count}")
        if rows * col_count > _budget[0]:
            raise WireError("result exceeds cell budget")
        types = [self.logical_type() for _ in range(col_count)]
        self.field(102)
        vec_count = self.uleb()
        if vec_count != col_count:
            raise WireError(f"column vector count mismatch {vec_count} != {col_count}")
        columns: list[list[Any]] = []
        constant_columns: set[int] = set()
        column_encodings: dict[int, int] = {}
        all_encodings: set[int] = set()
        for idx, t in enumerate(types):
            col, encoding, vec_encs = self._vector_with_encoding(t, rows, _depth=0, _budget=_budget)
            columns.append(col)
            column_encodings[idx] = encoding
            all_encodings.update(vec_encs)
            if encoding == VECTOR_CONSTANT:
                constant_columns.add(idx)
        self.end_object()
        return Chunk(
            rows=rows,
            types=types,
            columns=columns,
            constant_columns=constant_columns,
            column_encodings=column_encodings,
            all_encodings=all_encodings,
        )


def encode_message(message: Message) -> bytes:
    w = BinaryWriter()
    w.index_field(1, message.tag)
    w.text_field(2, message.connection)
    w.index_field(3, UNSET_INDEX if message.query is None else message.query)
    w.end_object()

    body = message.body
    if isinstance(body, Connect):
        w.text_field(1, body.token)
        w.text_field(2, body.version)
        w.text_field(3, body.platform)
        if body.minimum != 0:
            w.index_field(4, body.minimum)
        if body.maximum != 0:
            w.index_field(5, body.maximum)
        w.text_field(6, body.client_id)
        if body.heartbeat != 0:
            w.index_field(7, body.heartbeat)
    elif isinstance(body, Connected):
        w.text_field(1, body.version)
        w.text_field(2, body.platform)
        if body.protocol != 0:
            w.index_field(3, body.protocol)
        if body.heartbeat != 0:
            w.index_field(4, body.heartbeat)
    elif isinstance(body, Prepare):
        w.text_field(1, body.sql)
        w.query_id(2, body.query_uuid)
        if body.inline_rows is not None:
            w.index_field(3, body.inline_rows)
    elif isinstance(body, Prepared):
        if len(body.types) != len(body.names):
            raise WireError("Prepared result names and types differ")
        if body.types:
            w.index_field(1, len(body.types))
            for typ in body.types:
                w.logical_type(typ)
            w.index_field(2, len(body.names))
            for name in body.names:
                w.text(name)
        if body.more:
            w.field(3)
            w.bool(True)
        if body.chunks:
            if not body.types:
                raise WireError("inline chunks require column types")
            w.index_field(4, len(body.chunks))
            budget = [MAX_CELLS]
            for ch in body.chunks:
                if ch.types != body.types:
                    raise WireError("inline chunk schema mismatch")
                w.bool(True)
                w.field(300)
                w.chunk(ch, _budget=budget)
                w.end_object()
        w.query_id(5, body.query_uuid)
    elif isinstance(body, Fetch):
        w.query_id(1, body.query_uuid)
        if body.batch_index != 0:
            w.index_field(2, body.batch_index)
        if body.ack_index != 0:
            w.index_field(3, body.ack_index)
    elif isinstance(body, Fetched):
        if body.chunk_count != len(body.chunks):
            raise WireError("Fetched chunk_count mismatch")
        if body.chunk_count > MAX_CHUNKS:
            raise WireError(f"too many chunks in batch: {body.chunk_count}")
        if body.chunk_count > 0:
            w.index_field(1, body.chunk_count)
        if body.total_batches is not None:
            w.index_field(2, body.total_batches)
        if body.batch_index is not None:
            w.index_field(3, body.batch_index)
        w.end_object()
        budget = [MAX_CELLS]
        for ch in body.chunks:
            if body.types and ch.types != body.types:
                raise WireError("FETCH chunk schema mismatch")
            w.chunk(ch, _budget=budget)
        if len(w.buf) > MAX_MESSAGE_BYTES:
            raise WireError("message exceeds byte budget")
        return bytes(w.buf)
    elif isinstance(body, SendData):
        chunk_count = len(body.chunks)
        if chunk_count > MAX_CHUNKS:
            raise WireError(f"too many chunks in send_data: {chunk_count}")
        w.text_field(1, body.stream_id)
        if chunk_count > 0:
            w.index_field(2, chunk_count)
        if body.total_batches is not None:
            w.index_field(3, body.total_batches)
        if body.batch_index is not None:
            w.index_field(4, body.batch_index)
        w.end_object()
        budget = [MAX_CELLS]
        for ch in body.chunks:
            if body.types and ch.types != body.types:
                raise WireError("SEND_DATA chunk schema mismatch")
            w.chunk(ch, _budget=budget)
        if len(w.buf) > MAX_MESSAGE_BYTES:
            raise WireError("message exceeds byte budget")
        return bytes(w.buf)
    elif isinstance(body, SendDataResponse):
        w.index_field(1, UNSET_INDEX if body.accept_budget is None else body.accept_budget)
    elif isinstance(body, Cancel):
        w.query_id(1, body.query_uuid)
    elif isinstance(body, Ack):
        if body.query_uuid != QUERY_ID_ZERO:
            w.query_id(1, body.query_uuid)
    elif isinstance(body, (Disconnect, Heartbeat, Success)):
        pass
    elif isinstance(body, RemoteError):
        w.text_field(1, body.message)
        w.text_field(2, body.kind)
        if body.details:
            w.index_field(3, len(body.details))
            for k, v in body.details:
                w.field(0)
                w.text(k)
                w.field(1)
                w.text(v)
                w.end_object()
        if body.invalidates:
            w.field(4)
            w.bool(True)
    else:
        raise WireError(f"Encoding not implemented for {type(body).__name__}")

    w.end_object()
    if len(w.buf) > MAX_MESSAGE_BYTES:
        raise WireError("message exceeds byte budget")
    return bytes(w.buf)


def decode_message(data: bytes) -> Message:
    if len(data) > MAX_MESSAGE_BYTES:
        raise WireError("message exceeds byte budget")
    r = BinaryReader(data)
    r.field(1)
    tag = r.uleb()
    connection = r.optional_text(2)
    r.field(3)
    raw_query = r.uleb()
    query = None if raw_query == UNSET_INDEX else raw_query
    r.end_object()

    if tag == MSG_FETCH_RESPONSE:
        chunk_count = r.optional_index(1, 0)
        raw_total = r.optional_index(2, UNSET_INDEX)
        raw_index = r.optional_index(3, UNSET_INDEX)
        total_batches = None if raw_total == UNSET_INDEX else raw_total
        batch_index = None if raw_index == UNSET_INDEX else raw_index
        r.end_object()
        if chunk_count > MAX_CHUNKS:
            raise WireError(f"too many chunks in batch: {chunk_count}")
        chunks: list[Chunk] = []
        types: list[LogicalType] = []
        budget = [MAX_CELLS]
        for _ in range(chunk_count):
            chunk = r.chunk(_budget=budget)
            if not types:
                types = chunk.types
            elif types != chunk.types:
                raise WireError("chunk schema mismatch inside FETCH_RESPONSE")
            chunks.append(chunk)
        if r.pos != len(data):
            raise WireError(f"trailing bytes after FETCH_RESPONSE: {len(data) - r.pos}")
        return Message(
            body=Fetched(
                chunk_count=chunk_count,
                total_batches=total_batches,
                batch_index=batch_index,
                types=types,
                chunks=chunks,
            ),
            connection=connection,
            query=query,
        )

    if tag == MSG_SEND_DATA_REQUEST:
        stream_id = r.optional_text(1)
        chunk_count = r.optional_index(2, 0)
        raw_total = r.optional_index(3, UNSET_INDEX)
        raw_index = r.optional_index(4, UNSET_INDEX)
        total_batches = None if raw_total == UNSET_INDEX else raw_total
        batch_index = None if raw_index == UNSET_INDEX else raw_index
        r.end_object()
        if chunk_count > MAX_CHUNKS:
            raise WireError(f"too many chunks in send_data: {chunk_count}")
        chunks = []
        types = []
        budget = [MAX_CELLS]
        for _ in range(chunk_count):
            chunk = r.chunk(_budget=budget)
            if not types:
                types = chunk.types
            elif types != chunk.types:
                raise WireError("chunk schema mismatch inside SEND_DATA_REQUEST")
            chunks.append(chunk)
        if r.pos != len(data):
            raise WireError(f"trailing bytes after SEND_DATA_REQUEST: {len(data) - r.pos}")
        return Message(
            body=SendData(
                stream_id=stream_id,
                chunks=chunks,
                total_batches=total_batches,
                batch_index=batch_index,
                types=types,
            ),
            connection=connection,
            query=query,
        )

    body: Body
    if tag == MSG_CONNECTION_REQUEST:
        token = r.optional_text(1)
        version = r.optional_text(2)
        platform = r.optional_text(3)
        minimum = r.optional_index(4, 0)
        maximum = r.optional_index(5, 0)
        client_id = r.optional_text(6)
        heartbeat = r.optional_index(7, 0)
        body = Connect(
            token=token,
            version=version,
            platform=platform,
            minimum=minimum,
            maximum=maximum,
            client_id=client_id,
            heartbeat=heartbeat,
        )
    elif tag == MSG_CONNECTION_RESPONSE:
        version = r.optional_text(1)
        platform = r.optional_text(2)
        protocol = r.optional_index(3, 0)
        heartbeat = r.optional_index(4, 0)
        body = Connected(version=version, platform=platform, protocol=protocol, heartbeat=heartbeat)
    elif tag == MSG_PREPARE_REQUEST:
        sql = r.optional_text(1)
        qid = r.query_id(2)
        raw_inline = r.optional_index(3, UNSET_INDEX)
        inline_rows = None if raw_inline == UNSET_INDEX else raw_inline
        body = Prepare(sql=sql, query_uuid=qid, inline_rows=inline_rows)
    elif tag == MSG_PREPARE_RESPONSE:
        types: list[LogicalType] = []
        names: list[str] = []
        chunks: list[Chunk] = []
        if r.optional(1):
            count = r.uleb()
            if count > MAX_COLUMNS:
                raise WireError("too many columns")
            types = [r.logical_type() for _ in range(count)]
        if r.optional(2):
            count = r.uleb()
            if count > MAX_COLUMNS:
                raise WireError("too many names")
            names = [r.text() for _ in range(count)]
        if len(types) != len(names):
            raise WireError("result names and types differ")
        more = r.bool() if r.optional(3) else False
        if r.optional(4):
            count = r.uleb()
            if count > MAX_CHUNKS:
                raise WireError("too many inline chunks")
            budget = [MAX_CELLS]
            for _ in range(count):
                present = r.bool()
                if not present or not types:
                    raise WireError("missing DataChunk payload or schema")
                r.field(300)
                chunk = r.chunk(_budget=budget)
                r.end_object()
                if chunk.types != types:
                    raise WireError("inline chunk schema mismatch")
                chunks.append(chunk)
        qid = r.query_id(5)
        body = Prepared(types=types, names=names, more=more, chunks=chunks, query_uuid=qid)
    elif tag == MSG_FETCH_REQUEST:
        qid = r.query_id(1)
        batch_index = r.optional_index(2, 0)
        ack_index = r.optional_index(3, 0)
        body = Fetch(query_uuid=qid, batch_index=batch_index, ack_index=ack_index)
    elif tag == MSG_SUCCESS_RESPONSE:
        body = Success()
    elif tag == MSG_DISCONNECT_MESSAGE:
        body = Disconnect()
    elif tag == MSG_CANCEL_REQUEST:
        body = Cancel(query_uuid=r.query_id(1))
    elif tag == MSG_SEND_DATA_RESPONSE:
        raw_budget = r.optional_index(1, UNSET_INDEX)
        body = SendDataResponse(accept_budget=None if raw_budget == UNSET_INDEX else raw_budget)
    elif tag == MSG_ACKNOWLEDGEMENT:
        qid = r.query_id(1) if r.peek_field() == 1 else QUERY_ID_ZERO
        body = Ack(query_uuid=qid)
    elif tag == MSG_HEARTBEAT_REQUEST:
        body = Heartbeat()
    elif tag == MSG_ERROR_RESPONSE:
        msg = r.optional_text(1)
        kind = r.optional_text(2)
        details: list[tuple[str, str]] = []
        if r.optional(3):
            count = r.uleb()
            for _ in range(count):
                r.field(0)
                k = r.text()
                r.field(1)
                v = r.text()
                r.end_object()
                details.append((k, v))
        invalidates = r.bool() if r.optional(4) else False
        body = RemoteError(message=msg, kind=kind, details=details, invalidates=invalidates)
    else:
        raise WireError(f"unsupported Quack message tag {tag}")

    r.end_object()
    if r.pos != len(data):
        raise WireError(f"trailing bytes after message tag {tag}: {len(data) - r.pos}")
    return Message(body=body, connection=connection, query=query)


def encode_raw_logical_type(
    type_id: int,
    *,
    info_type: int | None = None,
    info_body: bytes = b"",
) -> bytes:
    """Construct raw LogicalType bytes (including unsupported or invalid metadata) for refusal tests."""
    w = BinaryWriter()
    w.index_field(100, type_id)
    if info_type is not None:
        w.field(101)
        w.bool(True)
        w.index_field(100, info_type)
        w.buf.extend(info_body)
        w.end_object()
    w.end_object()
    return bytes(w.buf)


def encode_prepared_with_raw_types(
    raw_types: list[bytes],
    names: list[str],
    query_uuid: QueryId,
    *,
    connection: str = "",
) -> bytes:
    """Build a PREPARE_RESPONSE carrying raw LogicalType payloads for refusal tests."""
    w = BinaryWriter()
    w.index_field(1, MSG_PREPARE_RESPONSE)
    w.text_field(2, connection)
    w.index_field(3, UNSET_INDEX)
    w.end_object()
    w.index_field(1, len(raw_types))
    for item in raw_types:
        w.buf.extend(item)
    w.index_field(2, len(names))
    for name in names:
        w.text(name)
    w.query_id(5, query_uuid)
    w.end_object()
    return bytes(w.buf)


def _extract_uuid(msg: Message | None) -> QueryId | None:
    if msg is None:
        return None
    b = msg.body
    if isinstance(b, (Prepare, Prepared, Fetch, Cancel, Ack)):
        return b.query_uuid
    return None


def decode_trace_record(
    req_bytes: bytes,
    resp_bytes: bytes,
    http_status: int,
    *,
    seq: int | None = None,
) -> dict[str, Any]:
    req_msg: Message | None = None
    resp_msg: Message | None = None
    decode_errors: list[str] = []

    try:
        req_msg = decode_message(req_bytes)
    except Exception as exc:  # noqa: BLE001
        decode_errors.append(f"request: {exc}")
    if http_status == 200:
        try:
            resp_msg = decode_message(resp_bytes)
        except Exception as exc:  # noqa: BLE001
            decode_errors.append(f"response: {exc}")

    req_tag = req_msg.tag if req_msg is not None else (req_bytes[2] if len(req_bytes) >= 3 else None)
    resp_tag = (
        resp_msg.tag
        if resp_msg is not None
        else (resp_bytes[2] if http_status == 200 and len(resp_bytes) >= 3 else None)
    )

    qid = _extract_uuid(req_msg) or _extract_uuid(resp_msg)
    req_body = req_msg.body if req_msg else None
    resp_body = resp_msg.body if resp_msg else None

    batch_index = resp_body.batch_index if isinstance(resp_body, Fetched) else None
    request_batch_index = req_body.batch_index if isinstance(req_body, Fetch) else None
    ack_index = req_body.ack_index if isinstance(req_body, Fetch) else None
    total_batches = resp_body.total_batches if isinstance(resp_body, Fetched) else None

    chunk_count: int | None = None
    row_count: int | None = None
    needs_more_fetch: bool | None = None
    if isinstance(resp_body, Fetched):
        chunk_count = resp_body.chunk_count
        row_count = sum(c.rows for c in resp_body.chunks)
    elif isinstance(resp_body, Prepared):
        chunk_count = len(resp_body.chunks)
        row_count = sum(c.rows for c in resp_body.chunks)
        needs_more_fetch = resp_body.more

    inline_rows = req_body.inline_rows if isinstance(req_body, Prepare) else None

    connection_id: str | None = None
    if resp_msg and resp_msg.connection:
        connection_id = resp_msg.connection
    elif req_msg and req_msg.connection:
        connection_id = req_msg.connection

    record: dict[str, Any] = {
        "seq": seq,
        "request_tag": req_tag,
        "response_tag": resp_tag,
        "request_name": MESSAGE_NAMES.get(req_tag, f"UNKNOWN({req_tag})") if req_tag is not None else None,
        "response_name": MESSAGE_NAMES.get(resp_tag, f"UNKNOWN({resp_tag})") if resp_tag is not None else None,
        "query_uuid": qid.to_dict() if qid is not None else None,
        "batch_index": batch_index,
        "request_batch_index": request_batch_index,
        "ack_index": ack_index,
        "total_batches": total_batches,
        "chunk_count": chunk_count,
        "row_count": row_count,
        "needs_more_fetch": needs_more_fetch,
        "inline_rows": inline_rows,
        "connection_id": connection_id,
        "client_query_id": req_msg.query if req_msg else None,
        "http": http_status,
    }
    if isinstance(resp_body, (Prepared, Fetched)):
        if resp_body.types:
            record["column_types"] = [type_name(t) for t in resp_body.types]
        if resp_body.chunks:
            record["chunk_encodings"] = [
                [ch.column_encodings.get(i, VECTOR_FLAT) for i in range(len(ch.types))]
                for ch in resp_body.chunks
            ]
            record["vector_encodings"] = sorted(
                {enc for ch in resp_body.chunks for enc in ch.all_encodings}
            )

    if isinstance(resp_body, RemoteError):
        record["error"] = {
            "kind": resp_body.kind,
            "message": resp_body.message,
            "details": [[k, v] for k, v in resp_body.details],
            "invalidates": resp_body.invalidates,
        }
    elif resp_tag == MSG_ERROR_RESPONSE:
        record["error"] = {"decode_failed": True, "raw_hex": resp_bytes.hex()}

    if decode_errors:
        record["decode_error"] = "; ".join(decode_errors)
    return record


@dataclass
class RpcExchange:
    request: Message
    response: Message
    request_bytes: bytes
    response_bytes: bytes
    http_status: int


class QuackWireClient:
    """Low-level Quack v3 HTTP client for protocol verification."""

    def __init__(self, host: str, port: int, timeout: float = 15.0) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.connection_id = ""
        self._next_query = 1

    def next_uuid(self) -> QueryId:
        seq = self._next_query
        self._next_query += 1
        return QueryId(0, seq)

    def send_raw(self, req_bytes: bytes, timeout: float | None = None) -> tuple[int, bytes]:
        conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout or self.timeout)
        try:
            conn.request(
                "POST",
                "/quack",
                body=req_bytes,
                headers={"Content-Type": MEDIA_TYPE, "Accept": MEDIA_TYPE},
            )
            resp = conn.getresponse()
            body = resp.read()
            return resp.status, body
        finally:
            conn.close()

    def exchange(self, msg: Message, timeout: float | None = None) -> RpcExchange:
        req_bytes = encode_message(msg)
        status, resp_bytes = self.send_raw(req_bytes, timeout=timeout)
        if status != 200:
            raise WireError(f"HTTP {status} for tag {msg.tag}: {resp_bytes[:200]!r}")
        resp_msg = decode_message(resp_bytes)
        return RpcExchange(
            request=msg,
            response=resp_msg,
            request_bytes=req_bytes,
            response_bytes=resp_bytes,
            http_status=status,
        )

    def connect(self, token: str, client_id: str = "", heartbeat: int = 60) -> RpcExchange:
        ex = self.exchange(
            Message(
                body=Connect(token=token, client_id=client_id, heartbeat=heartbeat),
            )
        )
        if isinstance(ex.response.body, Connected):
            self.connection_id = ex.response.connection
        return ex

    def prepare(
        self,
        sql: str,
        *,
        query_uuid: QueryId | None = None,
        inline_rows: int | None = None,
        client_query_id: int | None = None,
        timeout: float | None = None,
    ) -> RpcExchange:
        qid = query_uuid or self.next_uuid()
        return self.exchange(
            Message(
                connection=self.connection_id,
                query=client_query_id,
                body=Prepare(sql=sql, query_uuid=qid, inline_rows=inline_rows),
            ),
            timeout=timeout,
        )

    def fetch(
        self,
        query_uuid: QueryId,
        batch_index: int,
        ack_index: int = 0,
        *,
        timeout: float | None = None,
    ) -> RpcExchange:
        return self.exchange(
            Message(
                connection=self.connection_id,
                body=Fetch(query_uuid=query_uuid, batch_index=batch_index, ack_index=ack_index),
            ),
            timeout=timeout,
        )

    def send_data(
        self,
        stream_id: str,
        *,
        chunks: list[Chunk] | None = None,
        total_batches: int | None = None,
        batch_index: int | None = None,
        client_query_id: int | None = None,
        timeout: float | None = None,
    ) -> RpcExchange:
        chunk_list = [] if chunks is None else chunks
        types = chunk_list[0].types if chunk_list else []
        return self.exchange(
            Message(
                connection=self.connection_id,
                query=client_query_id,
                body=SendData(
                    stream_id=stream_id,
                    chunks=chunk_list,
                    total_batches=total_batches,
                    batch_index=batch_index,
                    types=types,
                ),
            ),
            timeout=timeout,
        )

    def cancel(self, query_uuid: QueryId, *, target_connection_id: str | None = None) -> RpcExchange:
        return self.exchange(
            Message(
                connection=self.connection_id if target_connection_id is None else target_connection_id,
                body=Cancel(query_uuid=query_uuid),
            )
        )

    def ack(self, query_uuid: QueryId) -> RpcExchange:
        return self.exchange(
            Message(
                connection=self.connection_id,
                body=Ack(query_uuid=query_uuid),
            )
        )

    def heartbeat(self) -> RpcExchange:
        return self.exchange(
            Message(
                connection=self.connection_id,
                body=Heartbeat(),
            )
        )

    def disconnect(self) -> RpcExchange:
        ex = self.exchange(
            Message(
                connection=self.connection_id,
                body=Disconnect(),
            )
        )
        if isinstance(ex.response.body, Success):
            self.connection_id = ""
        return ex
