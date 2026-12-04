"""Exact Quack v3 BinarySerializer wire codec and minimal HTTP RPC client."""

from __future__ import annotations

import http.client
import struct
from dataclasses import dataclass, field
from typing import Any

MEDIA_TYPE = "application/vnd.duckdb"
END_OBJECT = 0xFFFF
UNSET_INDEX = 0xFFFFFFFFFFFFFFFF
MAX_MESSAGE_BYTES = 8 * 1024 * 1024
MAX_COLUMNS = 256
MAX_CHUNKS = 64
MAX_CELLS = 524288
MAX_CHUNK_ROWS = 2048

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

TYPE_NAMES = {
    10: "Boolean",
    11: "TinyInt",
    12: "SmallInt",
    13: "Integer",
    14: "BigInt",
    15: "Date",
    16: "Time",
    19: "Timestamp",
    22: "Float",
    23: "Double",
    25: "Varchar",
    26: "Blob",
    28: "UTinyInt",
    29: "USmallInt",
    30: "UInteger",
    31: "UBigInt",
}

TYPE_WIDTHS = {
    10: 1,
    11: 1,
    28: 1,
    12: 2,
    29: 2,
    13: 4,
    30: 4,
    15: 4,
    22: 4,
    14: 8,
    31: 8,
    16: 8,
    19: 8,
    23: 8,
    25: 0,
    26: 0,
}

TYPE_INTEGER = 13


class WireError(Exception):
    """Raised when Quack wire serialization/deserialization fails."""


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


@dataclass
class Chunk:
    rows: int
    types: list[int]
    columns: list[list[Any]]


@dataclass
class Prepared:
    types: list[int]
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
    types: list[int] = field(default_factory=list)
    chunks: list[Chunk] = field(default_factory=list)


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


class BinaryWriter:
    def __init__(self) -> None:
        self.buf = bytearray()

    def fixed(self, value: int, size: int) -> None:
        self.buf.extend(int(value).to_bytes(size, "little", signed=False))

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

    def logical_type(self) -> int:
        self.field(100)
        type_id = self.uleb()
        if self.peek_field() == 101:
            raise WireError(f"unsupported logical type metadata for type {type_id}")
        self.end_object()
        if type_id not in TYPE_NAMES:
            raise WireError(f"unsupported logical type {type_id}")
        return type_id

    def vector(self, typ: int, rows: int) -> list[Any]:
        encoding = self.optional_index(90, 0)
        if encoding == 0:
            count = rows
        elif encoding == 2 and rows > 0:
            count = 1
        else:
            raise WireError(f"unsupported vector encoding {encoding} for rows={rows}")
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

        width = TYPE_WIDTHS[typ]
        values: list[Any] = []
        if width > 0:
            self.field(102)
            raw_len = self.uleb()
            if raw_len != count * width:
                raise WireError(f"incorrect fixed-width data size {raw_len} != {count * width}")
            for i in range(count):
                if typ == 10:  # Boolean
                    val_bits = self.fixed_u(1)
                    val: Any = bool(val_bits)
                elif typ == 22:  # Float
                    val = struct.unpack("<f", self.take(4))[0]
                elif typ == 23:  # Double
                    val = struct.unpack("<d", self.take(8))[0]
                elif typ in (28, 29, 30, 31):  # Unsigned
                    val = self.fixed_u(width)
                else:
                    val = self.fixed_s(width)
                values.append(val if is_valid(i) else None)
        else:
            self.field(107)
            byte_count = self.uleb()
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
                raw = self.take(item_len)
                if not is_valid(i):
                    values.append(None)
                elif typ == 25:
                    values.append(raw.decode("utf-8"))
                else:
                    values.append(raw)
        self.end_object()
        if encoding == 2:
            return [values[0]] * rows
        return values

    def chunk(self) -> Chunk:
        self.field(100)
        rows = self.uleb()
        if rows > MAX_CHUNK_ROWS:
            raise WireError(f"chunk rows {rows} exceeds max {MAX_CHUNK_ROWS}")
        self.field(101)
        col_count = self.uleb()
        if col_count == 0 or col_count > MAX_COLUMNS:
            raise WireError(f"invalid column count {col_count}")
        types = [self.logical_type() for _ in range(col_count)]
        self.field(102)
        vec_count = self.uleb()
        if vec_count != col_count:
            raise WireError(f"column vector count mismatch {vec_count} != {col_count}")
        columns = [self.vector(t, rows) for t in types]
        self.end_object()
        return Chunk(rows=rows, types=types, columns=columns)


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
    elif isinstance(body, Fetch):
        w.query_id(1, body.query_uuid)
        if body.batch_index != 0:
            w.index_field(2, body.batch_index)
        if body.ack_index != 0:
            w.index_field(3, body.ack_index)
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
        types: list[int] = []
        for _ in range(chunk_count):
            chunk = r.chunk()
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
        types: list[int] = []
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
            for _ in range(count):
                present = r.bool()
                if not present:
                    raise WireError("missing DataChunk payload")
                r.field(300)
                chunk = r.chunk()
                r.end_object()
                if types and chunk.types != types:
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
