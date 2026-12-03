///|
#derive(Eq, Debug)
pub(all) enum Type {
  Boolean
  TinyInt
  SmallInt
  Integer
  BigInt
  UTinyInt
  USmallInt
  UInteger
  UBigInt
  Float
  Double
  Varchar
  Blob
  Date
  Time
  Timestamp
}

///|
#derive(Eq, Debug)
pub(all) enum Value {
  Null
  Boolean(Bool)
  Signed(Int64)
  Unsigned(UInt64)
  Float(Float)
  Double(Double)
  Text(String)
  Binary(Bytes)
}

///|
#derive(Eq, Debug)
pub(all) struct Chunk {
  rows : Int32
  columns : Array[Array[Value]]
}

///|
#derive(Eq, Debug)
pub(all) struct QueryResult {
  types : Array[Type]
  names : Array[String]
  chunks : Array[Chunk]
  more : Bool
}

///|
fn Type::wire(self : Type) -> UInt64 {
  match self {
    Boolean => 10UL
    TinyInt => 11UL
    SmallInt => 12UL
    Integer => 13UL
    BigInt => 14UL
    Date => 15UL
    Time => 16UL
    Timestamp => 19UL
    Float => 22UL
    Double => 23UL
    Varchar => 25UL
    Blob => 26UL
    UTinyInt => 28UL
    USmallInt => 29UL
    UInteger => 30UL
    UBigInt => 31UL
  }
}

///|
fn Type::width(self : Type) -> Int32 {
  match self {
    Boolean | TinyInt | UTinyInt => 1
    SmallInt | USmallInt => 2
    Integer | UInteger | Date | Float => 4
    BigInt | UBigInt | Time | Timestamp | Double => 8
    Varchar | Blob => 0
  }
}

///|
fn Reader::logical_type(self : Reader) -> Type raise WireError {
  self.field(100)
  let id = self.uleb()
  if self.peek_field() == 101 {
    raise Unsupported("logical type metadata for type \{id}")
  }
  self.field(end_object)
  match id {
    10UL => Boolean
    11UL => TinyInt
    12UL => SmallInt
    13UL => Integer
    14UL => BigInt
    15UL => Date
    16UL => Time
    19UL => Timestamp
    22UL => Float
    23UL => Double
    25UL => Varchar
    26UL => Blob
    28UL => UTinyInt
    29UL => USmallInt
    30UL => UInteger
    31UL => UBigInt
    _ => raise Unsupported("logical type \{id}")
  }
}

///|
fn Writer::logical_type(self : Writer, typ : Type) -> Unit {
  self.index_field(100, typ.wire())
  self.field(end_object)
}

///|
fn signed(bits : UInt64, size : Int32) -> Int64 {
  let shift = 64 - size * 8
  (bits << shift).reinterpret_as_int64() >> shift
}

///|
fn scalar_from_bits(typ : Type, bits : UInt64) -> Value raise WireError {
  match typ {
    Boolean =>
      match bits {
        0UL => Boolean(false)
        1UL => Boolean(true)
        _ => raise Malformed("invalid BOOLEAN vector element")
      }
    Float => Float(Float::reinterpret_from_uint(bits.to_uint()))
    Double => Double(bits.reinterpret_as_double())
    UTinyInt | USmallInt | UInteger | UBigInt => Unsigned(bits)
    Varchar | Blob => raise Malformed("unexpected fixed-width value")
    _ => Signed(signed(bits, typ.width()))
  }
}

///|
fn scalar_bits(typ : Type, value : Value) -> UInt64 raise WireError {
  let width = typ.width()
  match (typ, value) {
    (_, Null) => 0UL
    (Boolean, Boolean(value)) => if value { 1UL } else { 0UL }
    (Float, Float(value)) => value.reinterpret_as_uint().to_uint64()
    (Double, Double(value)) => value.reinterpret_as_uint64()
    (UTinyInt | USmallInt | UInteger | UBigInt, Unsigned(value)) => {
      if width < 8 && value >> (width * 8) != 0UL {
        raise Malformed("unsigned value exceeds column width")
      }
      value
    }
    (
      TinyInt
      | SmallInt
      | Integer
      | BigInt
      | Date
      | Time
      | Timestamp,
      Signed(value),
    ) => {
      let bits = value.reinterpret_as_uint64()
      if signed(bits, width) != value {
        raise Malformed("signed value exceeds column width")
      }
      bits
    }
    _ => raise Malformed("value does not match column type")
  }
}

///|
fn Reader::vector(
  self : Reader,
  typ : Type,
  rows : Int32,
) -> Array[Value] raise WireError {
  let encoding = self.optional_index(90, 0UL)
  // A constant vector reuses the flat payload in the same object.
  let count = match encoding {
    0UL => rows
    2UL if rows > 0 => 1
    _ => raise Unsupported("vector encoding \{encoding}")
  }
  self.field(100)
  let mask = if self.bool() {
    self.field(101)
    let data = self.blob()
    if data.length() != (count + 63) / 64 * 8 {
      raise Malformed("incorrect validity bitmap size")
    }
    Some(data)
  } else {
    None
  }
  let valid = i => {
    match mask {
      None => true
      Some(bytes) => ((bytes[i / 8].to_int() >> (i % 8)) & 1) == 1
    }
  }
  let values = []
  let width = typ.width()
  if width > 0 {
    self.field(102)
    if self.count(max_message_bytes) != count * width {
      raise Malformed("incorrect fixed-width data size")
    }
    for i in 0..<count {
      let bits = self.fixed(width)
      values.push(if valid(i) { scalar_from_bits(typ, bits) } else { Null })
    }
  } else {
    self.field(107)
    let byte_count = self.count(max_message_bytes)
    self.field(108)
    if self.count(max_message_bytes) != count * 4 {
      raise Malformed("incorrect string lengths size")
    }
    let lengths = Array::make(count, 0)
    let mut remaining = byte_count
    for i in 0..<count {
      let length = self.fixed(4)
      if length > remaining.to_uint64() || (!valid(i) && length != 0UL) {
        raise Malformed("incorrect string data length")
      }
      lengths[i] = length.to_int()
      remaining -= lengths[i]
    }
    if remaining != 0 {
      raise Malformed("incorrect string data total")
    }
    self.field(109)
    if self.count(max_message_bytes) != byte_count {
      raise Malformed("incorrect string data size")
    }
    for i in 0..<count {
      let data = self.take(lengths[i])
      values.push(
        if !valid(i) {
          Null
        } else if typ == Varchar {
          Text(decode_utf8(data))
        } else {
          Binary(data.to_owned())
        },
      )
    }
  }
  self.field(end_object)
  if encoding == 2UL {
    Array::make(rows, values[0])
  } else {
    values
  }
}

///|
fn Writer::vector(
  self : Writer,
  typ : Type,
  values : Array[Value],
) -> Unit raise WireError {
  self.field(100)
  let has_null = values.any(value => value == Null)
  self.fixed(if has_null { 1UL } else { 0UL }, 1)
  if has_null {
    let size = (values.length() + 63) / 64 * 8
    self.index_field(101, size.to_uint64())
    for i in 0..<size {
      let mut byte = 255
      for bit in 0..<8 {
        let row = i * 8 + bit
        if row < values.length() && values[row] == Null {
          byte = byte ^ (1 << bit)
        }
      }
      self.fixed(byte.to_uint64(), 1)
    }
  }
  let width = typ.width()
  if width > 0 {
    self.index_field(102, (width * values.length()).to_uint64())
    for value in values {
      self.fixed(scalar_bits(typ, value), width)
    }
  } else {
    let strings = []
    let mut size = 0
    for value in values {
      let bytes = match (typ, value) {
        (_, Null) => b""
        (Varchar, Text(value)) => @utf8.encode(value)
        (Blob, Binary(value)) => value
        _ => raise Malformed("value does not match variable-width column type")
      }
      if bytes.length() > max_message_bytes - size - self.bytes.length() {
        raise Limit("string vector exceeds byte budget")
      }
      size += bytes.length()
      strings.push(bytes)
    }
    self.index_field(107, size.to_uint64())
    self.index_field(108, (strings.length() * 4).to_uint64())
    for bytes in strings {
      self.fixed(bytes.length().to_uint64(), 4)
    }
    self.index_field(109, size.to_uint64())
    for bytes in strings {
      for byte in bytes {
        self.bytes.push(byte)
      }
    }
  }
  self.field(end_object)
  if self.bytes.length() > max_message_bytes {
    raise Limit("message exceeds byte budget")
  }
}

///|
let max_columns : Int32 = 256

///|
let max_chunks : Int32 = 64

///|
let max_cells : Int32 = 524288

///|
let max_chunk_rows : Int32 = 2048

///|
fn Reader::chunk(
  self : Reader,
  expected : Array[Type]?,
  budget : Int32,
) -> (Array[Type], Chunk) raise WireError {
  self.field(100)
  let rows = self.count(max_chunk_rows)
  self.field(101)
  let count = self.count(max_columns)
  if count == 0 {
    raise Malformed("chunk has no columns")
  }
  if rows * count > budget {
    raise Limit("result exceeds cell budget")
  }
  let types = []
  for _ in 0..<count {
    types.push(self.logical_type())
  }
  if expected is Some(schema) && schema != types {
    raise Malformed("chunk schema mismatch")
  }
  self.field(102)
  if self.count(max_columns) != types.length() {
    raise Malformed("chunk column count mismatch")
  }
  let columns = []
  for typ in types {
    columns.push(self.vector(typ, rows))
  }
  self.field(end_object)
  (types, { rows, columns, })
}

///|
fn Writer::chunk(
  self : Writer,
  types : Array[Type],
  chunk : Chunk,
) -> Unit raise WireError {
  if chunk.rows < 0 ||
    chunk.rows > max_chunk_rows ||
    chunk.columns.length() != types.length() {
    raise Malformed("invalid chunk shape")
  }
  self.index_field(100, chunk.rows.to_uint64())
  self.index_field(101, types.length().to_uint64())
  for typ in types {
    self.logical_type(typ)
  }
  self.index_field(102, types.length().to_uint64())
  for index, column in chunk.columns {
    if column.length() != chunk.rows {
      raise Malformed("chunk column length mismatch")
    }
    self.vector(types[index], column)
  }
  self.field(end_object)
}
