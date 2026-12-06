///|
#derive(Eq, Debug)
pub(all) enum Type {
  SqlNull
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
  Decimal(Int32, Int32)
  Varchar
  Blob
  Date
  Time
  Timestamp
  Interval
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
  Decimal(Int64, UInt64)
  Text(String)
  Binary(Bytes)
  Interval(Int32, Int32, Int64)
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
let decimal_powers : Array[@bigint.BigInt] = {
  let powers = Array::make(39, @bigint.BigInt::from_int(1))
  let ten = @bigint.BigInt::from_int(10)
  for i in 1..<39 {
    powers[i] = powers[i - 1] * ten
  }
  powers
}

///|
fn validate_decimal(width : Int32, scale : Int32) -> Unit raise WireError {
  if width < 1 || width > 38 || scale < 0 || scale > width {
    raise Malformed("invalid DECIMAL(\{width}, \{scale})")
  }
}

///|
fn decimal_to_bigint(upper : Int64, lower : UInt64) -> @bigint.BigInt {
  (@bigint.BigInt::from_int64(upper) << 64) + @bigint.BigInt::from_uint64(lower)
}

///|
fn check_decimal_range(
  width : Int32,
  upper : Int64,
  lower : UInt64,
) -> Unit raise WireError {
  if decimal_to_bigint(upper, lower).abs() >= decimal_powers[width] {
    raise Malformed("decimal value exceeds DECIMAL(\{width}) range")
  }
}

///|
fn logical_type_info_name(info_type : UInt64) -> String {
  match info_type {
    0UL => "INVALID_TYPE_INFO"
    1UL => "GENERIC_TYPE_INFO"
    2UL => "DECIMAL_TYPE_INFO"
    3UL => "STRING_TYPE_INFO"
    4UL => "LIST_TYPE_INFO"
    5UL => "STRUCT_TYPE_INFO"
    6UL => "ENUM_TYPE_INFO"
    7UL => "UNBOUND_TYPE_INFO"
    8UL => "LEGACY_AGGREGATE_STATE_TYPE_INFO"
    9UL => "ARRAY_TYPE_INFO"
    10UL => "ANY_TYPE_INFO"
    11UL => "INTEGER_LITERAL_TYPE_INFO"
    12UL => "TEMPLATE_TYPE_INFO"
    13UL => "GEO_TYPE_INFO"
    _ => "unknown LogicalTypeInfoType \{info_type}"
  }
}

///|
fn Type::wire(self : Type) -> UInt64 {
  match self {
    SqlNull => 1UL
    Boolean => 10UL
    TinyInt => 11UL
    SmallInt => 12UL
    Integer => 13UL
    BigInt => 14UL
    Date => 15UL
    Time => 16UL
    Timestamp => 19UL
    Decimal(_, _) => 21UL
    Float => 22UL
    Double => 23UL
    Varchar => 25UL
    Blob => 26UL
    Interval => 27UL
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
    SqlNull | Integer | UInteger | Date | Float => 4
    BigInt | UBigInt | Time | Timestamp | Double => 8
    Decimal(width, _) =>
      if width <= 4 {
        2
      } else if width <= 9 {
        4
      } else if width <= 18 {
        8
      } else {
        16
      }
    Interval => 16
    Varchar | Blob => 0
  }
}

///|
fn Reader::logical_type(self : Reader) -> Type raise WireError {
  self.field(100)
  let id = self.uleb()
  let decimal_info : (Int32, Int32)? = if self.optional(101) && self.bool() {
    self.field(100)
    let info_type = self.uleb()
    if info_type != 2UL {
      let name = logical_type_info_name(info_type)
      if id == 21UL && info_type <= 13UL {
        raise Malformed("DECIMAL requires DECIMAL_TYPE_INFO, found \{name}")
      }
      raise Unsupported("logical type metadata \{name}")
    }
    if id != 21UL {
      raise Malformed("DECIMAL_TYPE_INFO for non-DECIMAL type \{id}")
    }
    let type_alias = self.optional_text(101)
    if type_alias != "" {
      raise Unsupported("logical type alias \{type_alias}")
    }
    if self.optional(103) && self.bool() {
      raise Unsupported("extension_info in LogicalTypeInfo")
    }
    let raw_width = self.optional_index(200, 0UL)
    let raw_scale = self.optional_index(201, 0UL)
    self.field(end_object)
    if raw_width < 1UL || raw_width > 38UL || raw_scale > raw_width {
      raise Malformed("invalid DECIMAL(\{raw_width}, \{raw_scale})")
    }
    Some((raw_width.to_int(), raw_scale.to_int()))
  } else {
    None
  }
  self.field(end_object)
  match id {
    1UL => SqlNull
    10UL => Boolean
    11UL => TinyInt
    12UL => SmallInt
    13UL => Integer
    14UL => BigInt
    15UL => Date
    16UL => Time
    19UL => Timestamp
    21UL =>
      match decimal_info {
        Some((width, scale)) => Decimal(width, scale)
        None => raise Malformed("DECIMAL type missing DecimalTypeInfo")
      }
    22UL => Float
    23UL => Double
    25UL => Varchar
    26UL => Blob
    27UL => Interval
    28UL => UTinyInt
    29UL => USmallInt
    30UL => UInteger
    31UL => UBigInt
    _ => raise Unsupported("logical type \{id}")
  }
}

///|
fn Writer::logical_type(self : Writer, typ : Type) -> Unit raise WireError {
  self.index_field(100, typ.wire())
  if typ is Decimal(width, scale) {
    validate_decimal(width, scale)
    self.field(101)
    self.fixed(1UL, 1)
    self.index_field(100, 2UL)
    self.index_field(200, width.to_uint64())
    if scale > 0 {
      self.index_field(201, scale.to_uint64())
    }
    self.field(end_object)
  }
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
    TinyInt | SmallInt | Integer | BigInt | Date | Time | Timestamp =>
      Signed(signed(bits, typ.width()))
    SqlNull | Decimal(_, _) | Interval | Varchar | Blob =>
      raise Malformed("unexpected fixed-width value")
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
fn Reader::fixed_scalar(
  self : Reader,
  typ : Type,
  width : Int32,
  is_valid : Bool,
) -> Value raise WireError {
  match typ {
    SqlNull => {
      ignore(self.take(4))
      if is_valid {
        raise Malformed("SQLNULL vector contains non-null element")
      }
      Null
    }
    Decimal(dec_width, _) =>
      if !is_valid {
        ignore(self.take(width))
        Null
      } else {
        let (upper, lower) = if width <= 8 {
          let val = signed(self.fixed(width), width)
          (if val < 0L { -1L } else { 0L }, val.reinterpret_as_uint64())
        } else {
          let lower = self.fixed(8)
          let upper = self.fixed(8).reinterpret_as_int64()
          (upper, lower)
        }
        check_decimal_range(dec_width, upper, lower)
        Decimal(upper, lower)
      }
    Interval =>
      if !is_valid {
        ignore(self.take(16))
        Null
      } else {
        let months = signed(self.fixed(4), 4).to_int()
        let days = signed(self.fixed(4), 4).to_int()
        let micros = self.fixed(8).reinterpret_as_int64()
        Interval(months, days, micros)
      }
    _ => {
      let bits = self.fixed(width)
      if is_valid {
        scalar_from_bits(typ, bits)
      } else {
        Null
      }
    }
  }
}

///|
fn Writer::fixed_zero(self : Writer, width : Int32) -> Unit {
  if width <= 8 {
    self.fixed(0UL, width)
  } else {
    self.fixed(0UL, 8)
    self.fixed(0UL, width - 8)
  }
}

///|
fn Writer::fixed_scalar(
  self : Writer,
  typ : Type,
  width : Int32,
  value : Value,
) -> Unit raise WireError {
  match (typ, value) {
    (SqlNull, Null) => self.fixed(0UL, 4)
    (SqlNull, _) => raise Malformed("value does not match SQLNULL column type")
    (Decimal(_, _), Null) => self.fixed_zero(width)
    (Decimal(dec_width, _), Decimal(upper, lower)) => {
      check_decimal_range(dec_width, upper, lower)
      if width <= 8 {
        self.fixed(lower, width)
      } else {
        self.fixed(lower, 8)
        self.fixed(upper.reinterpret_as_uint64(), 8)
      }
    }
    (Decimal(_, _), _) => raise Malformed("value does not match column type")
    (Interval, Null) => self.fixed_zero(16)
    (Interval, Interval(months, days, micros)) => {
      self.fixed(months.to_int64().reinterpret_as_uint64(), 4)
      self.fixed(days.to_int64().reinterpret_as_uint64(), 4)
      self.fixed(micros.reinterpret_as_uint64(), 8)
    }
    (Interval, _) => raise Malformed("value does not match column type")
    _ => self.fixed(scalar_bits(typ, value), width)
  }
}

///|
fn Reader::vector(
  self : Reader,
  typ : Type,
  rows : Int32,
) -> Array[Value] raise WireError {
  if typ is Decimal(dec_width, scale) {
    validate_decimal(dec_width, scale)
  }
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
      values.push(self.fixed_scalar(typ, width, valid(i)))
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
  if typ is Decimal(dec_width, scale) {
    validate_decimal(dec_width, scale)
  }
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
      self.fixed_scalar(typ, width, value)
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
