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
  List(Type)
  Struct(Array[(String, Type)])
  Map(Type, Type)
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
  List(Array[Value])
  Struct(Array[Value])
  Map(Array[(Value, Value)])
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
fn unsupported_logical_type_name(id : UInt64) -> String? {
  match id {
    104UL => Some("ENUM")
    107UL => Some("UNION")
    108UL => Some("ARRAY")
    109UL => Some("VARIANT")
    110UL => Some("TUPLE")
    _ => None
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
    Struct(_) => 100UL
    List(_) => 101UL
    Map(_, _) => 102UL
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
    Varchar | Blob | List(_) | Struct(_) | Map(_, _) => 0
  }
}

///|
fn validate_type_depth(typ : Type, depth : Int32) -> Unit raise WireError {
  if depth > max_nesting_depth {
    raise Limit("logical type nesting exceeds limit")
  }
  match typ {
    Decimal(width, scale) => validate_decimal(width, scale)
    List(child) => validate_type_depth(child, depth + 1)
    Struct(fields) => {
      if fields.is_empty() {
        raise Malformed("STRUCT type must have at least one field")
      }
      if fields.length() > max_columns {
        raise Limit("STRUCT field count exceeds limit")
      }
      for field in fields {
        validate_type_depth(field.1, depth + 1)
      }
    }
    Map(key_type, value_type) =>
      validate_type_depth(
        Struct([("key", key_type), ("value", value_type)]),
        depth + 1,
      )
    _ => ()
  }
}

///|
fn Reader::logical_type_depth(
  self : Reader,
  depth : Int32,
) -> Type raise WireError {
  if depth > max_nesting_depth {
    raise Limit("logical type nesting exceeds limit")
  }
  self.field(100)
  let id = self.uleb()
  let parsed_info : Type? = if self.optional(101) && self.bool() {
    self.field(100)
    let info_type = self.uleb()
    let info_name = logical_type_info_name(info_type)
    if unsupported_logical_type_name(id) is Some(name) {
      raise Unsupported("logical type \{name} (\{id}) metadata \{info_name}")
    }
    let expected_info : UInt64? = match id {
      21UL => Some(2UL)
      100UL => Some(5UL)
      101UL | 102UL => Some(4UL)
      1UL
      | 10UL
      | 11UL
      | 12UL
      | 13UL
      | 14UL
      | 15UL
      | 16UL
      | 19UL
      | 22UL
      | 23UL
      | 25UL
      | 26UL
      | 27UL
      | 28UL
      | 29UL
      | 30UL
      | 31UL => None
      _ => raise Unsupported("logical type \{id} metadata \{info_name}")
    }
    if expected_info != Some(info_type) {
      match (id, info_type) {
        (21UL, _) if info_type <= 13UL =>
          raise Malformed(
            "DECIMAL requires DECIMAL_TYPE_INFO, found \{info_name}",
          )
        (100UL, _) if info_type <= 13UL =>
          raise Malformed(
            "STRUCT requires STRUCT_TYPE_INFO, found \{info_name}",
          )
        (101UL | 102UL, _) if info_type <= 13UL =>
          raise Malformed(
            "LIST/MAP requires LIST_TYPE_INFO, found \{info_name}",
          )
        (_, 2UL) =>
          raise Malformed("DECIMAL_TYPE_INFO for non-DECIMAL type \{id}")
        (_, 4UL) =>
          raise Malformed("LIST_TYPE_INFO for non-LIST/MAP type \{id}")
        (_, 5UL) =>
          raise Malformed("STRUCT_TYPE_INFO for non-STRUCT type \{id}")
        _ => raise Unsupported("logical type metadata \{info_name}")
      }
    }
    let type_alias = self.optional_text(101)
    if type_alias != "" {
      raise Unsupported("logical type alias \{type_alias}")
    }
    if self.optional(103) && self.bool() {
      raise Unsupported("extension_info in LogicalTypeInfo")
    }
    let result : Type = match info_type {
      2UL => {
        let raw_width = self.optional_index(200, 0UL)
        let raw_scale = self.optional_index(201, 0UL)
        if raw_width < 1UL || raw_width > 38UL || raw_scale > raw_width {
          raise Malformed("invalid DECIMAL(\{raw_width}, \{raw_scale})")
        }
        Decimal(raw_width.to_int(), raw_scale.to_int())
      }
      4UL => {
        self.field(200)
        let child_type = self.logical_type_depth(depth + 1)
        if id == 101UL {
          List(child_type)
        } else {
          match child_type {
            Struct([("key", key_type), ("value", value_type)]) =>
              Map(key_type, value_type)
            _ => raise Malformed("MAP type requires STRUCT(key, value) child")
          }
        }
      }
      5UL => {
        let field_count = if self.optional(200) {
          self.count(max_columns)
        } else {
          0
        }
        if field_count == 0 {
          raise Malformed("STRUCT type must have at least one field")
        }
        let fields = []
        for _ in 0..<field_count {
          let name = self.optional_text(0)
          self.field(1)
          let field_type = self.logical_type_depth(depth + 1)
          self.field(end_object)
          fields.push((name, field_type))
        }
        Struct(fields)
      }
      _ => abort("unreachable")
    }
    self.field(end_object)
    Some(result)
  } else {
    None
  }
  self.field(end_object)
  match (id, parsed_info) {
    (1UL, None) => SqlNull
    (10UL, None) => Boolean
    (11UL, None) => TinyInt
    (12UL, None) => SmallInt
    (13UL, None) => Integer
    (14UL, None) => BigInt
    (15UL, None) => Date
    (16UL, None) => Time
    (19UL, None) => Timestamp
    (21UL, Some(typ)) => typ
    (21UL, None) => raise Malformed("DECIMAL type missing DecimalTypeInfo")
    (22UL, None) => Float
    (23UL, None) => Double
    (25UL, None) => Varchar
    (26UL, None) => Blob
    (27UL, None) => Interval
    (28UL, None) => UTinyInt
    (29UL, None) => USmallInt
    (30UL, None) => UInteger
    (31UL, None) => UBigInt
    (100UL, Some(typ)) => typ
    (100UL, None) => raise Malformed("STRUCT type missing StructTypeInfo")
    (101UL | 102UL, Some(typ)) => typ
    (101UL | 102UL, None) =>
      raise Malformed("LIST/MAP type missing ListTypeInfo")
    _ =>
      match unsupported_logical_type_name(id) {
        Some(name) => raise Unsupported("logical type \{name} (\{id})")
        None => raise Unsupported("logical type \{id}")
      }
  }
}

///|
fn Reader::logical_type(self : Reader) -> Type raise WireError {
  self.logical_type_depth(0)
}

///|
fn Writer::write_logical_type(
  self : Writer,
  typ : Type,
) -> Unit raise WireError {
  self.index_field(100, typ.wire())
  match typ {
    Decimal(width, scale) => {
      self.field(101)
      self.fixed(1UL, 1)
      self.index_field(100, 2UL)
      self.index_field(200, width.to_uint64())
      if scale > 0 {
        self.index_field(201, scale.to_uint64())
      }
      self.field(end_object)
    }
    List(child) => {
      self.field(101)
      self.fixed(1UL, 1)
      self.index_field(100, 4UL)
      self.field(200)
      self.write_logical_type(child)
      self.field(end_object)
    }
    Map(key_type, value_type) => {
      self.field(101)
      self.fixed(1UL, 1)
      self.index_field(100, 4UL)
      self.field(200)
      self.write_logical_type(
        Struct([("key", key_type), ("value", value_type)]),
      )
      self.field(end_object)
    }
    Struct(fields) => {
      self.field(101)
      self.fixed(1UL, 1)
      self.index_field(100, 5UL)
      self.index_field(200, fields.length().to_uint64())
      for field in fields {
        self.field(0)
        self.blob(@utf8.encode(field.0)[:])
        self.field(1)
        self.write_logical_type(field.1)
        self.field(end_object)
      }
      self.field(end_object)
    }
    _ => ()
  }
  self.field(end_object)
}

///|
fn Writer::logical_type(self : Writer, typ : Type) -> Unit raise WireError {
  validate_type_depth(typ, 0)
  self.write_logical_type(typ)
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
    SqlNull
    | Decimal(_, _)
    | Interval
    | Varchar
    | Blob
    | List(_)
    | Struct(_)
    | Map(_, _) => raise Malformed("unexpected fixed-width value")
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
fn list_child_type(typ : Type) -> Type {
  match typ {
    List(child) => child
    Map(key_type, val_type) => Struct([("key", key_type), ("value", val_type)])
    _ => abort("unreachable")
  }
}

///|
fn Reader::read_vector(
  self : Reader,
  typ : Type,
  rows : Int32,
  remaining : Ref[Int32],
  depth : Int32,
  scale : Int32,
) -> Array[Value] raise WireError {
  if depth > max_nesting_depth {
    raise Limit("vector nesting exceeds limit")
  }
  if typ is Decimal(dec_width, dec_scale) {
    validate_decimal(dec_width, dec_scale)
  }
  let expanded = rows.to_int64() * scale.to_int64()
  if expanded > remaining.val.to_int64() {
    raise Limit("result exceeds cell budget")
  }
  remaining.val -= expanded.to_int()
  let encoding = self.optional_index(90, 0UL)
  // A constant vector reuses the flat payload in the same object.
  let count = match encoding {
    0UL => rows
    2UL if rows > 0 => 1
    _ => raise Unsupported("vector encoding \{encoding}")
  }
  let child_scale = if encoding == 2UL { expanded.to_int() } else { scale }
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
  match typ {
    Struct(fields) => {
      if fields.is_empty() {
        raise Malformed("STRUCT type must have at least one field")
      }
      self.field(103)
      let child_count = self.uleb()
      if child_count != fields.length().to_uint64() {
        raise Malformed("STRUCT child vector count mismatch")
      }
      let child_columns = []
      for field in fields {
        child_columns.push(
          self.read_vector(field.1, count, remaining, depth + 1, child_scale),
        )
      }
      for i in 0..<count {
        if !valid(i) {
          values.push(Null)
        } else {
          values.push(
            Struct(Array::makei(fields.length(), k => child_columns[k][i])),
          )
        }
      }
    }
    List(_) | Map(_, _) => {
      self.field(104)
      let list_size = self.count(max_cells)
      if list_size.to_int64() * child_scale.to_int64() >
        remaining.val.to_int64() {
        raise Limit("result exceeds cell budget")
      }
      self.field(105)
      let entry_count = self.uleb()
      if entry_count != count.to_uint64() {
        raise Malformed("list entry count mismatch")
      }
      let entries : Array[(Int32, Int32)] = []
      let limit = list_size.to_uint64()
      let mut total_slice_elements : Int64 = 0L
      for i in 0..<count {
        self.field(100)
        let offset = self.uleb()
        self.field(101)
        let length = self.uleb()
        self.field(end_object)
        if valid(i) {
          if offset > limit || length > limit - offset {
            raise Malformed("list entry out of range")
          }
          let len = length.to_int()
          total_slice_elements += len.to_int64()
          if total_slice_elements * child_scale.to_int64() >
            remaining.val.to_int64() {
            raise Limit("result exceeds cell budget")
          }
          entries.push((offset.to_int(), len))
        } else {
          entries.push((0, 0))
        }
      }
      let next_scale = if list_size == 0 {
        child_scale
      } else {
        let diff = Array::make(list_size + 1, 0)
        for i in 0..<count {
          if valid(i) {
            let (off, len) = entries[i]
            if len > 0 {
              diff[off] += 1
              diff[off + len] -= 1
            }
          }
        }
        let mut cur = 0
        let mut max_ref = 0
        for j in 0..<list_size {
          cur += diff[j]
          if cur > max_ref {
            max_ref = cur
          }
        }
        let mult = if max_ref > 1 { max_ref } else { 1 }
        let scaled = child_scale.to_int64() * mult.to_int64()
        if scaled > (max_cells + 1).to_int64() {
          max_cells + 1
        } else {
          scaled.to_int()
        }
      }
      if list_size > 0 &&
        list_size.to_int64() * next_scale.to_int64() > remaining.val.to_int64() {
        raise Limit("result exceeds cell budget")
      }
      self.field(106)
      let child_values = self.read_vector(
        list_child_type(typ),
        list_size,
        remaining,
        depth + 1,
        next_scale,
      )
      for i in 0..<count {
        if !valid(i) {
          values.push(Null)
        } else {
          let (offset, length) = entries[i]
          match typ {
            List(_) =>
              values.push(
                List(Array::makei(length, j => child_values[offset + j])),
              )
            Map(_, _) => {
              let pairs = []
              for j in 0..<length {
                match child_values[offset + j] {
                  Struct([key, val]) => {
                    if key == Null {
                      raise Malformed("MAP key cannot be NULL")
                    }
                    pairs.push((key, val))
                  }
                  _ =>
                    raise Malformed(
                      "MAP entry must be a non-null STRUCT(key, value)",
                    )
                }
              }
              values.push(Map(pairs))
            }
            _ => abort("unreachable")
          }
        }
      }
    }
    Varchar | Blob => {
      self.field(107)
      let byte_count = self.count(max_message_bytes)
      self.field(108)
      if self.count(max_message_bytes) != count * 4 {
        raise Malformed("incorrect string lengths size")
      }
      let lengths = Array::make(count, 0)
      let mut bytes_left = byte_count
      for i in 0..<count {
        let length = self.fixed(4)
        if length > bytes_left.to_uint64() || (!valid(i) && length != 0UL) {
          raise Malformed("incorrect string data length")
        }
        lengths[i] = length.to_int()
        bytes_left -= lengths[i]
      }
      if bytes_left != 0 {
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
    _ => {
      let width = typ.width()
      self.field(102)
      if self.count(max_message_bytes) != count * width {
        raise Malformed("incorrect fixed-width data size")
      }
      for i in 0..<count {
        values.push(self.fixed_scalar(typ, width, valid(i)))
      }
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
fn Reader::vector(
  self : Reader,
  typ : Type,
  rows : Int32,
  budget? : Ref[Int32],
) -> Array[Value] raise WireError {
  let remaining = match budget {
    Some(r) => r
    None => Ref(max_cells)
  }
  self.read_vector(typ, rows, remaining, 0, 1)
}

///|
fn Writer::write_vector(
  self : Writer,
  typ : Type,
  values : Array[Value],
  remaining : Ref[Int32],
  depth : Int32,
) -> Unit raise WireError {
  if depth > max_nesting_depth {
    raise Limit("vector nesting exceeds limit")
  }
  if values.length() > remaining.val {
    raise Limit("result exceeds cell budget")
  }
  remaining.val -= values.length()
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
  match typ {
    Struct(fields) => {
      let child_cols = Array::makei(fields.length(), _ => [])
      for value in values {
        match value {
          Null =>
            for k in 0..<fields.length() {
              child_cols[k].push(Null)
            }
          Struct(row_values) => {
            if row_values.length() != fields.length() {
              raise Malformed("STRUCT field count mismatch")
            }
            for k in 0..<fields.length() {
              child_cols[k].push(row_values[k])
            }
          }
          _ => raise Malformed("value does not match STRUCT column type")
        }
      }
      self.index_field(103, fields.length().to_uint64())
      for k in 0..<fields.length() {
        self.write_vector(fields[k].1, child_cols[k], remaining, depth + 1)
      }
    }
    List(_) | Map(_, _) => {
      let entries : Array[(Int32, Int32)] = []
      let flat_children : Array[Value] = []
      for value in values {
        match (typ, value) {
          (_, Null) => entries.push((0, 0))
          (List(_), List(items)) => {
            let offset = flat_children.length()
            if items.length() > max_cells - offset {
              raise Limit("list vector exceeds cell budget")
            }
            for item in items {
              flat_children.push(item)
            }
            entries.push((offset, items.length()))
          }
          (Map(_, _), Map(pairs)) => {
            let offset = flat_children.length()
            if pairs.length() > max_cells - offset {
              raise Limit("map vector exceeds cell budget")
            }
            for pair in pairs {
              if pair.0 == Null {
                raise Malformed("MAP key cannot be NULL")
              }
              flat_children.push(Struct([pair.0, pair.1]))
            }
            entries.push((offset, pairs.length()))
          }
          _ => raise Malformed("value does not match LIST/MAP column type")
        }
      }
      self.index_field(104, flat_children.length().to_uint64())
      self.index_field(105, entries.length().to_uint64())
      for entry in entries {
        self.index_field(100, entry.0.to_uint64())
        self.index_field(101, entry.1.to_uint64())
        self.field(end_object)
      }
      if self.bytes.length() > max_message_bytes {
        raise Limit("message exceeds byte budget")
      }
      self.field(106)
      self.write_vector(
        list_child_type(typ),
        flat_children,
        remaining,
        depth + 1,
      )
    }
    Varchar | Blob => {
      let strings = []
      let mut size = 0
      for value in values {
        let bytes = match (typ, value) {
          (_, Null) => b""
          (Varchar, Text(value)) => @utf8.encode(value)
          (Blob, Binary(value)) => value
          _ =>
            raise Malformed("value does not match variable-width column type")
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
    _ => {
      let width = typ.width()
      self.index_field(102, (width * values.length()).to_uint64())
      for value in values {
        self.fixed_scalar(typ, width, value)
      }
    }
  }
  self.field(end_object)
  if self.bytes.length() > max_message_bytes {
    raise Limit("message exceeds byte budget")
  }
}

///|
fn Writer::vector(
  self : Writer,
  typ : Type,
  values : Array[Value],
  budget? : Ref[Int32],
) -> Unit raise WireError {
  let remaining = match budget {
    Some(r) => r
    None => {
      validate_type_depth(typ, 0)
      Ref(max_cells)
    }
  }
  self.write_vector(typ, values, remaining, 0)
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
let max_nesting_depth : Int32 = 16

///|
fn Reader::chunk(
  self : Reader,
  expected : Array[Type]?,
  budget : Int32,
  shared_budget? : Ref[Int32],
) -> (Array[Type], Chunk) raise WireError {
  let remaining = match shared_budget {
    Some(r) => r
    None => Ref(budget)
  }
  self.field(100)
  let rows = self.count(max_chunk_rows)
  self.field(101)
  let count = self.count(max_columns)
  if count == 0 {
    raise Malformed("chunk has no columns")
  }
  if rows.to_int64() * count.to_int64() > remaining.val.to_int64() {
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
    columns.push(self.vector(typ, rows, budget=remaining))
  }
  self.field(end_object)
  (types, { rows, columns, })
}

///|
fn Writer::chunk(
  self : Writer,
  types : Array[Type],
  chunk : Chunk,
  shared_budget? : Ref[Int32],
) -> Unit raise WireError {
  if chunk.rows < 0 ||
    chunk.rows > max_chunk_rows ||
    chunk.columns.length() != types.length() {
    raise Malformed("invalid chunk shape")
  }
  let remaining = match shared_budget {
    Some(r) => r
    None => Ref(max_cells)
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
    self.vector(types[index], column, budget=remaining)
  }
  self.field(end_object)
}
