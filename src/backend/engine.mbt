///|
#derive(Debug)
pub suberror ExecutionError {
  Sql(String)
  Unsupported(String)
  Limit(String)
  Interrupted(String)
}

///|
pub fn to_wire_type(
  typ : @engine.LogicalType,
) -> @codec.Type raise ExecutionError {
  match typ {
    Boolean => Boolean
    TinyInt => TinyInt
    SmallInt => SmallInt
    Integer => Integer
    BigInt => BigInt
    UTinyInt => UTinyInt
    USmallInt => USmallInt
    UInteger => UInteger
    UBigInt => UBigInt
    Float => Float
    Double => Double
    Decimal(width, scale) => Decimal(width, scale)
    Varchar => Varchar
    Blob => Blob
    Date => Date
    Time => Time
    Timestamp => Timestamp
    Interval => Interval
    Null => SqlNull
    List(inner) => List(to_wire_type(inner))
    Struct(fields) => {
      if fields.is_empty() {
        raise Unsupported("empty STRUCT type")
      }
      let mapped = []
      for field in fields {
        mapped.push((field.name, to_wire_type(field.type_)))
      }
      Struct(mapped)
    }
    Map(key_type, value_type) =>
      Map(to_wire_type(key_type), to_wire_type(value_type))
    Tuple(_) =>
      raise Unsupported("engine result type Tuple (\{@debug.to_string(typ)})")
    _ => raise Unsupported("engine result type \{@debug.to_string(typ)}")
  }
}

///|
pub fn from_wire_type(
  typ : @codec.Type,
) -> @engine.LogicalType raise ExecutionError {
  match typ {
    Boolean => Boolean
    TinyInt => TinyInt
    SmallInt => SmallInt
    Integer => Integer
    BigInt => BigInt
    UTinyInt => UTinyInt
    USmallInt => USmallInt
    UInteger => UInteger
    UBigInt => UBigInt
    Float => Float
    Double => Double
    Decimal(width, scale) => Decimal(width, scale)
    Varchar => Varchar
    Blob => Blob
    Date => Date
    Time => Time
    Timestamp => Timestamp
    Interval => Interval
    SqlNull => Null
    List(inner) => List(from_wire_type(inner))
    Struct(fields) => {
      if fields.is_empty() {
        raise Unsupported("empty STRUCT type")
      }
      let mapped : Array[@engine.StructField] = []
      for field in fields {
        mapped.push({ name: field.0, type_: from_wire_type(field.1), })
      }
      Struct(mapped)
    }
    Map(key_type, value_type) =>
      Map(from_wire_type(key_type), from_wire_type(value_type))
  }
}

///|
fn charge_cell(remaining : Ref[Int32]) -> Unit raise ExecutionError {
  if remaining.val <= 0 {
    raise Limit("inline result exceeds cell or chunk budget")
  }
  remaining.val -= 1
}

///|
pub fn to_wire_value(
  typ : @codec.Type,
  value : @engine.Scalar,
  remaining : Ref[Int32],
) -> @codec.Value raise ExecutionError {
  charge_cell(remaining)
  match (typ, value) {
    (_, Null) => Null
    (Boolean, Bool(value)) => Boolean(value)
    (UTinyInt | USmallInt | UInteger | UBigInt, Int(value)) =>
      Unsigned(value.reinterpret_as_uint64())
    (TinyInt | SmallInt | Integer | BigInt, Int(value)) => Signed(value)
    (Float, Float(value)) => Float(value)
    (Double, Double(value)) => Double(value)
    (Decimal(_, expected_scale), Decimal(unscaled, actual_scale)) if expected_scale ==
      actual_scale => {
      let upper = (unscaled >> 64).to_int64()
      let lower = unscaled.to_uint64()
      if (@bigint.BigInt::from_int64(upper) << 64) +
        @bigint.BigInt::from_uint64(lower) !=
        unscaled {
        raise Limit("decimal value exceeds 128-bit range")
      }
      Decimal(upper, lower)
    }
    (Varchar, String(value)) => Text(value)
    (Blob, Blob(value)) => Binary(value)
    (Date, Date(value)) => Signed(value.to_int64())
    (Timestamp, Timestamp(value)) => Signed(value)
    (Time, Temporal(kind=TimeMicros, value~, ..)) => Signed(value)
    (Interval, Interval(iv)) => Interval(iv.months, iv.days, iv.micros)
    (List(inner), List(items)) => {
      let mapped = []
      for item in items {
        mapped.push(to_wire_value(inner, item, remaining))
      }
      List(mapped)
    }
    (Struct(fields), Struct(row_fields)) if row_fields.length() ==
      fields.length() => {
      let mapped = []
      for i in 0..<fields.length() {
        mapped.push(to_wire_value(fields[i].1, row_fields[i].1, remaining))
      }
      Struct(mapped)
    }
    (Map(key_type, value_type), Map(entries)) => {
      let mapped = []
      for entry in entries {
        // MAP child row uses 1 struct wrapper slot plus key & value slots.
        charge_cell(remaining)
        let key = to_wire_value(key_type, entry.0, remaining)
        if key == Null {
          raise Sql("MAP key cannot be NULL")
        }
        mapped.push((key, to_wire_value(value_type, entry.1, remaining)))
      }
      Map(mapped)
    }
    _ =>
      raise Unsupported(
        "engine value representation for \{@debug.to_string(typ)}",
      )
  }
}

///|
pub fn from_wire_value(
  typ : @engine.LogicalType,
  value : @codec.Value,
) -> @engine.Scalar raise ExecutionError {
  match (typ, value) {
    (_, Null) => Null
    (Boolean, Boolean(b)) => Bool(b)
    (TinyInt | SmallInt | Integer | BigInt, Signed(v)) => Int(v)
    (UTinyInt | USmallInt | UInteger | UBigInt, Unsigned(v)) =>
      Int(v.reinterpret_as_int64())
    (Float, Float(f)) => Float(f)
    (Double, Double(d)) => Double(d)
    (Decimal(_, scale), Decimal(upper, lower)) => {
      let unscaled = (@bigint.BigInt::from_int64(upper) << 64) +
        @bigint.BigInt::from_uint64(lower)
      Decimal(unscaled, scale)
    }
    (Varchar, Text(s)) => String(s)
    (Blob, Binary(b)) => Blob(b)
    (Date, Signed(v)) => Date(v.to_int())
    (Timestamp, Signed(v)) => Timestamp(v)
    (Time, Signed(v)) => Temporal(kind=TimeMicros, value=v, offset=0)
    (Interval, Interval(months, days, micros)) =>
      Interval({ months, days, micros, })
    (List(inner), List(items)) => {
      let mapped = []
      for item in items {
        mapped.push(from_wire_value(inner, item))
      }
      List(mapped)
    }
    (Struct(fields), Struct(values)) if fields.length() == values.length() => {
      let mapped = []
      for i in 0..<fields.length() {
        mapped.push(
          (fields[i].name, from_wire_value(fields[i].type_, values[i])),
        )
      }
      Struct(mapped)
    }
    (Map(key_type, value_type), Map(entries)) => {
      let mapped = []
      for entry in entries {
        mapped.push(
          (
            from_wire_value(key_type, entry.0),
            from_wire_value(value_type, entry.1),
          ),
        )
      }
      Map(mapped)
    }
    _ =>
      raise Unsupported(
        "wire value representation for \{@debug.to_string(typ)}",
      )
  }
}

///|
fn validate_sql_scope(sql : String) -> Unit raise ExecutionError {
  match @engine.parse_sql(sql) {
    Ok(Set(..) | Reset(..) | Pragma(..)) =>
      raise Unsupported("session settings require per-connection engine state")
    Ok(
      CreateTable(temp=true, ..)
      | CreateTableAs(temp=true, ..)
      | CreateView(temp=true, ..),
    ) =>
      raise Unsupported("temporary objects require per-connection engine state")
    Ok(_) => ()
    Err(@engine.NotSupported(feature~, detail~)) =>
      raise Unsupported("\{feature}: \{detail}")
    Err(error) => raise Sql(error.message())
  }
}

///|
pub fn map_engine_error(error : @engine.EngineError) -> ExecutionError {
  match error {
    @engine.Interrupted(message~) => Interrupted(message)
    @engine.NotSupported(feature~, detail~) =>
      Unsupported("\{feature}: \{detail}")
    _ => Sql(error.message())
  }
}

///|
pub fn convert_types(
  raw : Array[@engine.LogicalType],
) -> Array[@codec.Type] raise ExecutionError {
  let types = []
  for typ in raw {
    types.push(to_wire_type(typ))
  }
  types
}

///|
pub fn to_wire_chunk(
  types : Array[@codec.Type],
  chunk : @engine.Chunk,
  remaining : Ref[Int32],
) -> @codec.Chunk raise ExecutionError {
  let columns = []
  for index, column in chunk.columns {
    let values = []
    for row in 0..<chunk.row_count {
      values.push(to_wire_value(types[index], column.value_at(row), remaining))
    }
    columns.push(values)
  }
  { rows: chunk.row_count, columns, }
}

///|
pub fn from_wire_chunk(
  types : Array[@engine.LogicalType],
  chunk : @codec.Chunk,
) -> @engine.Chunk raise ExecutionError {
  if types.length() != chunk.columns.length() {
    raise Sql("chunk column count does not match schema")
  }
  let cols : Array[@engine.Column] = []
  for i in 0..<types.length() {
    let scalars : Array[@engine.Scalar] = []
    for value in chunk.columns[i] {
      scalars.push(from_wire_value(types[i], value))
    }
    cols.push(@engine.Column::nulls(types[i], 0).append(scalars))
  }
  match @engine.Chunk::make(types, cols) {
    Ok(engine_chunk) => engine_chunk
    Err(msg) => raise Sql(msg)
  }
}

///|
pub struct ResultStream {
  priv inner : @engine.QueryStream
  priv types : Array[@codec.Type]
  priv names : Array[String]
}

///|
pub fn ResultStream::names(self : ResultStream) -> Array[String] {
  self.names.copy()
}

///|
pub fn ResultStream::types(self : ResultStream) -> Array[@codec.Type] {
  self.types.copy()
}

///|
pub fn ResultStream::cancel(self : ResultStream) -> Unit {
  self.inner.cancel()
}

///|
pub fn ResultStream::close(self : ResultStream) -> Unit {
  self.inner.close()
}

///|
pub fn ResultStream::is_finished(self : ResultStream) -> Bool {
  self.inner.is_finished()
}

///|
pub fn ResultStream::next_chunk(
  self : ResultStream,
) -> @codec.Chunk? raise ExecutionError {
  while true {
    let maybe_chunk = self.inner.next_chunk() catch {
      error => raise map_engine_error(error)
    }
    match maybe_chunk {
      None => return None
      Some(chunk) => {
        if chunk.row_count == 0 {
          continue
        }
        let remaining : Ref[Int32] = Ref(524288)
        return Some(to_wire_chunk(self.types, chunk, remaining))
      }
    }
  }
  None
}

///|
fn normalize_empty_schema(
  sql : String,
  names : Array[String],
  types : Array[@codec.Type],
) -> (Array[String], Array[@codec.Type]) {
  if !names.is_empty() || !types.is_empty() {
    return (names, types)
  }
  match @engine.parse_sql(sql) {
    Ok(
      BeginTransaction
      | CommitTransaction
      | RollbackTransaction
      | Set(..)
      | Reset(..)
      | Pragma(..),
    ) => (["Success"], [@codec.Type::Boolean])
    _ => (["Count"], [@codec.Type::BigInt])
  }
}

///|
pub fn open_stream_on(
  conn : @engine.Connection,
  sql : String,
  cancel~ : @engine.CancelToken? = None,
) -> ResultStream raise ExecutionError {
  let inner = match conn.open_query(sql, cancel~) {
    Ok(stream) => stream
    Err(error) => raise map_engine_error(error)
  }
  errdefer inner.close()
  let raw_types = convert_types(inner.types())
  let raw_names = inner.names()
  let (names, types) = normalize_empty_schema(sql, raw_names, raw_types)
  { inner, types, names, }
}

///|
pub fn open_stream(
  db : @engine.Database,
  sql : String,
  cancel~ : @engine.CancelToken? = None,
) -> ResultStream raise ExecutionError {
  validate_sql_scope(sql)
  let inner = match db.open_query(sql, cancel~) {
    Ok(stream) => stream
    Err(error) => raise map_engine_error(error)
  }
  errdefer inner.close()
  let raw_types = convert_types(inner.types())
  let raw_names = inner.names()
  let (names, types) = normalize_empty_schema(sql, raw_names, raw_types)
  { inner, types, names, }
}

///|
pub fn execute_on(
  conn : @engine.Connection,
  sql : String,
) -> @codec.QueryResult raise ExecutionError {
  let output = match conn.execute(sql) {
    Ok(output) => output
    Err(error) => raise map_engine_error(error)
  }
  let raw_types = convert_types(output.types)
  let (names, types) = normalize_empty_schema(sql, output.names, raw_types)
  let chunks = []
  let remaining : Ref[Int32] = Ref(524288)
  for chunk in output.chunks {
    if chunk.row_count == 0 {
      continue
    }
    if chunks.length() >= 64 {
      raise Limit("inline result exceeds cell or chunk budget")
    }
    chunks.push(to_wire_chunk(types, chunk, remaining))
  }
  { types, names, chunks, more: false, }
}

///|
pub fn execute(
  db : @engine.Database,
  sql : String,
) -> @codec.QueryResult raise ExecutionError {
  validate_sql_scope(sql)
  let output = match db.execute(sql) {
    Ok(output) => output
    Err(error) => raise map_engine_error(error)
  }
  let types = convert_types(output.types)
  let chunks = []
  let remaining : Ref[Int32] = Ref(524288)
  for chunk in output.chunks {
    if chunk.row_count == 0 {
      continue
    }
    if chunks.length() >= 64 {
      raise Limit("inline result exceeds cell or chunk budget")
    }
    chunks.push(to_wire_chunk(types, chunk, remaining))
  }
  { types, names: output.names, chunks, more: false, }
}

///|
pub fn new_database() -> @engine.Database {
  @engine.Database::new()
}

///|
pub fn open_connection(db : @engine.Database) -> @engine.Connection {
  db.connect()
}
