///|
#derive(Debug)
pub suberror ExecutionError {
  Sql(String)
  Unsupported(String)
  Limit(String)
  Interrupted(String)
}

///|
fn wire_type(typ : @engine.LogicalType) -> @codec.Type raise ExecutionError {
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
    List(inner) => List(wire_type(inner))
    Struct(fields) => {
      if fields.is_empty() {
        raise Unsupported("empty STRUCT type")
      }
      let mapped = []
      for field in fields {
        mapped.push((field.name, wire_type(field.type_)))
      }
      Struct(mapped)
    }
    Map(key_type, value_type) => Map(wire_type(key_type), wire_type(value_type))
    Tuple(_) =>
      raise Unsupported("engine result type Tuple (\{@debug.to_string(typ)})")
    _ => raise Unsupported("engine result type \{@debug.to_string(typ)}")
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
fn wire_value(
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
        mapped.push(wire_value(inner, item, remaining))
      }
      List(mapped)
    }
    (Struct(fields), Struct(row_fields)) if row_fields.length() ==
      fields.length() => {
      let mapped = []
      for i in 0..<fields.length() {
        mapped.push(wire_value(fields[i].1, row_fields[i].1, remaining))
      }
      Struct(mapped)
    }
    (Map(key_type, value_type), Map(entries)) => {
      let mapped = []
      for entry in entries {
        // MAP child row uses 1 struct wrapper slot plus key & value slots.
        charge_cell(remaining)
        let key = wire_value(key_type, entry.0, remaining)
        if key == Null {
          raise Sql("MAP key cannot be NULL")
        }
        mapped.push((key, wire_value(value_type, entry.1, remaining)))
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
fn map_engine_error(error : @engine.EngineError) -> ExecutionError {
  match error {
    @engine.Interrupted(message~) => Interrupted(message)
    @engine.NotSupported(feature~, detail~) =>
      Unsupported("\{feature}: \{detail}")
    _ => Sql(error.message())
  }
}

///|
fn convert_types(
  raw : Array[@engine.LogicalType],
) -> Array[@codec.Type] raise ExecutionError {
  let types = []
  for typ in raw {
    types.push(wire_type(typ))
  }
  types
}

///|
fn convert_chunk(
  types : Array[@codec.Type],
  chunk : @engine.Chunk,
  remaining : Ref[Int32],
) -> @codec.Chunk raise ExecutionError {
  let columns = []
  for index, column in chunk.columns {
    let values = []
    for row in 0..<chunk.row_count {
      values.push(wire_value(types[index], column.value_at(row), remaining))
    }
    columns.push(values)
  }
  { rows: chunk.row_count, columns, }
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
        return Some(convert_chunk(self.types, chunk, remaining))
      }
    }
  }
  None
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
  let types = convert_types(inner.types())
  let names = inner.names()
  { inner, types, names, }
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
    chunks.push(convert_chunk(types, chunk, remaining))
  }
  { types, names: output.names, chunks, more: false, }
}

///|
pub fn new_database() -> @engine.Database {
  @engine.Database::new()
}
