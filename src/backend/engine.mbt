///|
#derive(Debug)
pub suberror ExecutionError {
  Sql(String)
  Unsupported(String)
  Limit(String)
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
pub fn execute(
  db : @engine.Database,
  sql : String,
) -> @codec.QueryResult raise ExecutionError {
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
  let output = match db.execute(sql) {
    Ok(output) => output
    Err(@engine.NotSupported(feature~, detail~)) =>
      raise Unsupported("\{feature}: \{detail}")
    Err(error) => raise Sql(error.message())
  }
  let types = []
  for typ in output.types {
    types.push(wire_type(typ))
  }
  let chunks = []
  let remaining : Ref[Int32] = Ref(524288)
  for chunk in output.chunks {
    if chunk.row_count == 0 {
      continue
    }
    if chunks.length() >= 64 {
      raise Limit("inline result exceeds cell or chunk budget")
    }
    let columns = []
    for index, column in chunk.columns {
      let values = []
      for row in 0..<chunk.row_count {
        values.push(wire_value(types[index], column.value_at(row), remaining))
      }
      columns.push(values)
    }
    chunks.push(@codec.Chunk::{ rows: chunk.row_count, columns, })
  }
  { types, names: output.names, chunks, more: false, }
}

///|
pub fn new_database() -> @engine.Database {
  @engine.Database::new()
}
