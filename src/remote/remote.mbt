///|
#derive(Debug)
pub suberror RemoteError {
  Remote(String)
}

///|
pub struct RemoteSession {
  priv client : @client.Client
  priv exchange : (Bytes) -> Bytes raise
  priv mut stream_seq : UInt64
  priv recorded_queries : Array[String]
  priv mut send_data_frames : Int32
}

///|
pub fn RemoteSession::connect(
  token : String,
  exchange : (Bytes) -> Bytes raise,
  heartbeat~ : UInt64 = 60UL,
) -> RemoteSession raise {
  let client = @client.Client::new()
  let connect_req = client.connect(token, heartbeat~)
  let connect_resp = exchange(connect_req)
  ignore(client.receive(connect_resp))
  {
    client,
    exchange,
    stream_seq: 0UL,
    recorded_queries: [],
    send_data_frames: 0,
  }
}

///|
pub fn RemoteSession::connected(self : RemoteSession) -> Bool {
  self.client.connected()
}

///|
pub fn RemoteSession::recorded_queries(self : RemoteSession) -> Array[String] {
  self.recorded_queries.copy()
}

///|
pub fn RemoteSession::clear_recorded_queries(self : RemoteSession) -> Unit {
  self.recorded_queries.clear()
}

///|
pub fn RemoteSession::send_data_count(self : RemoteSession) -> Int32 {
  self.send_data_frames
}

///|
pub fn RemoteSession::close(self : RemoteSession) -> Unit {
  if self.client.connected() {
    ignore(
      self.client.receive((self.exchange)(self.client.disconnect())) catch {
        _ => None
      },
    )
    self.client.reset()
  }
}

///|
fn RemoteSession::drain_remaining(
  self : RemoteSession,
  initial : @codec.QueryResult,
) -> @codec.QueryResult raise {
  let mut more = initial.more
  let mut types = initial.types
  while more {
    let req = self.client.fetch()
    let resp = (self.exchange)(req)
    let batch = self.client.receive(resp).unwrap()
    if types.is_empty() && !batch.types.is_empty() {
      types = batch.types
    }
    for chunk in batch.chunks {
      initial.chunks.push(chunk)
    }
    more = batch.more
  }
  { types, names: initial.names, chunks: initial.chunks, more: false, }
}

///|
pub fn RemoteSession::query(
  self : RemoteSession,
  sql : String,
  inline_rows~ : UInt64? = None,
) -> @codec.QueryResult raise {
  self.recorded_queries.push(sql)
  let req = self.client.query(sql, inline_rows~)
  let resp = (self.exchange)(req)
  let initial = self.client.receive(resp).unwrap()
  self.drain_remaining(initial)
}

///|
fn quote_ident(ident : String) -> String {
  let sb = StringBuilder()
  sb.write_char('"')
  for ch in ident {
    if ch == '"' {
      sb.write_string("\"\"")
    } else {
      sb.write_char(ch)
    }
  }
  sb.write_char('"')
  sb.to_string()
}

///|
fn quote_string_literal(value : String) -> String {
  let sb = StringBuilder()
  sb.write_char('\'')
  for ch in value {
    if ch == '\'' {
      sb.write_string("''")
    } else {
      sb.write_char(ch)
    }
  }
  sb.write_char('\'')
  sb.to_string()
}

///|
fn logical_type_to_sql(typ : @engine.LogicalType) -> String raise RemoteError {
  match typ {
    Boolean => "BOOLEAN"
    TinyInt => "TINYINT"
    SmallInt => "SMALLINT"
    Integer => "INTEGER"
    BigInt => "BIGINT"
    UTinyInt => "UTINYINT"
    USmallInt => "USMALLINT"
    UInteger => "UINTEGER"
    UBigInt => "UBIGINT"
    Float => "FLOAT"
    Double => "DOUBLE"
    Decimal(w, s) => "DECIMAL(\{w}, \{s})"
    Varchar => "VARCHAR"
    Blob => "BLOB"
    Date => "DATE"
    Time => "TIME"
    Timestamp => "TIMESTAMP"
    Interval => "INTERVAL"
    List(inner) => logical_type_to_sql(inner) + "[]"
    Struct(fields) => {
      let sb = StringBuilder()
      sb.write_string("STRUCT(")
      for i, field in fields {
        if i > 0 {
          sb.write_string(", ")
        }
        sb.write_string(quote_ident(field.name))
        sb.write_char(' ')
        sb.write_string(logical_type_to_sql(field.type_))
      }
      sb.write_char(')')
      sb.to_string()
    }
    Map(k, v) =>
      "MAP(" + logical_type_to_sql(k) + ", " + logical_type_to_sql(v) + ")"
    _ => raise Remote("unsupported remote SQL type \{@debug.to_string(typ)}")
  }
}

///|
fn scalar_to_sql(scalar : @engine.Scalar) -> String raise RemoteError {
  match scalar {
    Null => "NULL"
    Bool(true) => "TRUE"
    Bool(false) => "FALSE"
    Int(v) => v.to_string()
    Float(f) => f.to_string()
    Double(d) => d.to_string()
    String(s) => quote_string_literal(s)
    Date(_)
    | Timestamp(_)
    | Interval(_)
    | Decimal(_, _)
    | HugeInt(_)
    | UHugeInt(_) => quote_string_literal(scalar.to_duckdb_string())
    _ =>
      raise Remote(
        "unsupported pushdown scalar \{scalar.to_canonical_string()}",
      )
  }
}

///|
fn pushdown_op_to_sql(op : @engine.PushdownOp) -> String {
  match op {
    Eq => "="
    Neq => "!="
    Lt => "<"
    Lte => "<="
    Gt => ">"
    Gte => ">="
  }
}

///|
fn pushdown_filter_to_sql(
  columns : Array[String],
  filter : @engine.PushdownFilter,
) -> String raise RemoteError {
  match filter {
    Compare(col_idx, op, scalar) => {
      if col_idx < 0 || col_idx >= columns.length() {
        raise Remote("pushdown column index out of bounds")
      }
      quote_ident(columns[col_idx]) +
      " " +
      pushdown_op_to_sql(op) +
      " " +
      scalar_to_sql(scalar)
    }
    IsNull(col_idx) => {
      if col_idx < 0 || col_idx >= columns.length() {
        raise Remote("pushdown column index out of bounds")
      }
      quote_ident(columns[col_idx]) + " IS NULL"
    }
    IsNotNull(col_idx) => {
      if col_idx < 0 || col_idx >= columns.length() {
        raise Remote("pushdown column index out of bounds")
      }
      quote_ident(columns[col_idx]) + " IS NOT NULL"
    }
    InList(col_idx, scalars) => {
      if col_idx < 0 || col_idx >= columns.length() {
        raise Remote("pushdown column index out of bounds")
      }
      if scalars.is_empty() {
        return "FALSE"
      }
      let sb = StringBuilder()
      sb.write_string(quote_ident(columns[col_idx]))
      sb.write_string(" IN (")
      for i, item in scalars {
        if i > 0 {
          sb.write_string(", ")
        }
        sb.write_string(scalar_to_sql(item))
      }
      sb.write_char(')')
      sb.to_string()
    }
    And(items) => {
      if items.is_empty() {
        return "TRUE"
      }
      let sb = StringBuilder()
      sb.write_char('(')
      for i, item in items {
        if i > 0 {
          sb.write_string(" AND ")
        }
        sb.write_string(pushdown_filter_to_sql(columns, item))
      }
      sb.write_char(')')
      sb.to_string()
    }
    Or(items) => {
      if items.is_empty() {
        return "FALSE"
      }
      let sb = StringBuilder()
      sb.write_char('(')
      for i, item in items {
        if i > 0 {
          sb.write_string(" OR ")
        }
        sb.write_string(pushdown_filter_to_sql(columns, item))
      }
      sb.write_char(')')
      sb.to_string()
    }
  }
}

///|
pub fn build_scan_sql(
  schema : String,
  table : String,
  columns : Array[String],
  pushdown : @engine.ScanPushdown,
) -> (String, Array[Int32]) raise RemoteError {
  let proj_indices : Array[Int32] = match pushdown.projected_columns {
    Some(indices) => indices
    None => {
      let all = []
      for i in 0..<columns.length() {
        all.push(i)
      }
      all
    }
  }
  let sb = StringBuilder()
  sb.write_string("SELECT ")
  for i, col_idx in proj_indices {
    if col_idx < 0 || col_idx >= columns.length() {
      raise Remote("projected column index out of bounds")
    }
    if i > 0 {
      sb.write_string(", ")
    }
    sb.write_string(quote_ident(columns[col_idx]))
  }
  sb.write_string(" FROM ")
  sb.write_string(quote_ident(schema))
  sb.write_char('.')
  sb.write_string(quote_ident(table))
  if !pushdown.filters.is_empty() {
    sb.write_string(" WHERE ")
    for i, filter in pushdown.filters {
      if i > 0 {
        sb.write_string(" AND ")
      }
      sb.write_string(pushdown_filter_to_sql(columns, filter))
    }
  }
  if pushdown.limit is Some(limit) {
    sb.write_string(" LIMIT ")
    sb.write_string(limit.to_string())
  }
  (sb.to_string(), proj_indices)
}

///|
pub fn RemoteSession::send_insert(
  self : RemoteSession,
  schema : String,
  table : String,
  types : Array[@engine.LogicalType],
  chunks : Array[@engine.Chunk],
) -> Int64 raise {
  self.stream_seq += 1UL
  let stream_id = "quack-mbt-stream-" + self.stream_seq.to_string()
  let wire_types = @backend.convert_types(types)
  let struct_sb = StringBuilder()
  struct_sb.write_string("STRUCT(")
  for i, typ in types {
    if i > 0 {
      struct_sb.write_string(", ")
    }
    struct_sb.write_string("col")
    struct_sb.write_string(i.to_string())
    struct_sb.write_char(' ')
    struct_sb.write_string(logical_type_to_sql(typ))
  }
  struct_sb.write_char(')')
  let sql = "INSERT INTO " +
    quote_ident(schema) +
    "." +
    quote_ident(table) +
    " SELECT * FROM scan_data_from_quack_client(" +
    quote_string_literal(stream_id) +
    ", NULL::" +
    struct_sb.to_string() +
    ", ordered := true)"
  self.recorded_queries.push(sql)
  let prep_req = self.client.query(sql, inline_rows=Some(0UL))
  let prep_resp = (self.exchange)(prep_req)
  let initial = self.client.receive(prep_resp).unwrap()
  let mut batch_index = 0UL
  for chunk in chunks {
    if chunk.row_count == 0 {
      continue
    }
    batch_index += 1UL
    let remaining : Ref[Int32] = Ref(524288)
    let wire_chunk = @backend.to_wire_chunk(wire_types, chunk, remaining)
    let send_req = self.client.send_data({
      stream_id,
      types: wire_types,
      chunks: [wire_chunk],
      total_batches: None,
      batch_index: Some(batch_index),
    })
    let send_resp = (self.exchange)(send_req)
    ignore(self.client.receive(send_resp))
    self.send_data_frames += 1
  }
  let eof_req = self.client.send_data({
    stream_id,
    types: [],
    chunks: [],
    total_batches: Some(batch_index),
    batch_index: None,
  })
  let eof_resp = (self.exchange)(eof_req)
  ignore(self.client.receive(eof_resp))
  self.send_data_frames += 1
  let result = self.drain_remaining(initial)
  for chunk in result.chunks {
    if chunk.rows > 0 && !chunk.columns.is_empty() {
      match chunk.columns[0][0] {
        Signed(n) => return n
        Unsigned(n) => return n.reinterpret_as_int64()
        _ => ()
      }
    }
  }
  let mut total_rows = 0L
  for chunk in chunks {
    total_rows += chunk.row_count.to_int64()
  }
  total_rows
}

///|
fn map_remote_error(error : Error) -> @engine.EngineError {
  match error {
    @engine.EngineError::Parse(_)
    | @engine.EngineError::Binder(_)
    | @engine.EngineError::Catalog(_)
    | @engine.EngineError::Conversion(_)
    | @engine.EngineError::InvalidInput(_)
    | @engine.EngineError::Constraint(_)
    | @engine.EngineError::NotSupported(_)
    | @engine.EngineError::Internal(_)
    | @engine.EngineError::Interrupted(_)
    | @engine.EngineError::Transaction(_) =>
      @engine.EngineError::parse_at("\{error}", 0)
    @client.ClientError::Remote(remote) =>
      @engine.EngineError::parse_at(remote.message, 0)
    @client.ClientError::State(message) =>
      @engine.EngineError::parse_at(message, 0)
    Remote(message) => @engine.EngineError::parse_at(message, 0)
    _ => @engine.EngineError::parse_at("\{error}", 0)
  }
}

///|
fn extract_table_from_ddl(
  alias_name : String,
  schema_name : String,
  ddl : String,
  session : RemoteSession,
) -> @engine.ExternalTable? {
  match @engine.parse_sql(ddl) {
    Ok(CreateTable(name~, columns~, ..)) => {
      let col_names : Array[String] = []
      let col_types : Array[@engine.LogicalType] = []
      for col in columns {
        col_names.push(col.0)
        col_types.push(col.1)
      }
      Some({
        catalog: alias_name,
        schema: schema_name,
        name,
        columns: col_names,
        types: col_types,
        scan: fn(pushdown) {
          try {
            let (sql, proj_indices) = build_scan_sql(
              schema_name, name, col_names, pushdown,
            )
            let proj_types : Array[@engine.LogicalType] = []
            for idx in proj_indices {
              proj_types.push(col_types[idx])
            }
            let result = session.query(sql)
            let engine_chunks : Array[@engine.Chunk] = []
            for chunk in result.chunks {
              if chunk.rows == 0 {
                continue
              }
              engine_chunks.push(@backend.from_wire_chunk(proj_types, chunk))
            }
            Ok(engine_chunks)
          } catch {
            err => Err(map_remote_error(err))
          }
        },
        insert: Some(fn(chunks) {
          Ok(session.send_insert(schema_name, name, col_types, chunks)) catch {
            err => Err(map_remote_error(err))
          }
        }),
      })
    }
    _ => None
  }
}

///|
fn discover_schemas(session : RemoteSession) -> Array[String] raise {
  let sql = "SELECT schema_name FROM duckdb_schemas() WHERE database_name = current_database() AND database_name NOT IN ('system', 'temp') ORDER BY schema_name"
  let result = session.query(sql)
  let schemas : Array[String] = []
  for chunk in result.chunks {
    for row in 0..<chunk.rows {
      match chunk.columns[0][row] {
        Text(name) => {
          let mut exists = false
          for existing in schemas {
            if existing == name {
              exists = true
              break
            }
          }
          if !exists {
            schemas.push(name)
          }
        }
        _ => ()
      }
    }
  }
  schemas
}

///|
fn discover_tables(
  alias_name : String,
  schema_name : String,
  session : RemoteSession,
) -> Array[@engine.ExternalTable] raise {
  let sql = "SELECT sql FROM duckdb_tables() WHERE database_name = current_database() AND schema_name = " +
    quote_string_literal(schema_name) +
    " ORDER BY table_name"
  let result = session.query(sql)
  let tables : Array[@engine.ExternalTable] = []
  for chunk in result.chunks {
    for row in 0..<chunk.rows {
      match chunk.columns[0][row] {
        Text(ddl) =>
          if extract_table_from_ddl(alias_name, schema_name, ddl, session)
            is Some(ext) {
            tables.push(ext)
          }
        _ => ()
      }
    }
  }
  tables
}

///|
pub fn attach_remote(
  db : @engine.Database,
  alias_name : String,
  session : RemoteSession,
) -> Unit raise RemoteError {
  let catalog : @engine.ExternalCatalog = {
    name: alias_name,
    list_schemas: fn() {
      Ok(discover_schemas(session)) catch {
        err => Err(map_remote_error(err))
      }
    },
    list_tables: fn(schema_name) {
      Ok(discover_tables(alias_name, schema_name, session)) catch {
        err => Err(map_remote_error(err))
      }
    },
    lookup_table: fn(schema_name, table_name) {
      try {
        let tables = discover_tables(alias_name, schema_name, session)
        let target = table_name.to_lower()
        for tbl in tables {
          if tbl.name.to_lower() == target {
            return Ok(Some(tbl))
          }
        }
        Ok(None)
      } catch {
        err => Err(map_remote_error(err))
      }
    },
    on_begin: Some(fn() {
      try {
        ignore(session.query("BEGIN TRANSACTION"))
        Ok(())
      } catch {
        err => Err(map_remote_error(err))
      }
    }),
    on_commit: Some(fn() {
      try {
        ignore(session.query("COMMIT"))
        Ok(())
      } catch {
        err => Err(map_remote_error(err))
      }
    }),
    on_rollback: Some(fn() {
      try {
        ignore(session.query("ROLLBACK"))
        Ok(())
      } catch {
        err => Err(map_remote_error(err))
      }
    }),
    execute_ddl: Some(fn(sql) {
      try {
        ignore(session.query(sql))
        Ok(())
      } catch {
        err => Err(map_remote_error(err))
      }
    }),
  }
  match db.attach_catalog(catalog) {
    Ok(_) => ()
    Err(err) => raise Remote(err.message())
  }
}
