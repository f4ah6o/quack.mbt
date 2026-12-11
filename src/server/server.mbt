///|
#derive(Eq, Debug)
pub(all) struct ServerLimits {
  max_sessions : Int32
  max_retained_batches : Int32
  max_stream_buffered_bytes : Int32
  max_server_buffered_bytes : Int32
  result_ttl_ms : Int64
}

///|
pub fn ServerLimits::default() -> ServerLimits {
  {
    max_sessions: 32,
    max_retained_batches: 32,
    max_stream_buffered_bytes: 4 * 1024 * 1024,
    max_server_buffered_bytes: 16 * 1024 * 1024,
    result_ttl_ms: 60000L,
  }
}

///|
#derive(Eq, Debug)
pub(all) struct ServerStats {
  active_sessions : Int32
  active_streams : Int32
  buffered_bytes : Int32
  peak_buffered_bytes : Int32
  retained_batches : Int32
  peak_retained_batches : Int32
  backpressure_rejections : Int64
  cancelled_queries : Int64
  expired_sessions : Int64
  expired_streams : Int64
}

///|
#derive(Eq, Debug)
pub(all) enum ExchangeStep {
  Done(Bytes)
  Yield
}

///|
priv struct RetainedBatch {
  chunk : @codec.Chunk
  estimated_bytes : Int64
}

///|
priv struct Stream {
  id : @codec.QueryId
  types : Array[@codec.Type]
  inner : @backend.ResultStream
  ephemeral_catalog : String?
  mut retained : Array[RetainedBatch]
  mut acknowledged : UInt64
  mut next_batch_index : UInt64
  mut exhausted : Bool
  mut buffered_bytes : Int64
  mut last_used_ms : Int64
}

///|
priv struct InboundSend {
  stream_id : String
  query_id : @codec.QueryId
  sql_before : String
  sql_after : String
  schema_names : Array[String]
  schema_types : Array[@engine.LogicalType]
  batches : Map[UInt64, Array[@codec.Chunk]]
  mut wire_types : Array[@codec.Type]
  mut total_batches : UInt64?
  mut buffered_bytes : Int64
  mut error : String?
}

///|
priv struct Session {
  conn : @engine.Connection
  lease_ms : Int64
  client_id_hash : String
  mut last_seen : Int64
  mut active_query_id : @codec.QueryId?
  mut active_sql : String
  mut query_state : String
  mut query_started_ms : Int64
  mut cancel_token : @engine.CancelToken?
  mut token_gen : UInt64
  mut abort_error : String?
  mut stream : Stream?
  mut inbound_send : InboundSend?
}

///|
struct Server {
  db : @engine.Database
  token : String
  connection_id : () -> String
  limits : ServerLimits
  sessions : Map[String, Session]
  mut send_catalog_seq : UInt64
  mut total_buffered_bytes : Int64
  mut peak_buffered_bytes : Int64
  mut total_retained_batches : Int32
  mut peak_retained_batches : Int32
  mut backpressure_rejections : Int64
  mut cancelled_queries : Int64
  mut expired_sessions : Int64
  mut expired_streams : Int64
}

///|
priv struct PrepareJob {
  server : Server
  connection : String
  id : @codec.QueryId
  token : @engine.CancelToken
  token_gen : UInt64
  stream : @backend.ResultStream
  inline_rows : UInt64?
  inline_chunks : Array[@codec.Chunk]
  mut inlined_rows : UInt64
  mut done_bytes : Bytes?
  mut interrupted : Bool
}

///|
priv enum ExchangeJobState {
  Immediate(Bytes)
  Prepare(PrepareJob)
}

///|
pub struct ExchangeJob {
  priv state : ExchangeJobState
}

///|
pub fn Server::new(
  token : String,
  connection_id : () -> String,
  limits~ : ServerLimits = ServerLimits::default(),
) -> Server {
  {
    db: @backend.new_database(),
    token,
    connection_id,
    limits,
    sessions: {},
    send_catalog_seq: 0UL,
    total_buffered_bytes: 0L,
    peak_buffered_bytes: 0L,
    total_retained_batches: 0,
    peak_retained_batches: 0,
    backpressure_rejections: 0L,
    cancelled_queries: 0L,
    expired_sessions: 0L,
    expired_streams: 0L,
  }
}

///|
pub fn Server::database(self : Server) -> @engine.Database {
  self.db
}

///|
fn clamp_i32(value : Int64) -> Int32 {
  if value <= 0L {
    0
  } else if value >= 2147483647L {
    2147483647
  } else {
    value.to_int()
  }
}

///|
pub fn Server::stats(self : Server) -> ServerStats {
  let mut active_streams = 0
  for _, session in self.sessions {
    if session.stream is Some(_) {
      active_streams += 1
    }
  }
  {
    active_sessions: self.sessions.length(),
    active_streams,
    buffered_bytes: clamp_i32(self.total_buffered_bytes),
    peak_buffered_bytes: clamp_i32(self.peak_buffered_bytes),
    retained_batches: self.total_retained_batches,
    peak_retained_batches: self.peak_retained_batches,
    backpressure_rejections: self.backpressure_rejections,
    cancelled_queries: self.cancelled_queries,
    expired_sessions: self.expired_sessions,
    expired_streams: self.expired_streams,
  }
}

///|
fn estimate_value_bytes(value : @codec.Value) -> Int64 {
  match value {
    Null | Boolean(_) => 1L
    Float(_) => 4L
    Signed(_) | Unsigned(_) | Double(_) => 8L
    Decimal(_, _) | Interval(_, _, _) => 16L
    Text(text) => 8L + text.length().to_int64() * 2L
    Binary(bytes) => 8L + bytes.length().to_int64()
    List(items) => {
      let mut total = 16L
      for item in items {
        total += estimate_value_bytes(item)
      }
      total
    }
    Struct(fields) => {
      let mut total = 16L
      for field in fields {
        total += estimate_value_bytes(field)
      }
      total
    }
    Map(entries) => {
      let mut total = 16L
      for entry in entries {
        total += estimate_value_bytes(entry.0)
        total += estimate_value_bytes(entry.1)
      }
      total
    }
  }
}

///|
fn estimate_chunk_bytes(chunk : @codec.Chunk) -> Int64 {
  let mut total = 64L
  for column in chunk.columns {
    for value in column {
      total += estimate_value_bytes(value)
    }
  }
  total
}

///|
fn hash_client_id(client_id : String) -> String {
  if client_id == "" {
    return ""
  }
  let mut hash = 0xcbf29ce484222325UL
  for ch in client_id {
    hash = hash ^ ch.to_int().to_uint64()
    hash = hash * 0x100000001b3UL
  }
  let digits = "0123456789abcdef"
  let sb = StringBuilder()
  for shift in 0..<16 {
    let nibble = ((hash >> ((15 - shift) * 4)) & 0xfUL).to_int()
    sb.write_char(digits[nibble].to_int().unsafe_to_char())
  }
  sb.to_string()
}

///|
fn Server::free_stream(self : Server, session : Session) -> Unit {
  if session.stream is Some(stream) {
    stream.inner.close()
    if stream.ephemeral_catalog is Some(cat_name) {
      ignore(self.db.detach_catalog(cat_name))
    }
    self.total_buffered_bytes -= stream.buffered_bytes
    self.total_retained_batches -= stream.retained.length()
    stream.retained.clear()
    stream.buffered_bytes = 0L
    session.stream = None
  }
}

///|
fn Server::free_inbound_send(self : Server, session : Session) -> Unit {
  if session.inbound_send is Some(inbound) {
    self.total_buffered_bytes -= inbound.buffered_bytes
    inbound.buffered_bytes = 0L
    inbound.batches.clear()
    session.inbound_send = None
  }
}

///|
fn Server::retain_batch(
  self : Server,
  stream : Stream,
  chunk : @codec.Chunk,
) -> Unit {
  let estimated_bytes = estimate_chunk_bytes(chunk)
  stream.retained.push({ chunk, estimated_bytes, })
  stream.buffered_bytes += estimated_bytes
  self.total_buffered_bytes += estimated_bytes
  self.total_retained_batches += 1
  if self.total_buffered_bytes > self.peak_buffered_bytes {
    self.peak_buffered_bytes = self.total_buffered_bytes
  }
  if self.total_retained_batches > self.peak_retained_batches {
    self.peak_retained_batches = self.total_retained_batches
  }
}

///|
fn Server::evict_retained(
  self : Server,
  stream : Stream,
  count : Int32,
) -> Unit {
  let n = if count > stream.retained.length() {
    stream.retained.length()
  } else {
    count
  }
  if n <= 0 {
    return
  }
  for i in 0..<n {
    let bytes = stream.retained[i].estimated_bytes
    stream.buffered_bytes -= bytes
    self.total_buffered_bytes -= bytes
  }
  self.total_retained_batches -= n
  let kept = []
  for i in n..<stream.retained.length() {
    kept.push(stream.retained[i])
  }
  stream.retained = kept
}

///|
fn Server::attach_stream(
  self : Server,
  session : Session,
  id : @codec.QueryId,
  inner : @backend.ResultStream,
  first_deferred : @codec.Chunk,
  now_ms : Int64,
  ephemeral_catalog~ : String? = None,
) -> Unit {
  let stream : Stream = {
    id,
    types: inner.types(),
    inner,
    ephemeral_catalog,
    retained: [],
    acknowledged: 0UL,
    next_batch_index: 2UL,
    exhausted: false,
    buffered_bytes: 0L,
    last_used_ms: now_ms,
  }
  self.retain_batch(stream, first_deferred)
  session.stream = Some(stream)
}

///|
pub fn Server::expire(self : Server, now_ms : Int64) -> Unit {
  let expired_ids = []
  for id, session in self.sessions {
    if now_ms - session.last_seen >= session.lease_ms {
      expired_ids.push(id)
    } else if session.stream is Some(stream) {
      let idle_ms = now_ms - stream.last_used_ms
      if idle_ms >= self.limits.result_ttl_ms &&
        (self.limits.result_ttl_ms > 0L || now_ms > stream.last_used_ms) {
        if session.cancel_token is Some(token) {
          token.cancel()
        }
        session.cancel_token = None
        self.free_stream(session)
        self.free_inbound_send(session)
        session.query_state = "expired"
        session.abort_error = Some("Interrupted: result stream expired")
        self.expired_streams += 1L
      }
    }
  }
  for id in expired_ids {
    if self.sessions.get(id) is Some(session) {
      if session.cancel_token is Some(token) {
        token.cancel()
      }
      session.cancel_token = None
      self.free_stream(session)
      self.free_inbound_send(session)
      session.conn.close()
      self.sessions.remove(id)
      self.expired_sessions += 1L
    }
  }
}

///|
pub fn Server::close(self : Server) -> Unit {
  for _, session in self.sessions {
    if session.cancel_token is Some(token) {
      token.cancel()
    }
    session.cancel_token = None
    self.free_stream(session)
    self.free_inbound_send(session)
    session.conn.close()
  }
  self.sessions.clear()
}

///|
pub fn Server::session_count(self : Server) -> Int32 {
  self.sessions.length()
}

///|
fn response(body : @codec.Body, connection~ : String = "") -> @codec.Message {
  { body, connection, query: None, }
}

///|
fn failure(kind : String, message : String) -> @codec.Message {
  response(Error({ kind, message, details: [], invalidates: false, }))
}

///|
fn execution_error_message(error : @backend.ExecutionError) -> @codec.Message {
  match error {
    @backend.Interrupted(msg) => failure("INTERRUPT", msg)
    @backend.Sql(msg) => failure("Invalid Input", msg)
    @backend.Unsupported(msg) => failure("Not implemented", msg)
    @backend.Limit(msg) => failure("Out of Memory", msg)
  }
}

///|
fn encode_wire_error(error : @codec.WireError) -> Bytes raise @codec.WireError {
  match error {
    @codec.Unsupported(message) =>
      @codec.encode(failure("Not implemented", message))
    @codec.Malformed(message) =>
      @codec.encode(failure("Serialization", message))
    @codec.Limit(message) => @codec.encode(failure("Out of Memory", message))
  }
}

///|
fn apply_execution_error_to_session(
  session : Session,
  error : @backend.ExecutionError,
) -> Unit {
  session.cancel_token = None
  match error {
    @backend.Interrupted(msg) => {
      session.query_state = "cancelled"
      session.abort_error = Some(msg)
    }
    _ => session.query_state = "error"
  }
}

///|
fn is_ident_char(ch : Char) -> Bool {
  ch.is_ascii_alphabetic() || ch.is_ascii_digit() || ch == '_'
}

///|
fn is_ascii_ws(ch : Char) -> Bool {
  ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r'
}

///|
fn match_keyword_at(
  chars : Array[Char],
  start : Int32,
  target : String,
) -> Bool {
  if start + target.length() > chars.length() {
    return false
  }
  for i in 0..<target.length() {
    if chars[start + i].to_ascii_lowercase() !=
      target[i].to_int().unsafe_to_char() {
      return false
    }
  }
  true
}

///|
fn rewrite_active_connections_sql(sql : String) -> String? {
  let chars = sql.to_array()
  let n = chars.length()
  let sb = StringBuilder()
  let mut i = 0
  let mut rewritten = false
  let target = "quack_active_connections"
  let target_len = target.length()
  while i < n {
    let c = chars[i]
    // Plain single-quoted string literal ('...' with '' escapes).
    if c == '\'' {
      sb.write_char(c)
      i += 1
      while i < n {
        sb.write_char(chars[i])
        if chars[i] == '\'' {
          i += 1
          if i < n && chars[i] == '\'' {
            sb.write_char(chars[i])
            i += 1
          } else {
            break
          }
        } else {
          i += 1
        }
      }
    } else if (c == 'E' || c == 'e') && i + 1 < n && chars[i + 1] == '\'' {
      // Escape string literal E'...'.
      sb.write_char(c)
      sb.write_char('\'')
      i += 2
      while i < n {
        let ch = chars[i]
        sb.write_char(ch)
        if ch == '\\' && i + 1 < n {
          i += 1
          sb.write_char(chars[i])
          i += 1
        } else if ch == '\'' {
          i += 1
          if i < n && chars[i] == '\'' {
            sb.write_char(chars[i])
            i += 1
          } else {
            break
          }
        } else {
          i += 1
        }
      }
    } else if c == '"' {
      // Double-quoted identifier ("..." with "" escapes).
      sb.write_char(c)
      i += 1
      while i < n {
        sb.write_char(chars[i])
        if chars[i] == '"' {
          i += 1
          if i < n && chars[i] == '"' {
            sb.write_char(chars[i])
            i += 1
          } else {
            break
          }
        } else {
          i += 1
        }
      }
    } else if c == '-' && i + 1 < n && chars[i + 1] == '-' {
      // Line comment.
      while i < n && chars[i] != '\n' {
        sb.write_char(chars[i])
        i += 1
      }
    } else if c == '/' && i + 1 < n && chars[i + 1] == '*' {
      // Nested block comment.
      sb.write_char('/')
      sb.write_char('*')
      i += 2
      let mut depth = 1
      while i < n && depth > 0 {
        if chars[i] == '/' && i + 1 < n && chars[i + 1] == '*' {
          sb.write_char('/')
          sb.write_char('*')
          depth += 1
          i += 2
        } else if chars[i] == '*' && i + 1 < n && chars[i + 1] == '/' {
          sb.write_char('*')
          sb.write_char('/')
          depth -= 1
          i += 2
        } else {
          sb.write_char(chars[i])
          i += 1
        }
      }
    } else if c == '$' {
      // Dollar-quoted string literal: $$...$$ or $tag$...$tag$.
      let mut tag_end = i + 1
      let is_dollar_tag = if tag_end < n && chars[tag_end] == '$' {
        true
      } else if tag_end < n &&
        (chars[tag_end].is_ascii_alphabetic() || chars[tag_end] == '_') {
        let mut j = tag_end
        while j < n &&
              (
                chars[j].is_ascii_alphabetic() ||
                chars[j].is_ascii_digit() ||
                chars[j] == '_'
              ) {
          j += 1
        }
        if j < n && chars[j] == '$' {
          tag_end = j
          true
        } else {
          false
        }
      } else {
        false
      }
      if is_dollar_tag {
        let tag_len = tag_end - (i + 1)
        let mut close_start = -1
        let mut k = tag_end + 1
        while k < n && close_start < 0 {
          if chars[k] == '$' &&
            k + 1 + tag_len < n &&
            chars[k + 1 + tag_len] == '$' {
            let mut matched = true
            for t in 0..<tag_len {
              if chars[i + 1 + t] != chars[k + 1 + t] {
                matched = false
                break
              }
            }
            if matched {
              close_start = k
              break
            }
          }
          k += 1
        }
        let end = if close_start < 0 { n } else { close_start + tag_len + 2 }
        while i < end {
          sb.write_char(chars[i])
          i += 1
        }
      } else {
        sb.write_char(c)
        i += 1
      }
    } else if (i == 0 || !is_ident_char(chars[i - 1])) &&
      match_keyword_at(chars, i, target) {
      let mut j = i + target_len
      while j < n && is_ascii_ws(chars[j]) {
        j += 1
      }
      if j < n && chars[j] == '(' {
        let mut k = j + 1
        while k < n && is_ascii_ws(chars[k]) {
          k += 1
        }
        if k < n && chars[k] == ')' {
          sb.write_string(target)
          i = k + 1
          rewritten = true
          continue
        }
      }
      sb.write_char(c)
      i += 1
    } else {
      sb.write_char(c)
      i += 1
    }
  }
  if rewritten {
    Some(sb.to_string())
  } else {
    None
  }
}

///|
fn sql_quote(text : String) -> String {
  let sb = StringBuilder()
  sb.write_char('\'')
  for ch in text {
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
fn Server::build_active_connections_db(self : Server) -> @engine.Database {
  let db = @engine.Database::new()
  ignore(
    db.execute(
      "CREATE TABLE quack_active_connections(server_id VARCHAR, connection_id VARCHAR, query VARCHAR, state VARCHAR, client_id_hash VARCHAR, cached_rows BIGINT, query_started_at TIMESTAMP)",
    ),
  )
  if self.sessions.is_empty() {
    return db
  }
  let rows = []
  for conn_id, session in self.sessions {
    let mut cached_rows = 0L
    if session.stream is Some(stream) {
      for batch in stream.retained {
        cached_rows += batch.chunk.rows.to_int64()
      }
    }
    let started_sql = match session.active_query_id {
      Some(_) =>
        sql_quote(
          @engine.Scalar::Timestamp(session.query_started_ms * 1000L).to_duckdb_string(),
        ) +
        "::TIMESTAMP"
      None => "NULL::TIMESTAMP"
    }
    rows.push(
      "('quack.mbt', \{sql_quote(conn_id)}, \{sql_quote(session.active_sql)}, \{sql_quote(session.query_state)}, \{sql_quote(session.client_id_hash)}, \{cached_rows}, \{started_sql})",
    )
  }
  let insert_sql = "INSERT INTO quack_active_connections VALUES " +
    rows.join(", ")
  ignore(db.execute(insert_sql))
  db
}

///|
fn Server::finalize_prepare(
  self : Server,
  connection : String,
  id : @codec.QueryId,
  token_gen : UInt64,
  stream : @backend.ResultStream,
  inline_chunks : Array[@codec.Chunk],
  first_deferred : @codec.Chunk?,
  now_ms : Int64,
) -> Bytes raise @codec.WireError {
  if first_deferred is Some(_) &&
    self.sessions.get(connection) is Some(session) &&
    session.token_gen == token_gen &&
    self.total_buffered_bytes > 0L &&
    self.total_buffered_bytes >=
    self.limits.max_server_buffered_bytes.to_int64() {
    stream.close()
    session.cancel_token = None
    session.query_state = "error"
    self.backpressure_rejections += 1L
    return @codec.encode(
      failure(
        "Out of Memory", "Result buffer limit exceeded; acknowledge earlier batches before fetching ahead",
      ),
    )
  }
  let more = first_deferred is Some(_)
  let result : @codec.QueryResult = {
    types: stream.types(),
    names: stream.names(),
    chunks: inline_chunks,
    more,
  }
  let encoded = @codec.encode(response(Prepared(result, id))) catch {
    error => {
      stream.close()
      if self.sessions.get(connection) is Some(session) &&
        session.token_gen == token_gen {
        session.cancel_token = None
        session.query_state = "error"
      }
      return encode_wire_error(error)
    }
  }
  if self.sessions.get(connection) is Some(session) &&
    session.token_gen == token_gen {
    match first_deferred {
      None => {
        stream.close()
        session.cancel_token = None
        session.query_state = "finished"
      }
      Some(chunk) => self.attach_stream(session, id, stream, chunk, now_ms)
    }
  } else {
    stream.close()
  }
  encoded
}

///|
fn inline_target_reached(
  inline_rows : UInt64?,
  inline_chunks : Array[@codec.Chunk],
  inlined_rows : UInt64,
) -> Bool {
  match inline_rows {
    Some(0UL) => true
    Some(limit) => inline_chunks.length() >= 64 || inlined_rows >= limit
    None => inline_chunks.length() >= 1
  }
}

///|
fn Server::execute_active_connections(
  self : Server,
  connection : String,
  session : Session,
  token_gen : UInt64,
  rewritten_sql : String,
  id : @codec.QueryId,
  inline_rows : UInt64?,
  now_ms : Int64,
) -> Bytes raise @codec.WireError {
  let db = self.build_active_connections_db()
  let stream = @backend.open_stream(db, rewritten_sql) catch {
    error => {
      apply_execution_error_to_session(session, error)
      return @codec.encode(execution_error_message(error))
    }
  }
  let inline_chunks = []
  let mut inlined_rows = 0UL
  let mut first_deferred : @codec.Chunk? = None
  while true {
    let pulled = stream.next_chunk() catch {
      error => {
        stream.close()
        apply_execution_error_to_session(session, error)
        return @codec.encode(execution_error_message(error))
      }
    }
    match pulled {
      None => break
      Some(chunk) =>
        if inline_target_reached(inline_rows, inline_chunks, inlined_rows) {
          first_deferred = Some(chunk)
          break
        } else {
          inline_chunks.push(chunk)
          inlined_rows += chunk.rows.to_uint64()
        }
    }
  }
  self.finalize_prepare(
    connection, id, token_gen, stream, inline_chunks, first_deferred, now_ms,
  )
}

///|
fn PrepareJob::check_cancelled(self : PrepareJob) -> Bool {
  if self.token.is_cancelled() {
    return true
  }
  match self.server.sessions.get(self.connection) {
    None => true
    Some(session) =>
      session.token_gen != self.token_gen || session.cancel_token is None
  }
}

///|
pub fn ExchangeJob::is_cancelled(self : ExchangeJob) -> Bool {
  match self.state {
    Immediate(_) => false
    Prepare(job) =>
      if job.done_bytes is Some(_) {
        job.interrupted
      } else {
        job.check_cancelled()
      }
  }
}

///|
pub fn ExchangeJob::close(self : ExchangeJob) -> Unit {
  if self.state is Prepare(job) && job.done_bytes is None {
    job.token.cancel()
    job.stream.close()
    job.interrupted = true
    job.done_bytes = Some(b"")
    if job.server.sessions.get(job.connection) is Some(session) &&
      session.token_gen == job.token_gen {
      session.cancel_token = None
      session.query_state = "cancelled"
    }
  }
}

///|
pub fn ExchangeJob::step(
  self : ExchangeJob,
  now_ms : Int64,
) -> ExchangeStep raise @codec.WireError {
  let job = match self.state {
    Immediate(bytes) => return Done(bytes)
    Prepare(job) => job
  }
  if job.done_bytes is Some(bytes) {
    return Done(bytes)
  }
  job.server.expire(now_ms)
  if job.check_cancelled() {
    job.stream.close()
    if job.server.sessions.get(job.connection) is Some(session) &&
      session.token_gen == job.token_gen {
      session.cancel_token = None
      session.query_state = "cancelled"
      session.abort_error = Some("Interrupted: query was cancelled")
    }
    let bytes = @codec.encode(
      failure("INTERRUPT", "Interrupted: query was cancelled"),
    )
    job.interrupted = true
    job.done_bytes = Some(bytes)
    return Done(bytes)
  }
  let target_reached = inline_target_reached(
    job.inline_rows,
    job.inline_chunks,
    job.inlined_rows,
  )
  let pulled = job.stream.next_chunk() catch {
    error => {
      job.stream.close()
      if job.server.sessions.get(job.connection) is Some(session) &&
        session.token_gen == job.token_gen {
        apply_execution_error_to_session(session, error)
      }
      if error is @backend.Interrupted(_) {
        job.interrupted = true
      }
      let bytes = @codec.encode(execution_error_message(error))
      job.done_bytes = Some(bytes)
      return Done(bytes)
    }
  }
  match pulled {
    Some(chunk) if !target_reached => {
      job.inline_chunks.push(chunk)
      job.inlined_rows += chunk.rows.to_uint64()
      Yield
    }
    _ => {
      let bytes = job.server.finalize_prepare(
        job.connection,
        job.id,
        job.token_gen,
        job.stream,
        job.inline_chunks,
        pulled,
        now_ms,
      )
      job.done_bytes = Some(bytes)
      Done(bytes)
    }
  }
}

///|
fn find_substring_ci(
  haystack : String,
  needle : String,
  start : Int32,
) -> Int32? {
  let h = haystack.to_lower()
  let n = needle.to_lower()
  let hlen = h.length()
  let nlen = n.length()
  if nlen == 0 || start < 0 || start + nlen > hlen {
    return None
  }
  let mut in_single = false
  let mut in_double = false
  let mut i = start
  while i <= hlen - nlen {
    let ch = h[i]
    if in_single {
      if ch == '\'' {
        if i + 1 < hlen && h[i + 1] == '\'' {
          i += 2
          continue
        }
        in_single = false
      }
      i += 1
      continue
    }
    if in_double {
      if ch == '"' {
        if i + 1 < hlen && h[i + 1] == '"' {
          i += 2
          continue
        }
        in_double = false
      }
      i += 1
      continue
    }
    if ch == '\'' {
      in_single = true
      i += 1
      continue
    }
    if ch == '"' {
      in_double = true
      i += 1
      continue
    }
    let mut matched = true
    for j in 0..<nlen {
      if h[i + j] != n[j] {
        matched = false
        break
      }
    }
    if matched {
      return Some(i)
    }
    i += 1
  }
  None
}

///|
fn find_matching_paren(s : String, open_pos : Int32) -> Int32? {
  let len = s.length()
  let mut depth = 0
  let mut in_single = false
  let mut in_double = false
  let mut i = open_pos
  while i < len {
    let ch = s[i]
    if in_single {
      if ch == '\'' {
        if i + 1 < len && s[i + 1] == '\'' {
          i += 2
          continue
        }
        in_single = false
      }
      i += 1
      continue
    }
    if in_double {
      if ch == '"' {
        if i + 1 < len && s[i + 1] == '"' {
          i += 2
          continue
        }
        in_double = false
      }
      i += 1
      continue
    }
    if ch == '\'' {
      in_single = true
    } else if ch == '"' {
      in_double = true
    } else if ch == '(' {
      depth += 1
    } else if ch == ')' {
      depth -= 1
      if depth == 0 {
        return Some(i)
      }
    }
    i += 1
  }
  None
}

///|
fn parse_single_quoted_literal(s : String, start : Int32) -> (String, Int32)? {
  let len = s.length()
  let mut i = start
  while i < len && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r') {
    i += 1
  }
  if i >= len || s[i] != '\'' {
    return None
  }
  i += 1
  let sb = StringBuilder()
  while i < len {
    let ch = s[i]
    if ch == '\'' {
      if i + 1 < len && s[i + 1] == '\'' {
        sb.write_char('\'')
        i += 2
        continue
      }
      return Some((sb.to_string(), i + 1))
    }
    sb.write_char(ch.to_int().unsafe_to_char())
    i += 1
  }
  None
}

///|
fn slice_str(s : String, start : Int32, end : Int32) -> String {
  let sb = StringBuilder()
  for i in start..<end {
    sb.write_char(s[i].to_int().unsafe_to_char())
  }
  sb.to_string()
}

///|
/// Parse `scan_data_from_quack_client('<stream_id>', NULL::STRUCT(col0 T0, ...), ...)`
/// into `(sql_before, sql_after, stream_id, col_names, col_types)`.
fn parse_scan_data_call(
  sql : String,
) -> (String, String, String, Array[String], Array[@engine.LogicalType])? {
  let fn_name = "scan_data_from_quack_client("
  guard find_substring_ci(sql, fn_name, 0) is Some(call_start) else {
    return None
  }
  let open_pos = call_start + fn_name.length() - 1
  guard find_matching_paren(sql, open_pos) is Some(close_pos) else {
    return None
  }
  guard parse_single_quoted_literal(sql, open_pos + 1)
    is Some((stream_id, after_id)) else {
    return None
  }
  let args_rest = slice_str(sql, after_id, close_pos)
  guard find_substring_ci(args_rest, "struct(", 0) is Some(struct_start) else {
    return None
  }
  let struct_open = struct_start + 6
  guard find_matching_paren(args_rest, struct_open) is Some(struct_close) else {
    return None
  }
  let fields_sql = slice_str(args_rest, struct_open + 1, struct_close)
  let ddl = "CREATE TABLE __quack_send_schema(" + fields_sql + ")"
  match @engine.parse_create_table_schema(ddl) {
    Ok((_, columns)) => {
      let names : Array[String] = []
      let types : Array[@engine.LogicalType] = []
      for col in columns {
        names.push(col.0)
        types.push(col.1)
      }
      let sql_before = slice_str(sql, 0, call_start)
      let sql_after = slice_str(sql, close_pos + 1, sql.length())
      Some((sql_before, sql_after, stream_id, names, types))
    }
    _ => None
  }
}

///|
fn Server::handle_send_data(
  self : Server,
  session : Session,
  send : @codec.SendData,
) -> @codec.Message {
  guard session.inbound_send is Some(inbound) &&
    inbound.stream_id == send.stream_id else {
    return failure("Invalid Input", "No active data stream '\{send.stream_id}'")
  }
  if inbound.error is Some(err) {
    return failure("Invalid Input", err)
  }
  if !send.chunks.is_empty() {
    guard send.batch_index is Some(batch_idx) && batch_idx > 0UL else {
      return failure(
        "Invalid Input", "send_data_request is missing its batch index",
      )
    }
    if !inbound.batches.contains(batch_idx) {
      if !inbound.wire_types.is_empty() && send.types != inbound.wire_types {
        inbound.error = Some("send_data schema mismatch")
        return failure("Invalid Input", "send_data schema mismatch")
      }
      let mut batch_bytes = 0L
      for chunk in send.chunks {
        batch_bytes += estimate_chunk_bytes(chunk)
      }
      if inbound.buffered_bytes + batch_bytes >
        self.limits.max_stream_buffered_bytes.to_int64() ||
        self.total_buffered_bytes + batch_bytes >
        self.limits.max_server_buffered_bytes.to_int64() {
        self.backpressure_rejections += 1L
        return failure("Out of Memory", "Send data buffer limit exceeded")
      }
      inbound.wire_types = send.types.copy()
      inbound.batches[batch_idx] = send.chunks
      inbound.buffered_bytes += batch_bytes
      self.total_buffered_bytes += batch_bytes
      if self.total_buffered_bytes > self.peak_buffered_bytes {
        self.peak_buffered_bytes = self.total_buffered_bytes
      }
    }
  }
  if send.total_batches is Some(total) {
    if inbound.total_batches is Some(prev) {
      if prev != total {
        inbound.error = Some("Conflicting terminal batch count")
        return failure("Invalid Input", "Conflicting terminal batch count")
      }
      return response(SendDataResponse(None))
    }
    let mut missing = false
    for idx = 1UL; idx <= total; idx = idx + 1UL {
      if !inbound.batches.contains(idx) {
        missing = true
        break
      }
    }
    if missing {
      inbound.error = Some("Incomplete send_data stream")
      return failure("Invalid Input", "Incomplete send_data stream")
    }
    inbound.total_batches = Some(total)
  }
  response(SendDataResponse(None))
}

///|
fn Server::materialize_inbound_send(
  self : Server,
  session : Session,
  inbound : InboundSend,
  now_ms : Int64,
) -> @codec.Message? {
  if inbound.error is Some(err) {
    self.free_inbound_send(session)
    return Some(failure("Invalid Input", err))
  }
  guard inbound.total_batches is Some(total) else {
    return Some(
      failure("Invalid Input", "Send data stream has not finished yet"),
    )
  }
  let engine_chunks : Array[@engine.Chunk] = []
  for idx = 1UL; idx <= total; idx = idx + 1UL {
    match inbound.batches.get(idx) {
      Some(wire_chunks) =>
        for chunk in wire_chunks {
          let engine_chunk = @backend.from_wire_chunk(
            inbound.schema_types,
            chunk,
          ) catch {
            error => {
              self.free_inbound_send(session)
              apply_execution_error_to_session(session, error)
              return Some(execution_error_message(error))
            }
          }
          engine_chunks.push(engine_chunk)
        }
      None => {
        self.free_inbound_send(session)
        return Some(failure("Invalid Input", "Incomplete send_data stream"))
      }
    }
  }
  let query_id = inbound.query_id
  let sql_before = inbound.sql_before
  let sql_after = inbound.sql_after
  let schema_names = inbound.schema_names
  let schema_types = inbound.schema_types
  self.free_inbound_send(session)
  self.send_catalog_seq += 1UL
  let cat_name = "__quack_send_" + self.send_catalog_seq.to_string()
  let ext_table : @engine.ExternalTable = {
    catalog: cat_name,
    schema: "main",
    name: "data",
    columns: schema_names,
    types: schema_types,
    scan: fn(_) { Ok(engine_chunks) },
    insert: None,
  }
  let ext_cat : @engine.ExternalCatalog = {
    name: cat_name,
    list_schemas: fn() { Ok([]) },
    list_tables: fn(_) { Ok([]) },
    lookup_table: fn(schema, table) {
      if schema.to_lower() == "main" && table.to_lower() == "data" {
        Ok(Some(ext_table))
      } else {
        Ok(None)
      }
    },
    on_begin: None,
    on_commit: None,
    on_rollback: None,
    execute_ddl: None,
  }
  match self.db.attach_catalog(ext_cat) {
    Ok(_) => ()
    Err(error) => {
      let exec_err = @backend.map_engine_error(error)
      apply_execution_error_to_session(session, exec_err)
      return Some(execution_error_message(exec_err))
    }
  }
  let rewritten = sql_before +
    "\"" +
    cat_name +
    "\".\"main\".\"data\"" +
    sql_after
  let inner = @backend.open_stream_on(
    session.conn,
    rewritten,
    cancel=session.cancel_token,
  ) catch {
    error => {
      ignore(self.db.detach_catalog(cat_name))
      apply_execution_error_to_session(session, error)
      return Some(execution_error_message(error))
    }
  }
  let stream : Stream = {
    id: query_id,
    types: inner.types(),
    inner,
    ephemeral_catalog: Some(cat_name),
    retained: [],
    acknowledged: 0UL,
    next_batch_index: 1UL,
    exhausted: false,
    buffered_bytes: 0L,
    last_used_ms: now_ms,
  }
  session.stream = Some(stream)
  None
}

///|
fn Server::handle_connect(
  self : Server,
  connect : @codec.Connect,
  now_ms : Int64,
) -> @codec.Message {
  if connect.minimum > 3UL || connect.maximum < 3UL {
    return failure(
      "Invalid Input", "unsupported Quack version, expected version 3",
    )
  }
  if connect.heartbeat == 0UL || connect.heartbeat > 9223372036854775UL {
    return failure("Invalid Input", "invalid heartbeat lease")
  }
  if connect.token != self.token {
    return failure("Invalid Input", "Authentication failed")
  }
  if self.sessions.length() >= self.limits.max_sessions {
    return failure("Out of Memory", "session limit reached")
  }
  let id = (self.connection_id)()
  if id.length() == 0 || id.length() > 128 || self.sessions.contains(id) {
    return failure("Internal", "host produced an invalid connection identity")
  }
  self.sessions[id] = {
    conn: @backend.open_connection(self.db),
    lease_ms: connect.heartbeat.reinterpret_as_int64() * 1000L,
    client_id_hash: hash_client_id(connect.client_id),
    last_seen: now_ms,
    active_query_id: None,
    active_sql: "",
    query_state: "idle",
    query_started_ms: 0L,
    cancel_token: None,
    token_gen: 0UL,
    abort_error: None,
    stream: None,
    inbound_send: None,
  }
  response(
    Connected({
      version: "quack.mbt",
      platform: "MoonBit",
      protocol: 3UL,
      heartbeat: connect.heartbeat,
    }),
    connection=id,
  )
}

///|
fn Server::handle_non_prepare(
  self : Server,
  request : @codec.Message,
  now_ms : Int64,
) -> @codec.Message {
  if request.body is Connect(connect) {
    return self.handle_connect(connect, now_ms)
  }
  guard self.sessions.get(request.connection) is Some(session) else {
    return failure("Invalid Input", "Invalid connection id")
  }
  session.last_seen = now_ms
  match request.body {
    Fetch(id, index, ack) => self.fetch(session, id, index, ack, now_ms)
    SendData(send) => self.handle_send_data(session, send)
    Cancel(id) => {
      let is_wildcard = id == { upper: 0L, lower: 0UL, }
      if !is_wildcard && session.active_query_id != Some(id) {
        failure("Invalid Input", "Attempted to cancel a different query")
      } else {
        let had_active = session.stream is Some(_) ||
          session.inbound_send is Some(_) ||
          (
            session.cancel_token is Some(token) &&
            !token.is_cancelled() &&
            session.query_state == "active"
          )
        if session.cancel_token is Some(token) {
          token.cancel()
        }
        session.cancel_token = None
        self.free_stream(session)
        self.free_inbound_send(session)
        if session.active_query_id is Some(_) {
          session.query_state = "cancelled"
          session.abort_error = Some("Interrupted: query was cancelled")
        }
        if had_active {
          self.cancelled_queries += 1L
        }
        response(Success)
      }
    }
    Ack(id) => {
      if session.stream is Some(stream) {
        let is_zero = id == { upper: 0L, lower: 0UL, }
        if !is_zero && stream.id != id {
          return failure(
            "Invalid Input", "Attempted to acknowledge a different query",
          )
        }
        session.cancel_token = None
        self.free_stream(session)
        if session.query_state == "active" {
          session.query_state = "finished"
        }
      }
      response(Success)
    }
    Heartbeat => response(Success)
    Disconnect => {
      if session.cancel_token is Some(token) {
        token.cancel()
      }
      session.cancel_token = None
      self.free_stream(session)
      self.free_inbound_send(session)
      session.conn.close()
      self.sessions.remove(request.connection)
      response(Success)
    }
    _ => failure("Not implemented", "message not supported by Quack server")
  }
}

///|
fn Server::fetch(
  self : Server,
  session : Session,
  id : @codec.QueryId,
  index : UInt64,
  ack : UInt64,
  now_ms : Int64,
) -> @codec.Message {
  if session.stream is None &&
    session.inbound_send is Some(inbound) &&
    inbound.query_id == id {
    if self.materialize_inbound_send(session, inbound, now_ms) is Some(err_msg) {
      return err_msg
    }
  }
  if session.stream is None &&
    session.active_query_id == Some(id) &&
    session.abort_error is Some(msg) {
    return failure("INTERRUPT", msg)
  }
  guard session.stream is Some(stream) && stream.id == id else {
    return failure("Invalid Input", "Result has been closed")
  }
  if index == 0UL {
    return failure("Invalid Input", "FETCH_REQUEST is missing its batch index")
  }
  stream.last_used_ms = now_ms
  let max_ack = stream.next_batch_index - 1UL
  let ack_target = if ack > max_ack { max_ack } else { ack }
  if ack_target > stream.acknowledged {
    let evict_count = (ack_target - stream.acknowledged).to_int()
    self.evict_retained(stream, evict_count)
    stream.acknowledged = ack_target
  }
  if index <= stream.acknowledged {
    return failure(
      "Invalid Input", "Result batch has already been acknowledged",
    )
  }
  while !stream.exhausted && stream.next_batch_index <= index {
    if !stream.retained.is_empty() &&
      (
        stream.retained.length() >= self.limits.max_retained_batches ||
        stream.buffered_bytes >=
        self.limits.max_stream_buffered_bytes.to_int64() ||
        self.total_buffered_bytes >=
        self.limits.max_server_buffered_bytes.to_int64()
      ) {
      self.backpressure_rejections += 1L
      return failure(
        "Out of Memory", "Result buffer limit exceeded; acknowledge earlier batches before fetching ahead",
      )
    }
    let next = stream.inner.next_chunk() catch {
      error => {
        self.free_stream(session)
        apply_execution_error_to_session(session, error)
        return execution_error_message(error)
      }
    }
    match next {
      None => {
        stream.exhausted = true
        stream.inner.close()
        if stream.ephemeral_catalog is Some(cat_name) {
          ignore(self.db.detach_catalog(cat_name))
        }
        session.cancel_token = None
        session.query_state = "finished"
      }
      Some(chunk) => {
        self.retain_batch(stream, chunk)
        stream.next_batch_index += 1UL
      }
    }
  }
  let total_batches = stream.next_batch_index - 1UL
  if index > total_batches {
    return response(
      Fetched({
        types: [],
        chunks: [],
        index: None,
        total: Some(total_batches),
      }),
    )
  }
  let offset = (index - stream.acknowledged - 1UL).to_int()
  let batch = stream.retained[offset]
  response(
    Fetched({
      types: stream.types,
      chunks: [batch.chunk],
      index: Some(index),
      total: None,
    }),
  )
}

///|
pub fn Server::start_exchange(
  self : Server,
  bytes : Bytes,
  now_ms : Int64,
) -> ExchangeJob raise @codec.WireError {
  self.expire(now_ms)
  let request = @codec.decode(bytes) catch {
    error => return { state: Immediate(encode_wire_error(error)), }
  }
  if request.body is Prepare(sql, id, inline_rows) {
    guard self.sessions.get(request.connection) is Some(session) else {
      return {
        state: Immediate(
          @codec.encode(failure("Invalid Input", "Invalid connection id")),
        ),
      }
    }
    session.last_seen = now_ms
    if session.cancel_token is Some(prev) {
      prev.cancel()
    }
    self.free_stream(session)
    self.free_inbound_send(session)
    let token = @engine.CancelToken::new()
    session.token_gen += 1UL
    let token_gen = session.token_gen
    session.cancel_token = Some(token)
    session.query_state = "active"
    session.active_sql = sql
    session.active_query_id = Some(id)
    session.query_started_ms = now_ms
    session.abort_error = None
    if parse_scan_data_call(sql)
      is Some((sql_before, sql_after, stream_id, schema_names, schema_types)) {
      session.inbound_send = Some({
        stream_id,
        query_id: id,
        sql_before,
        sql_after,
        schema_names,
        schema_types,
        batches: {},
        wire_types: [],
        total_batches: None,
        buffered_bytes: 0L,
        error: None,
      })
      let encoded = @codec.encode(
        response(
          Prepared({ types: [], names: [], chunks: [], more: true, }, id),
        ),
      )
      return { state: Immediate(encoded), }
    }
    if rewrite_active_connections_sql(sql) is Some(rewritten_sql) {
      let encoded = self.execute_active_connections(
        request.connection,
        session,
        token_gen,
        rewritten_sql,
        id,
        inline_rows,
        now_ms,
      )
      return { state: Immediate(encoded), }
    }
    let stream = @backend.open_stream_on(session.conn, sql, cancel=Some(token)) catch {
      error => {
        apply_execution_error_to_session(session, error)
        return {
          state: Immediate(@codec.encode(execution_error_message(error))),
        }
      }
    }
    return {
      state: Prepare({
        server: self,
        connection: request.connection,
        id,
        token,
        token_gen,
        stream,
        inline_rows,
        inline_chunks: [],
        inlined_rows: 0UL,
        done_bytes: None,
        interrupted: false,
      }),
    }
  }
  let encoded = @codec.encode(self.handle_non_prepare(request, now_ms)) catch {
    error => {
      if self.sessions.get(request.connection) is Some(session) {
        session.cancel_token = None
        session.query_state = "error"
        self.free_stream(session)
        self.free_inbound_send(session)
      }
      encode_wire_error(error)
    }
  }
  { state: Immediate(encoded), }
}

///|
pub fn Server::exchange(
  self : Server,
  bytes : Bytes,
  now_ms : Int64,
) -> Bytes raise @codec.WireError {
  let job = self.start_exchange(bytes, now_ms)
  let mut reply = b""
  while true {
    match job.step(now_ms) {
      Done(result) => {
        reply = result
        break
      }
      Yield => ()
    }
  }
  reply
}
