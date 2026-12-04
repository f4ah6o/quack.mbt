///|
priv struct Stream {
  id : @codec.QueryId
  types : Array[@codec.Type]
  chunks : Array[@codec.Chunk?]
  mut last_sent : Int32
  mut acknowledged : Int32
}

///|
priv struct Session {
  lease_ms : Int64
  mut last_seen : Int64
  mut active_query_id : @codec.QueryId?
  mut abort_error : String?
  mut stream : Stream?
}

///|
struct Server {
  db : @engine.Database
  token : String
  connection_id : () -> String
  sessions : Map[String, Session]
}

///|
pub fn Server::new(token : String, connection_id : () -> String) -> Server {
  { db: @backend.new_database(), token, connection_id, sessions: {}, }
}

///|
pub fn Server::expire(self : Server, now_ms : Int64) -> Unit {
  let expired = []
  for id, session in self.sessions {
    if now_ms - session.last_seen >= session.lease_ms {
      expired.push(id)
    }
  }
  for id in expired {
    self.sessions.remove(id)
  }
}

///|
pub fn Server::close(self : Server) -> Unit {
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
fn Server::handle(
  self : Server,
  request : @codec.Message,
  now_ms : Int64,
) -> @codec.Message {
  if request.body is Connect(connect) {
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
    if self.sessions.length() >= 32 {
      return failure("Out of Memory", "session limit reached")
    }
    let id = (self.connection_id)()
    if id.length() == 0 || id.length() > 128 || self.sessions.contains(id) {
      return failure("Internal", "host produced an invalid connection identity")
    }
    self.sessions[id] = {
      lease_ms: connect.heartbeat.reinterpret_as_int64() * 1000L,
      last_seen: now_ms,
      active_query_id: None,
      abort_error: None,
      stream: None,
    }
    return response(
      Connected({
        version: "quack.mbt",
        platform: "MoonBit",
        protocol: 3UL,
        heartbeat: connect.heartbeat,
      }),
      connection=id,
    )
  }
  guard self.sessions.get(request.connection) is Some(session) else {
    return failure("Invalid Input", "Invalid connection id")
  }
  session.last_seen = now_ms
  match request.body {
    Prepare(sql, id, inline_rows) => {
      session.active_query_id = Some(id)
      session.abort_error = None
      session.stream = None
      let result = @backend.execute(self.db, sql) catch {
        @backend.Sql(message) => return failure("Invalid Input", message)
        @backend.Unsupported(message) =>
          return failure("Not implemented", message)
        @backend.Limit(message) => return failure("Out of Memory", message)
      }
      let inline_count = match inline_rows {
        Some(0UL) => 0
        Some(limit) => {
          let mut count = 0
          let mut inlined_rows = 0UL
          while count < result.chunks.length() && inlined_rows < limit {
            inlined_rows += result.chunks[count].rows.to_uint64()
            count += 1
          }
          count
        }
        None => if result.chunks.is_empty() { 0 } else { 1 }
      }
      let chunks = []
      for i in 0..<inline_count {
        chunks.push(result.chunks[i])
      }
      let remaining = []
      for i in inline_count..<result.chunks.length() {
        remaining.push(Some(result.chunks[i]))
      }
      let more = !remaining.is_empty()
      if more {
        session.stream = Some({
          id,
          types: result.types,
          chunks: remaining,
          last_sent: 0,
          acknowledged: 0,
        })
      }
      response(Prepared({ ..result, chunks, more, }, id))
    }
    Fetch(id, index, ack) => fetch(session, id, index, ack)
    Cancel(id) => {
      let is_wildcard = id == { upper: 0L, lower: 0UL, }
      if !is_wildcard && session.active_query_id != Some(id) {
        failure("Invalid Input", "Attempted to cancel a different query")
      } else {
        session.stream = None
        if session.active_query_id is Some(_) {
          session.abort_error = Some("Interrupted: query was cancelled")
        }
        response(Success)
      }
    }
    Ack(_) => response(Success)
    Heartbeat => response(Success)
    Disconnect => {
      self.sessions.remove(request.connection)
      response(Success)
    }
    _ => failure("Not implemented", "message not supported by Quack server")
  }
}

///|
fn fetch(
  session : Session,
  id : @codec.QueryId,
  index : UInt64,
  ack : UInt64,
) -> @codec.Message {
  if session.stream is None &&
    session.active_query_id == Some(id) &&
    session.abort_error is Some(msg) {
    return failure("Interrupt", msg)
  }
  guard session.stream is Some(stream) && stream.id == id else {
    return failure("Invalid Input", "Result has been closed")
  }
  if index == 0UL {
    return failure("Invalid Input", "FETCH_REQUEST is missing its batch index")
  }
  let total_batches = stream.chunks.length().to_uint64()
  let ack_limit = if ack > total_batches {
    stream.chunks.length()
  } else {
    ack.to_int()
  }
  if ack_limit > stream.acknowledged {
    for i in stream.acknowledged..<ack_limit {
      stream.chunks[i] = None
    }
    stream.acknowledged = ack_limit
  }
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
  let offset = (index - 1UL).to_int()
  guard stream.chunks[offset] is Some(chunk) else {
    return failure(
      "Invalid Input", "Result batch has already been acknowledged",
    )
  }
  stream.last_sent = stream.last_sent.max(index.to_int())
  response(
    Fetched({
      types: stream.types,
      chunks: [chunk],
      index: Some(index),
      total: None,
    }),
  )
}

///|
pub fn Server::exchange(
  self : Server,
  bytes : Bytes,
  now_ms : Int64,
) -> Bytes raise @codec.WireError {
  self.expire(now_ms)
  let request = @codec.decode(bytes) catch {
    @codec.Unsupported(message) =>
      return @codec.encode(failure("Not implemented", message))
    @codec.Malformed(message) =>
      return @codec.encode(failure("Serialization", message))
    @codec.Limit(message) =>
      return @codec.encode(failure("Out of Memory", message))
  }
  @codec.encode(self.handle(request, now_ms)) catch {
    error => {
      if self.sessions.get(request.connection) is Some(session) {
        session.stream = None
      }
      match error {
        @codec.Unsupported(message) =>
          @codec.encode(failure("Not implemented", message))
        @codec.Malformed(message) =>
          @codec.encode(failure("Serialization", message))
        @codec.Limit(message) =>
          @codec.encode(failure("Out of Memory", message))
      }
    }
  }
}
