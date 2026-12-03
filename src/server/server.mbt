///|
priv struct Session {
  lease_ms : Int64
  mut last_seen : Int64
  mut last_query : UInt64?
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
      last_query: None,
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
      if inline_rows is Some(0UL) {
        return failure("Not implemented", "deferred results require FETCH")
      }
      if request.query is Some(query) {
        if session.last_query is Some(last) && query <= last {
          return failure(
            "Not implemented", "replayed or out-of-order client query id",
          )
        }
        session.last_query = Some(query)
      }
      let result = @backend.execute(self.db, sql) catch {
        @backend.Sql(message) => return failure("Invalid Input", message)
        @backend.Unsupported(message) =>
          return failure("Not implemented", message)
        @backend.Limit(message) => return failure("Out of Memory", message)
      }
      response(Prepared(result, id))
    }
    Heartbeat => response(Success)
    Disconnect => {
      self.sessions.remove(request.connection)
      response(Success)
    }
    _ => failure("Not implemented", "message not supported by Quack server")
  }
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
    @codec.Unsupported(message) =>
      @codec.encode(failure("Not implemented", message))
    @codec.Malformed(message) =>
      @codec.encode(failure("Serialization", message))
    @codec.Limit(message) => @codec.encode(failure("Out of Memory", message))
  }
}
