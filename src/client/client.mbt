///|
#derive(Debug)
pub suberror ClientError {
  State(String)
  Remote(@codec.RemoteError)
  Unsupported(String)
}

///|
struct Client {
  mut connection : String
  mut pending : @codec.Body?
  mut sequence : UInt64
}

///|
pub fn Client::new() -> Client {
  { connection: "", pending: None, sequence: 0UL, }
}

///|
pub fn Client::connected(self : Client) -> Bool {
  self.connection != ""
}

///|
pub fn Client::reset(self : Client) -> Unit {
  self.connection = ""
  self.pending = None
  self.sequence = 0UL
}

///|
fn Client::start(
  self : Client,
  body : @codec.Body,
  query~ : UInt64? = None,
) -> Bytes raise {
  if self.pending is Some(_) {
    raise State("request already in flight")
  }
  let bytes = @codec.encode({ connection: self.connection, query, body, })
  self.pending = Some(body)
  bytes
}

///|
pub fn Client::connect(
  self : Client,
  token : String,
  heartbeat~ : UInt64 = 60UL,
) -> Bytes raise {
  if self.connected() {
    raise State("already connected")
  }
  let connect : @codec.Connect = {
    token,
    version: "quack.mbt",
    platform: "MoonBit",
    minimum: 3UL,
    maximum: 3UL,
    client_id: "",
    heartbeat,
  }
  self.start(Connect(connect))
}

///|
pub fn Client::query(self : Client, sql : String) -> Bytes raise {
  if !self.connected() {
    raise State("connection required")
  }
  if self.sequence >= 0xfffffffffffffffeUL {
    raise State("query identity exhausted")
  }
  let sequence = self.sequence + 1UL
  let bytes = self.start(
    Prepare(sql, { upper: 0L, lower: sequence, }, None),
    query=Some(sequence),
  )
  self.sequence = sequence
  bytes
}

///|
pub fn Client::heartbeat(self : Client) -> Bytes raise {
  if !self.connected() {
    raise State("connection required")
  }
  self.start(Heartbeat)
}

///|
pub fn Client::disconnect(self : Client) -> Bytes raise {
  if !self.connected() {
    raise State("connection required")
  }
  self.start(Disconnect)
}

///|
pub fn Client::receive(
  self : Client,
  bytes : Bytes,
) -> @codec.QueryResult? raise {
  guard self.pending is Some(pending) else {
    raise State("unexpected response")
  }
  self.pending = None
  let message = {
    errdefer self.reset()
    @codec.decode(bytes)
  }
  if message.body is Error(error) {
    if error.invalidates || pending is Disconnect {
      self.reset()
    }
    raise Remote(error)
  }
  match (pending, message.body) {
    (Connect(request), Connected(reply)) if reply.protocol == 3UL &&
      reply.heartbeat == request.heartbeat &&
      message.connection != "" => {
      self.connection = message.connection
      None
    }
    (Prepare(_, id, _), Prepared(result, actual)) if id == actual => {
      if result.more {
        raise Unsupported("server requires FETCH to finish this result")
      }
      Some(result)
    }
    (Disconnect, Success) => {
      self.reset()
      None
    }
    (Heartbeat, Success) => None
    _ => {
      self.reset()
      raise State("response does not match pending request")
    }
  }
}
