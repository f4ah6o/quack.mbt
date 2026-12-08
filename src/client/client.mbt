///|
#derive(Debug)
pub suberror ClientError {
  State(String)
  Remote(@codec.RemoteError)
}

///|
priv struct ResultCursor {
  query_id : @codec.QueryId
  names : Array[String]
  mut types : Array[@codec.Type]
  mut contiguous_received : UInt64
  received_sparse : Map[UInt64, Unit]
  mut received_count : UInt64
}

///|
struct Client {
  mut connection : String
  mut pending : @codec.Body?
  mut sequence : UInt64
  mut cursor : ResultCursor?
}

///|
pub fn Client::new() -> Client {
  { connection: "", pending: None, sequence: 0UL, cursor: None, }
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
  self.cursor = None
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
pub fn Client::query(
  self : Client,
  sql : String,
  inline_rows~ : UInt64? = None,
) -> Bytes raise {
  if !self.connected() {
    raise State("connection required")
  }
  if self.cursor is Some(_) {
    raise State("finish or cancel the current result first")
  }
  if self.sequence >= 0xfffffffffffffffeUL {
    raise State("query identity exhausted")
  }
  let sequence = self.sequence + 1UL
  let bytes = self.start(
    Prepare(sql, { upper: 0L, lower: sequence, }, inline_rows),
    query=Some(sequence),
  )
  self.sequence = sequence
  bytes
}

///|
pub fn Client::fetch_batch(
  self : Client,
  index : UInt64,
  ack : UInt64,
) -> Bytes raise {
  guard self.cursor is Some(cursor) else { raise State("no active result") }
  if index == 0UL || ack >= index {
    raise State("invalid batch index or acknowledgment")
  }
  self.start(Fetch(cursor.query_id, index, ack))
}

///|
pub fn Client::fetch(self : Client) -> Bytes raise {
  guard self.cursor is Some(cursor) else { raise State("no active result") }
  self.fetch_batch(cursor.contiguous_received + 1UL, cursor.contiguous_received)
}

///|
pub fn Client::ack(self : Client, id : @codec.QueryId) -> Bytes raise {
  if !self.connected() {
    raise State("connection required")
  }
  self.start(Ack(id))
}

///|
pub fn Client::send_data(
  self : Client,
  data : @codec.SendData,
  query~ : UInt64? = None,
) -> Bytes raise {
  if !self.connected() {
    raise State("connection required")
  }
  self.start(SendData(data), query~)
}

///|
pub fn Client::cancel(self : Client) -> Bytes raise {
  guard self.cursor is Some(cursor) else { raise State("no active result") }
  self.start(Cancel(cursor.query_id))
}

///|
pub fn Client::encode_cancel_active(self : Client) -> Bytes raise {
  if !self.connected() {
    raise State("connection required")
  }
  let id : @codec.QueryId = match self.pending {
    Some(Prepare(_, id, _)) | Some(Fetch(id, _, _)) => id
    _ =>
      match self.cursor {
        Some(cursor) => cursor.query_id
        None => { upper: 0L, lower: 0UL, }
      }
  }
  @codec.encode({ connection: self.connection, query: None, body: Cancel(id), })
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
    if pending is Fetch(_, _, _) && error.kind != "Out of Memory" {
      self.cursor = None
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
        self.cursor = Some({
          query_id: id,
          types: result.types.copy(),
          names: result.names.copy(),
          contiguous_received: 0UL,
          received_sparse: {},
          received_count: 0UL,
        })
      }
      Some(result)
    }
    (Fetch(_, requested_index, _), Fetched(batch)) => {
      guard self.cursor is Some(cursor) else { raise State("no active result") }
      if batch.chunks.is_empty() {
        guard batch.index is None &&
          batch.total is Some(total) &&
          requested_index > total &&
          cursor.contiguous_received == total &&
          cursor.received_count == total &&
          cursor.received_sparse.is_empty() else {
          self.reset()
          raise State("invalid terminal batch count")
        }
        self.cursor = None
        Some({
          types: cursor.types.copy(),
          names: cursor.names.copy(),
          chunks: [],
          more: false,
        })
      } else {
        if cursor.types.is_empty() && !batch.types.is_empty() {
          cursor.types = batch.types.copy()
        }
        if batch.index != Some(requested_index) ||
          batch.total is Some(_) ||
          batch.types != cursor.types ||
          requested_index >= 0xfffffffffffffffeUL {
          self.reset()
          raise State("out-of-order batch or schema mismatch")
        }
        if requested_index == cursor.contiguous_received + 1UL {
          cursor.contiguous_received = requested_index
          cursor.received_count += 1UL
          while cursor.received_sparse.contains(
                  cursor.contiguous_received + 1UL,
                ) {
            let next_idx = cursor.contiguous_received + 1UL
            cursor.received_sparse.remove(next_idx)
            cursor.contiguous_received = next_idx
          }
        } else if requested_index > cursor.contiguous_received &&
          !cursor.received_sparse.contains(requested_index) {
          if cursor.received_sparse.length() >= 1024 {
            self.reset()
            raise State("too many out-of-order batches")
          }
          cursor.received_sparse[requested_index] = ()
          cursor.received_count += 1UL
        }
        Some({
          types: cursor.types.copy(),
          names: cursor.names.copy(),
          chunks: batch.chunks,
          more: true,
        })
      }
    }
    (SendData(_), SendDataResponse(_)) => None
    (Cancel(_), Success) => {
      self.cursor = None
      None
    }
    (Ack(_), Success) => None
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
