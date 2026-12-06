///|
#derive(Eq, Debug)
pub(all) struct QueryId {
  upper : Int64
  lower : UInt64
}

///|
#derive(Eq, Debug)
pub(all) struct Connect {
  token : String
  version : String
  platform : String
  minimum : UInt64
  maximum : UInt64
  client_id : String
  heartbeat : UInt64
}

///|
#derive(Eq, Debug)
pub(all) struct Connected {
  version : String
  platform : String
  protocol : UInt64
  heartbeat : UInt64
}

///|
#derive(Eq, Debug)
pub(all) struct RemoteError {
  message : String
  kind : String
  details : Array[(String, String)]
  invalidates : Bool
}

///|
#derive(Eq, Debug)
pub(all) struct Batch {
  types : Array[Type]
  chunks : Array[Chunk]
  index : UInt64?
  total : UInt64?
}

///|
#derive(Eq, Debug)
pub(all) struct SendData {
  stream_id : String
  types : Array[Type]
  chunks : Array[Chunk]
  total_batches : UInt64?
  batch_index : UInt64?
}

///|
#derive(Eq, Debug)
pub(all) enum Body {
  Connect(Connect)
  Connected(Connected)
  Prepare(String, QueryId, UInt64?)
  Prepared(QueryResult, QueryId)
  Fetch(QueryId, UInt64, UInt64)
  Fetched(Batch)
  SendData(SendData)
  SendDataResponse(UInt64?)
  Cancel(QueryId)
  Ack(QueryId)
  Disconnect
  Heartbeat
  Success
  Error(RemoteError)
}

///|
#derive(Eq, Debug)
pub(all) struct Message {
  connection : String
  query : UInt64?
  body : Body
}

///|
fn Body::tag(self : Body) -> UInt64 {
  match self {
    Connect(_) => 1UL
    Connected(_) => 2UL
    Prepare(_, _, _) => 3UL
    Prepared(_, _) => 4UL
    Fetch(_, _, _) => 7UL
    Fetched(_) => 8UL
    SendData(_) => 9UL
    SendDataResponse(_) => 14UL
    Cancel(_) => 12UL
    Ack(_) => 15UL
    Success => 10UL
    Disconnect => 11UL
    Heartbeat => 16UL
    Error(_) => 100UL
  }
}

///|
fn Reader::query_id_value(self : Reader) -> QueryId raise WireError {
  let upper = self.sleb()
  let lower = self.uleb()
  { upper, lower, }
}

///|
fn Reader::query_id(self : Reader, field : Int32) -> QueryId raise WireError {
  self.field(field)
  self.query_id_value()
}

///|
fn Reader::optional_query_id(
  self : Reader,
  field : Int32,
) -> QueryId raise WireError {
  if self.optional(field) {
    self.query_id_value()
  } else {
    { upper: 0L, lower: 0UL, }
  }
}

///|
fn Writer::query_id(self : Writer, field : Int32, id : QueryId) -> Unit {
  self.field(field)
  self.sleb(id.upper)
  self.uleb(id.lower)
}

///|
fn Reader::prepared(self : Reader) -> Body raise WireError {
  let types = []
  let names = []
  let chunks = []
  if self.optional(1) {
    let count = self.count(max_columns)
    for _ in 0..<count {
      types.push(self.logical_type())
    }
  }
  if self.optional(2) {
    let count = self.count(max_columns)
    for _ in 0..<count {
      names.push(self.text())
    }
  }
  if types.length() != names.length() {
    raise Malformed("result names and types differ")
  }
  let more = self.optional(3) && self.bool()
  if self.optional(4) {
    let count = self.count(max_chunks)
    let remaining : Ref[Int32] = Ref(max_cells)
    for _ in 0..<count {
      if !self.bool() || types.is_empty() {
        raise Malformed("missing DataChunk payload or schema")
      }
      self.field(300)
      let (_, chunk) = self.chunk(
        Some(types),
        max_cells,
        shared_budget=remaining,
      )
      self.field(end_object)
      chunks.push(chunk)
    }
  }
  let id = self.query_id(5)
  Prepared({ types, names, chunks, more, }, id)
}

///|
fn Writer::prepared(
  self : Writer,
  result : QueryResult,
  id : QueryId,
) -> Unit raise WireError {
  if result.types.length() != result.names.length() {
    raise Malformed("result names and types differ")
  }
  if result.types.length() > max_columns || result.chunks.length() > max_chunks {
    raise Limit("result exceeds column or chunk limit")
  }
  if !result.types.is_empty() {
    self.index_field(1, result.types.length().to_uint64())
    for typ in result.types {
      self.logical_type(typ)
    }
    self.index_field(2, result.names.length().to_uint64())
    for name in result.names {
      self.blob(@utf8.encode(name)[:])
    }
  }
  if result.more {
    self.field(3)
    self.fixed(1UL, 1)
  }
  if !result.chunks.is_empty() {
    if result.types.is_empty() {
      raise Malformed("missing chunk schema")
    }
    self.index_field(4, result.chunks.length().to_uint64())
    let remaining : Ref[Int32] = Ref(max_cells)
    for chunk in result.chunks {
      self.fixed(1UL, 1)
      self.field(300)
      self.chunk(result.types, chunk, shared_budget=remaining)
      self.field(end_object)
    }
  }
  self.query_id(5, id)
}

///|
pub fn encode(message : Message) -> Bytes raise WireError {
  let writer : Writer = { bytes: [], }
  writer.index_field(1, message.body.tag())
  writer.text_field(2, message.connection)
  writer.index_field(3, message.query.unwrap_or(unset_index))
  writer.field(end_object)
  match message.body {
    Connect(request) => {
      writer.text_field(1, request.token)
      writer.text_field(2, request.version)
      writer.text_field(3, request.platform)
      writer.index_field(4, request.minimum)
      writer.index_field(5, request.maximum)
      writer.text_field(6, request.client_id)
      writer.index_field(7, request.heartbeat)
    }
    Connected(response) => {
      writer.text_field(1, response.version)
      writer.text_field(2, response.platform)
      writer.index_field(3, response.protocol)
      writer.index_field(4, response.heartbeat)
    }
    Prepare(sql, id, inline_rows) => {
      writer.text_field(1, sql)
      writer.query_id(2, id)
      if inline_rows is Some(rows) {
        writer.index_field(3, rows)
      }
    }
    Prepared(result, id) => writer.prepared(result, id)
    Fetch(id, index, ack) => {
      writer.query_id(1, id)
      if index != 0UL {
        writer.index_field(2, index)
      }
      if ack != 0UL {
        writer.index_field(3, ack)
      }
    }
    Fetched(batch) => {
      if batch.chunks.length() > max_chunks ||
        batch.types.length() > max_columns {
        raise Limit("batch exceeds chunk or column budget")
      }
      if !batch.chunks.is_empty() {
        writer.index_field(1, batch.chunks.length().to_uint64())
      }
      if batch.total is Some(total) {
        writer.index_field(2, total)
      }
      if batch.index is Some(index) {
        writer.index_field(3, index)
      }
    }
    SendData(send) => {
      if send.chunks.length() > max_chunks || send.types.length() > max_columns {
        raise Limit("send_data exceeds chunk or column budget")
      }
      if !send.chunks.is_empty() && send.types.is_empty() {
        raise Malformed("missing send_data chunk schema")
      }
      writer.text_field(1, send.stream_id)
      if !send.chunks.is_empty() {
        writer.index_field(2, send.chunks.length().to_uint64())
      }
      if send.total_batches is Some(total) {
        writer.index_field(3, total)
      }
      if send.batch_index is Some(index) {
        writer.index_field(4, index)
      }
    }
    SendDataResponse(accept_budget) =>
      writer.index_field(1, accept_budget.unwrap_or(unset_index))
    Cancel(id) => writer.query_id(1, id)
    Ack(id) => if id != { upper: 0L, lower: 0UL, } { writer.query_id(1, id) }
    Error(error) => {
      writer.text_field(1, error.message)
      writer.text_field(2, error.kind)
      if !error.details.is_empty() {
        if error.details.length() > 256 {
          raise Limit("too many error details")
        }
        writer.index_field(3, error.details.length().to_uint64())
        for detail in error.details {
          writer.field(0)
          writer.blob(@utf8.encode(detail.0)[:])
          writer.field(1)
          writer.blob(@utf8.encode(detail.1)[:])
          writer.field(end_object)
        }
      }
      if error.invalidates {
        writer.field(4)
        writer.fixed(1UL, 1)
      }
    }
    Disconnect | Heartbeat | Success => ()
  }
  writer.field(end_object)
  match message.body {
    Fetched(batch) => {
      let remaining : Ref[Int32] = Ref(max_cells)
      for chunk in batch.chunks {
        writer.chunk(batch.types, chunk, shared_budget=remaining)
      }
    }
    SendData(send) => {
      let remaining : Ref[Int32] = Ref(max_cells)
      for chunk in send.chunks {
        writer.chunk(send.types, chunk, shared_budget=remaining)
      }
    }
    _ => ()
  }
  if writer.bytes.length() > max_message_bytes {
    raise Limit("message exceeds byte budget")
  }
  Bytes::from_array(writer.bytes)
}

///|
fn Reader::batch(self : Reader) -> Batch raise WireError {
  let count = self.optional_index(1, 0UL)
  if count > max_chunks.to_uint64() {
    raise Limit("too many chunks in batch")
  }
  let total_value = self.optional_index(2, unset_index)
  let index_value = self.optional_index(3, unset_index)
  let total = if total_value == unset_index { None } else { Some(total_value) }
  let index = if index_value == unset_index { None } else { Some(index_value) }
  self.field(end_object)
  let mut schema = None
  let chunks = []
  let remaining : Ref[Int32] = Ref(max_cells)
  for _ in 0..<count.to_int() {
    let (types, chunk) = self.chunk(schema, max_cells, shared_budget=remaining)
    schema = Some(types)
    chunks.push(chunk)
  }
  { types: schema.unwrap_or([]), chunks, index, total, }
}

///|
fn Reader::send_data(self : Reader) -> SendData raise WireError {
  let stream_id = self.optional_text(1)
  let count = self.optional_index(2, 0UL)
  if count > max_chunks.to_uint64() {
    raise Limit("too many chunks in send_data")
  }
  let total_value = self.optional_index(3, unset_index)
  let index_value = self.optional_index(4, unset_index)
  let total_batches = if total_value == unset_index {
    None
  } else {
    Some(total_value)
  }
  let batch_index = if index_value == unset_index {
    None
  } else {
    Some(index_value)
  }
  self.field(end_object)
  let mut schema = None
  let chunks = []
  let remaining : Ref[Int32] = Ref(max_cells)
  for _ in 0..<count.to_int() {
    let (types, chunk) = self.chunk(schema, max_cells, shared_budget=remaining)
    schema = Some(types)
    chunks.push(chunk)
  }
  {
    stream_id,
    types: schema.unwrap_or([]),
    chunks,
    total_batches,
    batch_index,
  }
}

///|
pub fn decode(bytes : Bytes) -> Message raise WireError {
  if bytes.length() > max_message_bytes {
    raise Limit("message exceeds byte budget")
  }
  let reader : Reader = { bytes, position: 0, }
  reader.field(1)
  let tag = reader.uleb()
  let connection = reader.optional_text(2)
  reader.field(3)
  let query_index = reader.uleb()
  let query = if query_index == unset_index { None } else { Some(query_index) }
  reader.field(end_object)
  if tag == 8UL {
    let batch = reader.batch()
    if reader.position != bytes.length() {
      raise Malformed("trailing batch bytes")
    }
    return { connection, query, body: Fetched(batch), }
  }
  if tag == 9UL {
    let send = reader.send_data()
    if reader.position != bytes.length() {
      raise Malformed("trailing send_data bytes")
    }
    return { connection, query, body: SendData(send), }
  }
  let body = match tag {
    1UL => {
      let token = reader.optional_text(1)
      let version = reader.optional_text(2)
      let platform = reader.optional_text(3)
      let minimum = reader.optional_index(4, 0UL)
      let maximum = reader.optional_index(5, 0UL)
      let client_id = reader.optional_text(6)
      let heartbeat = reader.optional_index(7, 0UL)
      Connect({
        token,
        version,
        platform,
        minimum,
        maximum,
        client_id,
        heartbeat,
      })
    }
    2UL => {
      let version = reader.optional_text(1)
      let platform = reader.optional_text(2)
      let protocol = reader.optional_index(3, 0UL)
      let heartbeat = reader.optional_index(4, 0UL)
      Connected({ version, platform, protocol, heartbeat, })
    }
    3UL => {
      let sql = reader.optional_text(1)
      let id = reader.query_id(2)
      let rows = reader.optional_index(3, unset_index)
      Prepare(sql, id, if rows == unset_index { None } else { Some(rows) })
    }
    4UL => reader.prepared()
    7UL => {
      let id = reader.query_id(1)
      let index = reader.optional_index(2, 0UL)
      let ack = reader.optional_index(3, 0UL)
      Fetch(id, index, ack)
    }
    12UL => Cancel(reader.query_id(1))
    14UL => {
      let raw = reader.optional_index(1, unset_index)
      SendDataResponse(if raw == unset_index { None } else { Some(raw) })
    }
    15UL => Ack(reader.optional_query_id(1))
    10UL => Success
    11UL => Disconnect
    16UL => Heartbeat
    100UL => {
      let message = reader.optional_text(1)
      let kind = reader.optional_text(2)
      let details = []
      if reader.optional(3) {
        let count = reader.count(256)
        for _ in 0..<count {
          reader.field(0)
          let key = reader.text()
          reader.field(1)
          let value = reader.text()
          reader.field(end_object)
          details.push((key, value))
        }
      }
      let invalidates = reader.optional(4) && reader.bool()
      Error({ message, kind, details, invalidates, })
    }
    _ => raise Unsupported("Quack message type \{tag}")
  }
  reader.field(end_object)
  if reader.position != bytes.length() {
    raise Malformed("trailing message bytes")
  }
  { connection, query, body, }
}
