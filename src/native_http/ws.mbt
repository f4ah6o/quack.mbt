///|
async fn read_ws_binary(ws : @websocket.Conn) -> Bytes {
  let msg = ws.recv()
  guard msg.kind is Binary else { raise ContentType }
  bounded_body(msg)
}

///|
async fn serve_ws_connection(
  request : @http.Request,
  conn : @http.ServerConnection,
  exchange_bytes : async (Bytes) -> Bytes,
) -> Unit {
  let ws = @websocket.from_http_server(request, conn)
  defer ws.close()
  try {
    for ;; {
      let data = read_ws_binary(ws)
      let reply = exchange_bytes(data)
      ws.send_binary(reply)
    }
  } catch {
    @websocket.ConnectionClosed(_, _) => ()
    BodyLimit =>
      ws.send_close(code=@websocket.MessageTooBig, reason="message too large")
    ContentType =>
      ws.send_close(
        code=@websocket.UnsupportedData,
        reason="binary frames required",
      )
    _ => ws.send_close(code=@websocket.InternalError, reason="server error")
  }
}

///|
async fn serve_qmux_connection(
  request : @http.Request,
  conn : @http.ServerConnection,
  exchange_bytes : async (Bytes) -> Bytes,
  config~ : @transport.QMuxConfig = @transport.QMuxConfig::default(),
) -> Unit {
  let ws = @websocket.from_http_server(request, conn)
  defer ws.close()
  let mux = @transport.QMuxEndpoint::new(false, config~)
  try {
    for ;; {
      let raw = read_ws_binary(ws)
      let ctrl_frames = mux.receive_frame(raw)
      for ctrl in ctrl_frames {
        ws.send_binary(ctrl)
      }
      while mux.pop_any_message() is Some((stream_id, payload, win_update)) {
        if win_update is Some(update) {
          ws.send_binary(update)
        }
        let reply = exchange_bytes(payload)
        mux.enqueue_message(stream_id, reply)
      }
      for out_frame in mux.flush_all() {
        ws.send_binary(out_frame)
      }
    }
  } catch {
    @websocket.ConnectionClosed(_, _) => ()
    BodyLimit =>
      ws.send_close(code=@websocket.MessageTooBig, reason="message too large")
    ContentType =>
      ws.send_close(
        code=@websocket.UnsupportedData,
        reason="binary frames required",
      )
    @transport.FlowControl(msg) =>
      ws.send_close(code=@websocket.PolicyViolation, reason=msg)
    @transport.BufferLimit(msg) =>
      ws.send_close(code=@websocket.MessageTooBig, reason=msg)
    _ => ws.send_close(code=@websocket.ProtocolError, reason="qmux error")
  }
}

///|
struct WsClient {
  conn : @websocket.Conn
  mut payload_bytes_sent : Int64
  mut payload_bytes_received : Int64
  mut frames_sent : Int32
  mut frames_received : Int32
}

///|
pub async fn WsClient::connect(url : String) -> WsClient {
  let conn = @websocket.connect(url)
  {
    conn,
    payload_bytes_sent: 0L,
    payload_bytes_received: 0L,
    frames_sent: 0,
    frames_received: 0,
  }
}

///|
pub async fn WsClient::exchange(self : WsClient, bytes : Bytes) -> Bytes {
  @async.with_timeout(8000, () => {
    self.conn.send_binary(bytes)
    self.frames_sent += 1
    self.payload_bytes_sent += bytes.length().to_int64()
    let reply = read_ws_binary(self.conn)
    self.frames_received += 1
    self.payload_bytes_received += reply.length().to_int64()
    reply
  })
}

///|
pub fn WsClient::close(self : WsClient) -> Unit {
  self.conn.close()
}

///|
pub fn WsClient::payload_bytes_sent(self : WsClient) -> Int64 {
  self.payload_bytes_sent
}

///|
pub fn WsClient::payload_bytes_received(self : WsClient) -> Int64 {
  self.payload_bytes_received
}

///|
pub fn WsClient::frames_sent(self : WsClient) -> Int32 {
  self.frames_sent
}

///|
pub fn WsClient::frames_received(self : WsClient) -> Int32 {
  self.frames_received
}

///|
struct QMuxWsClient {
  conn : @websocket.Conn
  mux : @transport.QMuxEndpoint
}

///|
pub async fn QMuxWsClient::connect(
  url : String,
  config~ : @transport.QMuxConfig = @transport.QMuxConfig::default(),
) -> QMuxWsClient {
  let conn = @websocket.connect(url)
  let mux = @transport.QMuxEndpoint::new(true, config~)
  { conn, mux, }
}

///|
pub async fn QMuxWsClient::open_stream(self : QMuxWsClient) -> UInt32 {
  let (stream_id, open_frame) = self.mux.open_stream()
  self.conn.send_binary(open_frame)
  stream_id
}

///|
pub async fn QMuxWsClient::close_stream(
  self : QMuxWsClient,
  stream_id : UInt32,
) -> Unit {
  let close_frame = self.mux.close_stream(stream_id)
  self.conn.send_binary(close_frame)
}

///|
pub async fn QMuxWsClient::exchange_on_stream(
  self : QMuxWsClient,
  stream_id : UInt32,
  bytes : Bytes,
) -> Bytes {
  @async.with_timeout(8000, () => {
    self.mux.enqueue_message(stream_id, bytes)
    for frame in self.mux.flush_stream(stream_id) {
      self.conn.send_binary(frame)
    }
    for ;; {
      let raw = read_ws_binary(self.conn)
      let ctrl_frames = self.mux.receive_frame(raw)
      for ctrl in ctrl_frames {
        self.conn.send_binary(ctrl)
      }
      if self.mux.has_pending_send(stream_id) {
        for frame in self.mux.flush_stream(stream_id) {
          self.conn.send_binary(frame)
        }
      }
      let (msg_opt, win_update) = self.mux.pop_message(stream_id)
      if win_update is Some(update) {
        self.conn.send_binary(update)
      }
      if msg_opt is Some(reply) {
        return reply
      }
    }
  })
}

///|
pub fn QMuxWsClient::stats(self : QMuxWsClient) -> @transport.QMuxStats {
  self.mux.stats()
}

///|
pub fn QMuxWsClient::close(self : QMuxWsClient) -> Unit {
  self.conn.close()
}
