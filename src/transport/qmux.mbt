///|
#derive(Debug)
pub suberror QMuxError {
  Malformed(String)
  UnknownStream(UInt32)
  StreamExists(UInt32)
  StreamClosed(UInt32)
  StreamLimit(String)
  FlowControl(String)
  BufferLimit(String)
  MessageLimit(String)
  Reset(UInt32, UInt32)
}

///|
pub let qmux_version : Byte = b'\x01'

///|
pub let qmux_header_bytes : Int32 = 12

///|
pub let qmux_flag_end_msg : Byte = b'\x01'

///|
#derive(Debug, Eq)
pub(all) enum QMuxFrameKind {
  Open
  Data
  WindowUpdate
  Close
  Reset
}

///|
#derive(Debug, Eq)
pub(all) struct QMuxFrame {
  kind : QMuxFrameKind
  end_msg : Bool
  stream_id : UInt32
  value : UInt32
  payload : Bytes
}

///|
#derive(Debug, Eq)
pub(all) struct QMuxConfig {
  initial_window : Int32
  max_frame_payload : Int32
  max_streams : Int32
  max_buffered_bytes : Int32
  auto_window : Bool
}

///|
pub fn QMuxConfig::default() -> QMuxConfig {
  {
    initial_window: 65536,
    max_frame_payload: 16384,
    max_streams: 64,
    max_buffered_bytes: 1048576,
    auto_window: true,
  }
}

///|
#derive(Debug, Eq)
pub struct QMuxStats {
  mut frames_sent : Int32
  mut frames_received : Int32
  mut wire_bytes_sent : Int64
  mut wire_bytes_received : Int64
  mut payload_bytes_sent : Int64
  mut payload_bytes_received : Int64
  mut window_updates_sent : Int32
  mut window_updates_received : Int32
  mut backpressure_stalls : Int32
  mut peak_buffered_bytes : Int32
}

///|
pub fn QMuxStats::new() -> QMuxStats {
  {
    frames_sent: 0,
    frames_received: 0,
    wire_bytes_sent: 0L,
    wire_bytes_received: 0L,
    payload_bytes_sent: 0L,
    payload_bytes_received: 0L,
    window_updates_sent: 0,
    window_updates_received: 0,
    backpressure_stalls: 0,
    peak_buffered_bytes: 0,
  }
}

///|
fn kind_to_byte(kind : QMuxFrameKind) -> Byte {
  match kind {
    Open => b'\x01'
    Data => b'\x02'
    WindowUpdate => b'\x03'
    Close => b'\x04'
    Reset => b'\x05'
  }
}

///|
fn byte_to_kind(value : Byte) -> QMuxFrameKind raise QMuxError {
  match value {
    b'\x01' => Open
    b'\x02' => Data
    b'\x03' => WindowUpdate
    b'\x04' => Close
    b'\x05' => Reset
    _ => raise Malformed("unknown QMux frame kind")
  }
}

///|
fn push_u32_be(out : Array[Byte], value : UInt32) -> Unit {
  out.push(((value >> 24) & 0xffU).to_byte())
  out.push(((value >> 16) & 0xffU).to_byte())
  out.push(((value >> 8) & 0xffU).to_byte())
  out.push((value & 0xffU).to_byte())
}

///|
fn read_u32_be(bytes : Bytes, offset : Int32) -> UInt32 {
  (bytes[offset].to_uint() << 24) |
  (bytes[offset + 1].to_uint() << 16) |
  (bytes[offset + 2].to_uint() << 8) |
  bytes[offset + 3].to_uint()
}

///|
pub fn encode_qmux_frame(frame : QMuxFrame) -> Bytes raise QMuxError {
  if frame.stream_id == 0U {
    raise Malformed("QMux stream_id must be non-zero")
  }
  let payload_len = frame.payload.length()
  if payload_len > @codec.max_message_bytes {
    raise MessageLimit("QMux frame payload exceeds message limit")
  }
  let value = match frame.kind {
    Data => payload_len.reinterpret_as_uint()
    _ => {
      if payload_len != 0 {
        raise Malformed("QMux control frame must not carry payload")
      }
      frame.value
    }
  }
  let out : Array[Byte] = []
  out.push(qmux_version)
  out.push(kind_to_byte(frame.kind))
  out.push(if frame.end_msg { qmux_flag_end_msg } else { b'\x00' })
  out.push(b'\x00')
  push_u32_be(out, frame.stream_id)
  push_u32_be(out, value)
  for i in 0..<payload_len {
    out.push(frame.payload[i])
  }
  Bytes::from_array(out)
}

///|
pub fn decode_qmux_frame(bytes : Bytes) -> QMuxFrame raise QMuxError {
  if bytes.length() < qmux_header_bytes {
    raise Malformed("truncated QMux frame header")
  }
  if bytes[0] != qmux_version {
    raise Malformed("unsupported QMux frame version")
  }
  let kind = byte_to_kind(bytes[1])
  let flags = bytes[2]
  if (flags.to_int() & 0xfe) != 0 || bytes[3] != b'\x00' {
    raise Malformed("unsupported QMux flags or reserved byte")
  }
  let end_msg = (flags.to_int() & 0x01) != 0
  let stream_id = read_u32_be(bytes, 4)
  if stream_id == 0U {
    raise Malformed("QMux stream_id must be non-zero")
  }
  let value = read_u32_be(bytes, 8)
  let body_len = bytes.length() - qmux_header_bytes
  match kind {
    Data => {
      if value.reinterpret_as_int() != body_len || body_len < 0 {
        raise Malformed("QMux DATA length mismatch")
      }
      if body_len > @codec.max_message_bytes {
        raise MessageLimit("QMux DATA payload exceeds limit")
      }
      let payload = Bytes::from_array(
        bytes[qmux_header_bytes:bytes.length()].to_array(),
      )
      { kind, end_msg, stream_id, value, payload, }
    }
    _ => {
      if body_len != 0 {
        raise Malformed("unexpected payload on QMux control frame")
      }
      { kind, end_msg, stream_id, value, payload: b"", }
    }
  }
}

///|
priv struct PendingSend {
  bytes : Bytes
  mut offset : Int32
}

///|
priv struct QMuxStream {
  mut send_window : Int32
  mut recv_window : Int32
  pending_send : Array[PendingSend]
  mut recv_buf : Array[Byte]
  completed_messages : Array[Bytes]
  mut closed : Bool
}

///|
struct QMuxEndpoint {
  config : QMuxConfig
  mut next_stream_id : UInt32
  streams : Map[UInt32, QMuxStream]
  mut send_buffered_bytes : Int32
  mut recv_buffered_bytes : Int32
  stats : QMuxStats
}

///|
fn validate_config(config : QMuxConfig) -> QMuxConfig raise QMuxError {
  if config.initial_window <= 0 ||
    config.initial_window > @codec.max_message_bytes {
    raise Malformed("invalid QMux initial_window")
  }
  if config.max_frame_payload <= 0 ||
    config.max_frame_payload > @codec.max_message_bytes {
    raise Malformed("invalid QMux max_frame_payload")
  }
  if config.max_streams <= 0 {
    raise Malformed("invalid QMux max_streams")
  }
  if config.max_buffered_bytes <= 0 ||
    config.max_buffered_bytes > @codec.max_message_bytes {
    raise Malformed("invalid QMux max_buffered_bytes")
  }
  config
}

///|
pub fn QMuxEndpoint::new(
  is_client : Bool,
  config~ : QMuxConfig = QMuxConfig::default(),
) -> QMuxEndpoint raise QMuxError {
  let valid = validate_config(config)
  {
    config: valid,
    next_stream_id: if is_client {
      1U
    } else {
      2U
    },
    streams: {},
    send_buffered_bytes: 0,
    recv_buffered_bytes: 0,
    stats: QMuxStats::new(),
  }
}

///|
fn QMuxEndpoint::update_peak(self : QMuxEndpoint) -> Unit {
  let total = self.send_buffered_bytes + self.recv_buffered_bytes
  if total > self.stats.peak_buffered_bytes {
    self.stats.peak_buffered_bytes = total
  }
}

///|
fn QMuxEndpoint::encode_and_count(
  self : QMuxEndpoint,
  frame : QMuxFrame,
) -> Bytes raise QMuxError {
  let encoded = encode_qmux_frame(frame)
  self.stats.frames_sent += 1
  self.stats.wire_bytes_sent += encoded.length().to_int64()
  if frame.kind is Data {
    self.stats.payload_bytes_sent += frame.payload.length().to_int64()
  }
  if frame.kind is WindowUpdate {
    self.stats.window_updates_sent += 1
  }
  encoded
}

///|
pub fn QMuxEndpoint::open_stream(
  self : QMuxEndpoint,
) -> (UInt32, Bytes) raise QMuxError {
  if self.streams.length() >= self.config.max_streams {
    raise StreamLimit("QMux max concurrent streams exceeded")
  }
  let stream_id = self.next_stream_id
  self.next_stream_id += 2U
  self.streams[stream_id] = {
    send_window: self.config.initial_window,
    recv_window: self.config.initial_window,
    pending_send: [],
    recv_buf: [],
    completed_messages: [],
    closed: false,
  }
  let frame = self.encode_and_count({
    kind: Open,
    end_msg: false,
    stream_id,
    value: self.config.initial_window.reinterpret_as_uint(),
    payload: b"",
  })
  (stream_id, frame)
}

///|
pub fn QMuxEndpoint::enqueue_message(
  self : QMuxEndpoint,
  stream_id : UInt32,
  payload : Bytes,
) -> Unit raise QMuxError {
  guard self.streams.get(stream_id) is Some(stream) else {
    raise UnknownStream(stream_id)
  }
  if stream.closed {
    raise StreamClosed(stream_id)
  }
  let len = payload.length()
  if len > @codec.max_message_bytes {
    raise MessageLimit("Quack message exceeds QMux byte limit")
  }
  if len > self.config.max_buffered_bytes - self.send_buffered_bytes {
    raise BufferLimit("QMux send buffer limit exceeded")
  }
  stream.pending_send.push({ bytes: payload, offset: 0, })
  self.send_buffered_bytes += len
  self.update_peak()
}

///|
pub fn QMuxEndpoint::flush_stream(
  self : QMuxEndpoint,
  stream_id : UInt32,
) -> Array[Bytes] raise QMuxError {
  guard self.streams.get(stream_id) is Some(stream) else {
    raise UnknownStream(stream_id)
  }
  if stream.closed {
    raise StreamClosed(stream_id)
  }
  let out : Array[Bytes] = []
  while !stream.pending_send.is_empty() {
    let head = stream.pending_send[0]
    let remaining = head.bytes.length() - head.offset
    if remaining == 0 {
      ignore(stream.pending_send.remove(0))
      out.push(
        self.encode_and_count({
          kind: Data,
          end_msg: true,
          stream_id,
          value: 0U,
          payload: b"",
        }),
      )
      continue
    }
    if stream.send_window <= 0 {
      self.stats.backpressure_stalls += 1
      break
    }
    let mut chunk_len = remaining
    if chunk_len > self.config.max_frame_payload {
      chunk_len = self.config.max_frame_payload
    }
    if chunk_len > stream.send_window {
      chunk_len = stream.send_window
    }
    let slice = Bytes::from_array(
      head.bytes[head.offset:head.offset + chunk_len].to_array(),
    )
    head.offset += chunk_len
    stream.send_window -= chunk_len
    self.send_buffered_bytes -= chunk_len
    let end_msg = head.offset >= head.bytes.length()
    if end_msg {
      ignore(stream.pending_send.remove(0))
    }
    out.push(
      self.encode_and_count({
        kind: Data,
        end_msg,
        stream_id,
        value: chunk_len.reinterpret_as_uint(),
        payload: slice,
      }),
    )
  }
  out
}

///|
pub fn QMuxEndpoint::flush_all(
  self : QMuxEndpoint,
) -> Array[Bytes] raise QMuxError {
  let out : Array[Bytes] = []
  let ids : Array[UInt32] = []
  for id, stream in self.streams {
    if !stream.closed && !stream.pending_send.is_empty() {
      ids.push(id)
    }
  }
  for id in ids {
    for frame in self.flush_stream(id) {
      out.push(frame)
    }
  }
  out
}

///|
pub fn QMuxEndpoint::grant_window(
  self : QMuxEndpoint,
  stream_id : UInt32,
  delta : Int32,
) -> Bytes raise QMuxError {
  guard self.streams.get(stream_id) is Some(stream) else {
    raise UnknownStream(stream_id)
  }
  if stream.closed {
    raise StreamClosed(stream_id)
  }
  if delta <= 0 || delta > @codec.max_message_bytes - stream.recv_window {
    raise FlowControl("invalid QMux window grant")
  }
  stream.recv_window += delta
  self.encode_and_count({
    kind: WindowUpdate,
    end_msg: false,
    stream_id,
    value: delta.reinterpret_as_uint(),
    payload: b"",
  })
}

///|
pub fn QMuxEndpoint::receive_frame(
  self : QMuxEndpoint,
  raw : Bytes,
) -> Array[Bytes] raise QMuxError {
  let frame = decode_qmux_frame(raw)
  self.stats.frames_received += 1
  self.stats.wire_bytes_received += raw.length().to_int64()
  let control_out : Array[Bytes] = []
  match frame.kind {
    Open => {
      if self.streams.contains(frame.stream_id) {
        raise StreamExists(frame.stream_id)
      }
      if self.streams.length() >= self.config.max_streams {
        raise StreamLimit("QMux max concurrent streams exceeded")
      }
      let peer_window = frame.value.reinterpret_as_int()
      let send_window = if peer_window > 0 &&
        peer_window <= @codec.max_message_bytes {
        peer_window
      } else {
        self.config.initial_window
      }
      self.streams[frame.stream_id] = {
        send_window,
        recv_window: self.config.initial_window,
        pending_send: [],
        recv_buf: [],
        completed_messages: [],
        closed: false,
      }
    }
    Data => {
      guard self.streams.get(frame.stream_id) is Some(stream) else {
        raise UnknownStream(frame.stream_id)
      }
      if stream.closed {
        raise StreamClosed(frame.stream_id)
      }
      let len = frame.payload.length()
      if len > stream.recv_window {
        raise FlowControl("QMux peer exceeded receive flow-control window")
      }
      if len > @codec.max_message_bytes - stream.recv_buf.length() {
        raise MessageLimit("reassembled Quack message exceeds byte limit")
      }
      if len > self.config.max_buffered_bytes - self.recv_buffered_bytes {
        raise BufferLimit("QMux receive buffer limit exceeded")
      }
      stream.recv_window -= len
      self.recv_buffered_bytes += len
      self.stats.payload_bytes_received += len.to_int64()
      self.update_peak()
      for i in 0..<len {
        stream.recv_buf.push(frame.payload[i])
      }
      if frame.end_msg {
        let completed = Bytes::from_array(stream.recv_buf)
        stream.recv_buf = []
        stream.completed_messages.push(completed)
      } else if self.config.auto_window &&
        stream.recv_window <= self.config.initial_window / 2 {
        let wanted = self.config.initial_window - stream.recv_window
        let headroom = self.config.max_buffered_bytes - self.recv_buffered_bytes
        let grant = if wanted > headroom { headroom } else { wanted }
        if grant > 0 {
          control_out.push(self.grant_window(frame.stream_id, grant))
        }
      }
    }
    WindowUpdate => {
      guard self.streams.get(frame.stream_id) is Some(stream) else {
        raise UnknownStream(frame.stream_id)
      }
      if stream.closed {
        raise StreamClosed(frame.stream_id)
      }
      let delta = frame.value.reinterpret_as_int()
      if delta <= 0 || delta > @codec.max_message_bytes - stream.send_window {
        raise FlowControl("QMux WINDOW_UPDATE overflow or zero delta")
      }
      stream.send_window += delta
      self.stats.window_updates_received += 1
    }
    Close => {
      guard self.streams.get(frame.stream_id) is Some(stream) else {
        raise UnknownStream(frame.stream_id)
      }
      self.release_stream_buffers(stream)
      stream.closed = true
    }
    Reset => {
      if self.streams.get(frame.stream_id) is Some(stream) {
        self.release_stream_buffers(stream)
        stream.closed = true
      }
      raise Reset(frame.stream_id, frame.value)
    }
  }
  control_out
}

///|
fn QMuxEndpoint::release_stream_buffers(
  self : QMuxEndpoint,
  stream : QMuxStream,
) -> Unit {
  for pending in stream.pending_send {
    self.send_buffered_bytes -= pending.bytes.length() - pending.offset
  }
  stream.pending_send.clear()
  self.recv_buffered_bytes -= stream.recv_buf.length()
  stream.recv_buf = []
  for msg in stream.completed_messages {
    self.recv_buffered_bytes -= msg.length()
  }
  stream.completed_messages.clear()
}

///|
pub fn QMuxEndpoint::pop_message(
  self : QMuxEndpoint,
  stream_id : UInt32,
) -> (Bytes?, Bytes?) raise QMuxError {
  guard self.streams.get(stream_id) is Some(stream) else {
    raise UnknownStream(stream_id)
  }
  if stream.completed_messages.is_empty() {
    return (None, None)
  }
  let msg = stream.completed_messages.remove(0)
  self.recv_buffered_bytes -= msg.length()
  let win_update : Bytes? = if !stream.closed &&
    stream.recv_window < self.config.initial_window {
    let delta = self.config.initial_window - stream.recv_window
    Some(self.grant_window(stream_id, delta))
  } else {
    None
  }
  (Some(msg), win_update)
}

///|
pub fn QMuxEndpoint::pop_any_message(
  self : QMuxEndpoint,
) -> (UInt32, Bytes, Bytes?)? raise QMuxError {
  for id, stream in self.streams {
    if !stream.completed_messages.is_empty() {
      let (msg, update) = self.pop_message(id)
      if msg is Some(bytes) {
        return Some((id, bytes, update))
      }
    }
  }
  None
}

///|
pub fn QMuxEndpoint::close_stream(
  self : QMuxEndpoint,
  stream_id : UInt32,
) -> Bytes raise QMuxError {
  guard self.streams.get(stream_id) is Some(stream) else {
    raise UnknownStream(stream_id)
  }
  self.release_stream_buffers(stream)
  stream.closed = true
  self.encode_and_count({
    kind: Close,
    end_msg: false,
    stream_id,
    value: 0U,
    payload: b"",
  })
}

///|
pub fn QMuxEndpoint::has_pending_send(
  self : QMuxEndpoint,
  stream_id : UInt32,
) -> Bool {
  match self.streams.get(stream_id) {
    Some(stream) => !stream.pending_send.is_empty()
    None => false
  }
}

///|
pub fn QMuxEndpoint::send_window(
  self : QMuxEndpoint,
  stream_id : UInt32,
) -> Int32 {
  match self.streams.get(stream_id) {
    Some(stream) => stream.send_window
    None => 0
  }
}

///|
pub fn QMuxEndpoint::recv_window(
  self : QMuxEndpoint,
  stream_id : UInt32,
) -> Int32 {
  match self.streams.get(stream_id) {
    Some(stream) => stream.recv_window
    None => 0
  }
}

///|
pub fn QMuxEndpoint::buffered_bytes(self : QMuxEndpoint) -> Int32 {
  self.send_buffered_bytes + self.recv_buffered_bytes
}

///|
pub fn QMuxEndpoint::stats(self : QMuxEndpoint) -> QMuxStats {
  self.stats
}

///|
pub struct QMuxWsTransport {
  client_mux : QMuxEndpoint
  server_mux : QMuxEndpoint
  ws_stats : WsStats
  client_mask_key : Bytes
}

///|
pub fn QMuxWsTransport::new(
  config~ : QMuxConfig = QMuxConfig::default(),
  mask_key~ : Bytes = b"\x37\xfa\x21\x3d",
) -> QMuxWsTransport raise QMuxError {
  {
    client_mux: QMuxEndpoint::new(true, config~),
    server_mux: QMuxEndpoint::new(false, config~),
    ws_stats: WsStats::new(),
    client_mask_key: mask_key,
  }
}

///|
fn QMuxWsTransport::send_client_to_server(
  self : QMuxWsTransport,
  qmux_frame : Bytes,
) -> Array[Bytes] raise {
  let ws_frame = encode_ws_frame(
    ws_opcode_binary,
    qmux_frame,
    fin=true,
    mask_key=Some(self.client_mask_key),
  )
  self.ws_stats.frames_sent += 1
  self.ws_stats.wire_bytes_sent += ws_frame.length().to_int64()
  self.ws_stats.payload_bytes_sent += qmux_frame.length().to_int64()
  let decoded = decode_ws_binary_message([ws_frame], require_masked=true)
  self.server_mux.receive_frame(decoded)
}

///|
fn QMuxWsTransport::send_server_to_client(
  self : QMuxWsTransport,
  qmux_frame : Bytes,
) -> Array[Bytes] raise {
  let ws_frame = encode_ws_frame(
    ws_opcode_binary,
    qmux_frame,
    fin=true,
    mask_key=None,
  )
  self.ws_stats.frames_received += 1
  self.ws_stats.wire_bytes_received += ws_frame.length().to_int64()
  let decoded = decode_ws_binary_message([ws_frame], require_masked=false)
  self.ws_stats.payload_bytes_received += decoded.length().to_int64()
  self.client_mux.receive_frame(decoded)
}

///|
pub fn QMuxWsTransport::open_stream(self : QMuxWsTransport) -> UInt32 raise {
  let (stream_id, open_frame) = self.client_mux.open_stream()
  ignore(self.send_client_to_server(open_frame))
  stream_id
}

///|
pub fn QMuxWsTransport::close_stream(
  self : QMuxWsTransport,
  stream_id : UInt32,
) -> Unit raise {
  let close_frame = self.client_mux.close_stream(stream_id)
  ignore(self.send_client_to_server(close_frame))
}

///|
pub fn QMuxWsTransport::exchange_on_stream(
  self : QMuxWsTransport,
  stream_id : UInt32,
  server : @server.Server,
  request : Bytes,
  now_ms : Int64,
) -> Bytes raise {
  self.client_mux.enqueue_message(stream_id, request)
  while true {
    let frames = self.client_mux.flush_stream(stream_id)
    for frame in frames {
      let ctrl = self.send_client_to_server(frame)
      for reply_ctrl in ctrl {
        ignore(self.send_server_to_client(reply_ctrl))
      }
    }
    if !self.client_mux.has_pending_send(stream_id) {
      break
    }
    if frames.is_empty() {
      raise FlowControl("QMux client send stalled with no window update")
    }
  }
  let (req_opt, req_win_update) = self.server_mux.pop_message(stream_id)
  if req_win_update is Some(update) {
    ignore(self.send_server_to_client(update))
  }
  guard req_opt is Some(server_request) else {
    raise QMuxError::Malformed("server did not receive complete Quack request")
  }
  let server_response = server.exchange(server_request, now_ms)
  self.server_mux.enqueue_message(stream_id, server_response)
  while true {
    let frames = self.server_mux.flush_stream(stream_id)
    for frame in frames {
      let ctrl = self.send_server_to_client(frame)
      for req_ctrl in ctrl {
        ignore(self.send_client_to_server(req_ctrl))
      }
    }
    if !self.server_mux.has_pending_send(stream_id) {
      break
    }
    if frames.is_empty() {
      raise FlowControl("QMux server send stalled with no window update")
    }
  }
  let (resp_opt, resp_win_update) = self.client_mux.pop_message(stream_id)
  if resp_win_update is Some(update) {
    ignore(self.send_client_to_server(update))
  }
  guard resp_opt is Some(client_response) else {
    raise QMuxError::Malformed("client did not receive complete Quack response")
  }
  client_response
}

///|
pub fn QMuxWsTransport::exchange_client(
  self : QMuxWsTransport,
  stream_id : UInt32,
  client : @client.Client,
  server : @server.Server,
  request : Bytes,
  now_ms : Int64,
) -> @codec.QueryResult? raise {
  client.receive(self.exchange_on_stream(stream_id, server, request, now_ms))
}

///|
pub fn QMuxWsTransport::ws_stats(self : QMuxWsTransport) -> WsStats {
  self.ws_stats
}

///|
pub fn QMuxWsTransport::client_stats(self : QMuxWsTransport) -> QMuxStats {
  self.client_mux.stats()
}

///|
pub fn QMuxWsTransport::server_stats(self : QMuxWsTransport) -> QMuxStats {
  self.server_mux.stats()
}
