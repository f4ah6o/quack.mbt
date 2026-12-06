///|
#derive(Debug)
pub suberror WsError {
  Malformed(String)
  Protocol(String)
  PayloadLimit(String)
  Closed(Int32, String)
}

///|
pub let ws_opcode_continuation : Byte = b'\x00'

///|
pub let ws_opcode_text : Byte = b'\x01'

///|
pub let ws_opcode_binary : Byte = b'\x02'

///|
pub let ws_opcode_close : Byte = b'\x08'

///|
pub let ws_opcode_ping : Byte = b'\x09'

///|
pub let ws_opcode_pong : Byte = b'\x0a'

///|
pub let ws_default_max_frame_bytes : Int32 = 65536

///|
#derive(Debug, Eq)
pub(all) struct WsFrame {
  fin : Bool
  opcode : Byte
  masked : Bool
  mask_key : Bytes?
  payload : Bytes
}

///|
#derive(Debug, Eq)
pub struct WsStats {
  mut frames_sent : Int32
  mut frames_received : Int32
  mut wire_bytes_sent : Int64
  mut wire_bytes_received : Int64
  mut payload_bytes_sent : Int64
  mut payload_bytes_received : Int64
}

///|
pub fn WsStats::new() -> WsStats {
  {
    frames_sent: 0,
    frames_received: 0,
    wire_bytes_sent: 0L,
    wire_bytes_received: 0L,
    payload_bytes_sent: 0L,
    payload_bytes_received: 0L,
  }
}

///|
fn is_control_opcode(opcode : Byte) -> Bool {
  (opcode.to_int() & 0x08) != 0
}

///|
pub fn encode_ws_frame(
  opcode : Byte,
  payload : Bytes,
  fin~ : Bool = true,
  mask_key~ : Bytes? = None,
) -> Bytes raise WsError {
  let len = payload.length()
  if len > @codec.max_message_bytes {
    raise PayloadLimit("WebSocket frame exceeds message byte limit")
  }
  if is_control_opcode(opcode) && (!fin || len > 125) {
    raise Protocol("WebSocket control frame must be unfragmented and <= 125 B")
  }
  if mask_key is Some(key) && key.length() != 4 {
    raise Malformed("WebSocket mask key must be 4 bytes")
  }
  let out : Array[Byte] = []
  let first = (if fin { 0x80 } else { 0x00 }) | (opcode.to_int() & 0x0f)
  out.push(first.to_byte())
  let mask_bit = if mask_key is Some(_) { 0x80 } else { 0x00 }
  if len <= 125 {
    out.push((mask_bit | len).to_byte())
  } else if len <= 65535 {
    out.push((mask_bit | 126).to_byte())
    out.push(((len >> 8) & 0xff).to_byte())
    out.push((len & 0xff).to_byte())
  } else {
    out.push((mask_bit | 127).to_byte())
    let len64 = len.to_uint64()
    for shift in [56, 48, 40, 32, 24, 16, 8, 0] {
      out.push(((len64 >> shift) & 0xffUL).to_byte())
    }
  }
  match mask_key {
    Some(key) => {
      for i in 0..<4 {
        out.push(key[i])
      }
      for i in 0..<len {
        let masked_byte = payload[i].to_int() ^ key[i & 3].to_int()
        out.push(masked_byte.to_byte())
      }
    }
    None =>
      for i in 0..<len {
        out.push(payload[i])
      }
  }
  Bytes::from_array(out)
}

///|
pub fn decode_ws_frame(
  bytes : Bytes,
  offset~ : Int32 = 0,
  max_payload~ : Int32 = @codec.max_message_bytes,
) -> (WsFrame, Int32) raise WsError {
  if offset < 0 || bytes.length() - offset < 2 {
    raise Malformed("truncated WebSocket frame header")
  }
  let b0 = bytes[offset].to_int()
  let b1 = bytes[offset + 1].to_int()
  if (b0 & 0x70) != 0 {
    raise Protocol("non-zero WebSocket RSV bits are unsupported")
  }
  let fin = (b0 & 0x80) != 0
  let opcode = (b0 & 0x0f).to_byte()
  let masked = (b1 & 0x80) != 0
  let mut pos = offset + 2
  let len_code = b1 & 0x7f
  let payload_len : Int32 = if len_code <= 125 {
    len_code
  } else if len_code == 126 {
    if bytes.length() - pos < 2 {
      raise Malformed("truncated WebSocket 16-bit payload length")
    }
    let v = (bytes[pos].to_int() << 8) | bytes[pos + 1].to_int()
    pos += 2
    v
  } else {
    if bytes.length() - pos < 8 {
      raise Malformed("truncated WebSocket 64-bit payload length")
    }
    let mut len64 = 0UL
    for i in 0..<8 {
      len64 = (len64 << 8) | bytes[pos + i].to_uint64()
    }
    pos += 8
    if len64 > max_payload.to_uint64() {
      raise PayloadLimit("WebSocket payload exceeds byte limit")
    }
    len64.to_int()
  }
  if is_control_opcode(opcode) && (!fin || payload_len > 125) {
    raise Protocol("invalid WebSocket control frame")
  }
  if payload_len > max_payload {
    raise PayloadLimit("WebSocket payload exceeds byte limit")
  }
  let mask_key : Bytes? = if masked {
    if bytes.length() - pos < 4 {
      raise Malformed("truncated WebSocket mask key")
    }
    let key = Bytes::from_array([
      bytes[pos],
      bytes[pos + 1],
      bytes[pos + 2],
      bytes[pos + 3],
    ])
    pos += 4
    Some(key)
  } else {
    None
  }
  if bytes.length() - pos < payload_len {
    raise Malformed("truncated WebSocket frame payload")
  }
  let payload = match mask_key {
    Some(key) => {
      let decoded = FixedArray::make(payload_len, b'\x00')
      for i in 0..<payload_len {
        decoded[i] = (bytes[pos + i].to_int() ^ key[i & 3].to_int()).to_byte()
      }
      Bytes::from_array(decoded)
    }
    None => Bytes::from_array(bytes[pos:pos + payload_len].to_array())
  }
  ({ fin, opcode, masked, mask_key, payload, }, pos + payload_len)
}

///|
pub fn encode_ws_binary_message(
  payload : Bytes,
  max_frame_bytes~ : Int32 = ws_default_max_frame_bytes,
  mask_key~ : Bytes? = None,
) -> Array[Bytes] raise WsError {
  if max_frame_bytes <= 0 {
    raise Malformed("max_frame_bytes must be positive")
  }
  if payload.length() > @codec.max_message_bytes {
    raise PayloadLimit("WebSocket message exceeds byte limit")
  }
  if payload.is_empty() {
    return [encode_ws_frame(ws_opcode_binary, b"", fin=true, mask_key~)]
  }
  let frames : Array[Bytes] = []
  let mut offset = 0
  let total = payload.length()
  while offset < total {
    let remaining = total - offset
    let chunk_len = if remaining > max_frame_bytes {
      max_frame_bytes
    } else {
      remaining
    }
    let opcode = if offset == 0 {
      ws_opcode_binary
    } else {
      ws_opcode_continuation
    }
    let fin = offset + chunk_len >= total
    let slice = Bytes::from_array(payload[offset:offset + chunk_len].to_array())
    frames.push(encode_ws_frame(opcode, slice, fin~, mask_key~))
    offset += chunk_len
  }
  frames
}

///|
pub fn decode_ws_binary_message(
  frames : Array[Bytes],
  require_masked~ : Bool = false,
  max_message_bytes~ : Int32 = @codec.max_message_bytes,
) -> Bytes raise WsError {
  if frames.is_empty() {
    raise Malformed("empty WebSocket message")
  }
  let out : Array[Byte] = []
  let mut started = false
  let mut finished = false
  for raw in frames {
    let (frame, next) = decode_ws_frame(raw, max_payload=max_message_bytes)
    if next != raw.length() {
      raise Malformed("trailing bytes after WebSocket frame")
    }
    if require_masked && !frame.masked {
      raise Protocol("client-to-server WebSocket frame must be masked")
    }
    if !require_masked && frame.masked {
      raise Protocol("server-to-client WebSocket frame must not be masked")
    }
    if frame.opcode == ws_opcode_ping || frame.opcode == ws_opcode_pong {
      continue
    }
    if frame.opcode == ws_opcode_close {
      let code = if frame.payload.length() >= 2 {
        (frame.payload[0].to_int() << 8) | frame.payload[1].to_int()
      } else {
        1000
      }
      raise Closed(code, "WebSocket peer closed")
    }
    if finished {
      raise Protocol("unexpected WebSocket frame after FIN")
    }
    if !started {
      if frame.opcode != ws_opcode_binary {
        raise Protocol("expected binary WebSocket message")
      }
      started = true
    } else if frame.opcode != ws_opcode_continuation {
      raise Protocol("expected WebSocket continuation frame")
    }
    if frame.payload.length() > max_message_bytes - out.length() {
      raise PayloadLimit("reassembled WebSocket message exceeds byte limit")
    }
    for i in 0..<frame.payload.length() {
      out.push(frame.payload[i])
    }
    if frame.fin {
      finished = true
    }
  }
  if !started || !finished {
    raise Malformed("incomplete WebSocket binary message")
  }
  Bytes::from_array(out)
}

///|
pub struct WsTransport {
  max_frame_bytes : Int32
  client_mask_key : Bytes
  stats : WsStats
}

///|
pub fn WsTransport::new(
  max_frame_bytes~ : Int32 = ws_default_max_frame_bytes,
  mask_key~ : Bytes = b"\x37\xfa\x21\x3d",
) -> WsTransport {
  { max_frame_bytes, client_mask_key: mask_key, stats: WsStats::new(), }
}

///|
pub fn WsTransport::stats(self : WsTransport) -> WsStats {
  self.stats
}

///|
pub fn WsTransport::exchange_bytes(
  self : WsTransport,
  server : @server.Server,
  request : Bytes,
  now_ms : Int64,
) -> Bytes raise {
  let req_frames = encode_ws_binary_message(
    request,
    max_frame_bytes=self.max_frame_bytes,
    mask_key=Some(self.client_mask_key),
  )
  self.stats.frames_sent += req_frames.length()
  self.stats.payload_bytes_sent += request.length().to_int64()
  for frame in req_frames {
    self.stats.wire_bytes_sent += frame.length().to_int64()
  }
  let server_request = decode_ws_binary_message(req_frames, require_masked=true)
  let server_response = server.exchange(server_request, now_ms)
  let resp_frames = encode_ws_binary_message(
    server_response,
    max_frame_bytes=self.max_frame_bytes,
    mask_key=None,
  )
  self.stats.frames_received += resp_frames.length()
  for frame in resp_frames {
    self.stats.wire_bytes_received += frame.length().to_int64()
  }
  let client_response = decode_ws_binary_message(
    resp_frames,
    require_masked=false,
  )
  self.stats.payload_bytes_received += client_response.length().to_int64()
  client_response
}

///|
pub fn exchange_ws(
  client : @client.Client,
  server : @server.Server,
  request : Bytes,
  now_ms : Int64,
  max_frame_bytes~ : Int32 = ws_default_max_frame_bytes,
) -> @codec.QueryResult? raise {
  let transport = WsTransport::new(max_frame_bytes~)
  client.receive(transport.exchange_bytes(server, request, now_ms))
}
