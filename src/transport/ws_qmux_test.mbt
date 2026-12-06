///|
test "WebSocket RFC 6455 framing round-trips 7-bit, 16-bit, 64-bit, masked, and fragmented binary messages" {
  // 7-bit unmasked
  let small = b"hello-quack"
  let f1 = @transport.encode_ws_frame(@transport.ws_opcode_binary, small)
  let (d1, n1) = @transport.decode_ws_frame(f1)
  assert_eq(n1, f1.length())
  assert_true(d1.fin)
  assert_false(d1.masked)
  assert_eq(d1.payload, small)

  // 16-bit masked (300 bytes)
  let med_arr = FixedArray::make(300, b'\x00')
  for i in 0..<300 {
    med_arr[i] = (i & 0xff).to_byte()
  }
  let med = Bytes::from_array(med_arr)
  let f2 = @transport.encode_ws_frame(
    @transport.ws_opcode_binary,
    med,
    mask_key=Some(b"\x12\x34\x56\x78"),
  )
  let (d2, n2) = @transport.decode_ws_frame(f2)
  assert_eq(n2, f2.length())
  assert_true(d2.masked)
  assert_eq(d2.payload, med)

  // 64-bit unmasked (70000 bytes)
  let large_arr = FixedArray::make(70000, b'\x00')
  for i in 0..<70000 {
    large_arr[i] = ((i * 31) & 0xff).to_byte()
  }
  let large = Bytes::from_array(large_arr)
  let f3 = @transport.encode_ws_frame(@transport.ws_opcode_binary, large)
  let (d3, n3) = @transport.decode_ws_frame(f3)
  assert_eq(n3, f3.length())
  assert_eq(d3.payload, large)

  // Fragmented masked message
  let fragments = @transport.encode_ws_binary_message(
    med,
    max_frame_bytes=64,
    mask_key=Some(b"\xaa\xbb\xcc\xdd"),
  )
  assert_eq(fragments.length(), 5)
  let reassembled = @transport.decode_ws_binary_message(
    fragments,
    require_masked=true,
  )
  assert_eq(reassembled, med)

  // Reject unmasked when masked is required
  let unmasked_frames = @transport.encode_ws_binary_message(small)
  let rejected = Ok(
    @transport.decode_ws_binary_message(unmasked_frames, require_masked=true),
  ) catch {
    e => Err(e)
  }
  assert_true(rejected is Err(@transport.Protocol(_)))

  // Reject non-zero RSV bits
  let bad_rsv = Bytes::from_array([b'\xc2', b'\x00'])
  let rsv_err = Ok(@transport.decode_ws_frame(bad_rsv)) catch { e => Err(e) }
  assert_true(rsv_err is Err(@transport.Protocol(_)))
}

///|
test "WebSocket transport preserves Quack wire bytes unmodified across scalar and columnar SQL" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "ws-session-1")
  let ws = @transport.WsTransport::new(max_frame_bytes=128)

  // Verify byte-for-byte identity against raw server.exchange
  let connect_req = c.connect("secret")
  let connect_resp = ws.exchange_bytes(s, connect_req, 0L)
  ignore(c.receive(connect_resp))
  assert_true(c.connected())

  let s_ref = @server.Server::new("secret", () => "ws-session-1")
  let c_ref = @client.Client::new()
  let ref_connect_resp = s_ref.exchange(c_ref.connect("secret"), 0L)
  assert_eq(connect_resp, ref_connect_resp)
  ignore(c_ref.receive(ref_connect_resp))

  let q_ws = c.query("SELECT i FROM range(2500) AS t(i)", inline_rows=Some(0UL))
  let q_ref = c_ref.query(
    "SELECT i FROM range(2500) AS t(i)",
    inline_rows=Some(0UL),
  )
  assert_eq(q_ws, q_ref)
  let r_ws = ws.exchange_bytes(s, q_ws, 1L)
  let r_ref = s_ref.exchange(q_ref, 1L)
  assert_eq(r_ws, r_ref)
  ignore(c.receive(r_ws))
  ignore(c_ref.receive(r_ref))

  let f_ws = c.fetch()
  let f_ref = c_ref.fetch()
  let fb_ws = ws.exchange_bytes(s, f_ws, 2L)
  let fb_ref = s_ref.exchange(f_ref, 2L)
  assert_eq(fb_ws, fb_ref)
  let batch = c.receive(fb_ws).unwrap()
  assert_eq(batch.chunks[0].rows, 2048)

  // Finish remaining batch + terminal over WS
  let rest = c.receive(ws.exchange_bytes(s, c.fetch(), 3L)).unwrap()
  assert_eq(rest.chunks[0].rows, 452)
  let done = c.receive(ws.exchange_bytes(s, c.fetch(), 4L)).unwrap()
  assert_false(done.more)
  ignore(c.receive(ws.exchange_bytes(s, c.disconnect(), 5L)))
  assert_false(c.connected())
  assert_true(ws.stats().frames_sent > 0)
  assert_true(
    ws.stats().wire_bytes_received > ws.stats().payload_bytes_received,
  )
}

///|
test "QMux frame codec round-trip and validation" {
  let payload = b"\x01\x02\x03\x04\x05"
  let encoded = @transport.encode_qmux_frame({
    kind: @transport.Data,
    end_msg: true,
    stream_id: 7U,
    value: 5U,
    payload,
  })
  assert_eq(encoded.length(), @transport.qmux_header_bytes + 5)
  let decoded = @transport.decode_qmux_frame(encoded)
  assert_eq(decoded.kind, @transport.Data)
  assert_true(decoded.end_msg)
  assert_eq(decoded.stream_id, 7U)
  assert_eq(decoded.payload, payload)

  // Reject stream_id == 0
  let bad = Ok(
    @transport.encode_qmux_frame({
      kind: @transport.Open,
      end_msg: false,
      stream_id: 0U,
      value: 1024U,
      payload: b"",
    }),
  ) catch {
    e => Err(e)
  }
  assert_true(bad is Err(@transport.Malformed(_)))
}

///|
test "QMux stream IDs are independent from Quack connection_id and preserve Quack bytes" {
  let counter = Ref(0)
  let server = @server.Server::new("secret", () => {
    counter.val += 1
    "quack-conn-\{counter.val}"
  })
  let config : @transport.QMuxConfig = {
    initial_window: 4096,
    max_frame_payload: 128,
    max_streams: 8,
    max_buffered_bytes: 65536,
    auto_window: true,
  }
  let mux = @transport.QMuxWsTransport::new(config~)

  // Two independent Quack sessions multiplexed on two independent QMux streams (1 and 3)
  let c1 = @client.Client::new()
  let c2 = @client.Client::new()
  let s1 = mux.open_stream()
  let s2 = mux.open_stream()
  assert_eq(s1, 1U)
  assert_eq(s2, 3U)

  ignore(mux.exchange_client(s1, c1, server, c1.connect("secret"), 0L))
  ignore(mux.exchange_client(s2, c2, server, c2.connect("secret"), 1L))
  assert_eq(server.session_count(), 2)

  // Create table on session 1 (stream 1), read on session 2 (stream 3)
  ignore(
    mux.exchange_client(
      s1,
      c1,
      server,
      c1.query("CREATE TABLE t(k INTEGER, v VARCHAR)"),
      2L,
    ),
  )
  ignore(
    mux.exchange_client(
      s2,
      c2,
      server,
      c2.query("INSERT INTO t VALUES (1, 'alpha'), (2, 'beta')"),
      3L,
    ),
  )

  // Also prove a single Quack session can use a brand-new QMux stream ID (5)
  // while keeping its existing Quack connection_id!
  let s3 = mux.open_stream()
  assert_eq(s3, 5U)
  let res1 = mux
    .exchange_client(s3, c1, server, c1.query("SELECT * FROM t ORDER BY k"), 4L)
    .unwrap()
  @debug.assert_eq(res1.chunks[0].columns, [
    [@codec.Signed(1L), @codec.Signed(2L)],
    [@codec.Text("alpha"), @codec.Text("beta")],
  ])

  // Interleave disconnect on original stream IDs
  ignore(mux.exchange_client(s1, c1, server, c1.disconnect(), 5L))
  ignore(mux.exchange_client(s2, c2, server, c2.disconnect(), 6L))
  assert_eq(server.session_count(), 0)
  mux.close_stream(s1)
  mux.close_stream(s2)
  mux.close_stream(s3)
}

///|
test "QMux bounded credit flow control enforces backpressure, window updates, and buffer/stream limits" {
  let config : @transport.QMuxConfig = {
    initial_window: 64,
    max_frame_payload: 32,
    max_streams: 2,
    max_buffered_bytes: 256,
    auto_window: false,
  }
  let sender = @transport.QMuxEndpoint::new(true, config~)
  let receiver = @transport.QMuxEndpoint::new(false, config~)

  let (sid, open_frame) = sender.open_stream()
  ignore(receiver.receive_frame(open_frame))
  assert_eq(sender.send_window(sid), 64)
  assert_eq(receiver.recv_window(sid), 64)

  // Prepare a 100-byte Quack payload (> 64-byte initial window)
  let msg_arr = FixedArray::make(100, b'\x00')
  for i in 0..<100 {
    msg_arr[i] = ((i * 7 + 3) & 0xff).to_byte()
  }
  let msg = Bytes::from_array(msg_arr)
  sender.enqueue_message(sid, msg)

  // First flush can only emit 64 bytes (2 x 32-byte frames), then stalls
  let batch1 = sender.flush_stream(sid)
  assert_eq(batch1.length(), 2)
  assert_eq(sender.send_window(sid), 0)
  assert_true(sender.has_pending_send(sid))
  assert_eq(sender.stats().backpressure_stalls, 1)

  // Deliver batch1 to receiver
  for f in batch1 {
    let ctrl = receiver.receive_frame(f)
    assert_true(ctrl.is_empty())
  }
  assert_eq(receiver.recv_window(sid), 0)

  // Trying to send another frame without window update must fail on receiver with FlowControl
  let forged = @transport.encode_qmux_frame({
    kind: @transport.Data,
    end_msg: false,
    stream_id: sid,
    value: 1U,
    payload: b"\xff",
  })
  let fc_err = Ok(receiver.receive_frame(forged)) catch { e => Err(e) }
  assert_true(fc_err is Err(@transport.FlowControl(_)))

  // Receiver grants 64 bytes of credit via WINDOW_UPDATE
  let win_update = receiver.grant_window(sid, 64)
  ignore(sender.receive_frame(win_update))
  assert_eq(sender.send_window(sid), 64)

  // Sender can now flush the remaining 36 bytes (32 + 4)
  let batch2 = sender.flush_stream(sid)
  assert_eq(batch2.length(), 2)
  assert_false(sender.has_pending_send(sid))
  for f in batch2 {
    ignore(receiver.receive_frame(f))
  }

  let (received_opt, _) = receiver.pop_message(sid)
  assert_eq(received_opt, Some(msg))

  // BufferLimit enforcement
  let big = Bytes::from_array(FixedArray::make(300, b'\xab'))
  let buf_err = Ok(sender.enqueue_message(sid, big)) catch { e => Err(e) }
  assert_true(buf_err is Err(@transport.BufferLimit(_)))

  // StreamLimit enforcement (max_streams = 2)
  ignore(sender.open_stream())
  let stream_err = Ok(sender.open_stream()) catch { e => Err(e) }
  assert_true(stream_err is Err(@transport.StreamLimit(_)))
}

///|
test "QMux over WebSocket streams multi-batch columnar results under tight bounded flow control" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "qmux-col-1")
  let config : @transport.QMuxConfig = {
    initial_window: 2048,
    max_frame_payload: 1024,
    max_streams: 8,
    max_buffered_bytes: 262144,
    auto_window: true,
  }
  let mux = @transport.QMuxWsTransport::new(config~)
  let sid = mux.open_stream()
  ignore(mux.exchange_client(sid, c, s, c.connect("secret"), 0L))

  let initial = mux
    .exchange_client(
      sid,
      c,
      s,
      c.query(
        "SELECT i, i * i AS sq FROM range(4100) AS t(i)",
        inline_rows=Some(0UL),
      ),
      1L,
    )
    .unwrap()
  assert_true(initial.more)

  let mut total = 0L
  let mut more = true
  let mut ts = 2L
  while more {
    let batch = mux.exchange_client(sid, c, s, c.fetch(), ts).unwrap()
    ts += 1L
    for chunk in batch.chunks {
      for v in chunk.columns[0] {
        @debug.assert_eq(v, @codec.Signed(total))
        total += 1L
      }
    }
    more = batch.more
  }
  assert_eq(total, 4100L)
  assert_true(mux.client_stats().window_updates_sent > 0)
  assert_true(mux.server_stats().window_updates_received > 0)
  assert_true(mux.server_stats().backpressure_stalls > 0)
  assert_true(
    mux.client_stats().peak_buffered_bytes <= config.max_buffered_bytes,
  )
  assert_true(
    mux.server_stats().peak_buffered_bytes <= config.max_buffered_bytes,
  )

  ignore(mux.exchange_client(sid, c, s, c.disconnect(), ts))
  mux.close_stream(sid)
}
