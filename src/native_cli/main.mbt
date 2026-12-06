///|
fn read_u64_le(bytes : Bytes, offset : Int32) -> UInt64 {
  let mut value = 0UL
  for i in 0..<8 {
    value = value | (bytes[offset + i].to_uint64() << (8 * i))
  }
  value
}

///|
fn rotl64(value : UInt64, shift : Int32) -> UInt64 {
  (value << shift) | (value >> (64 - shift))
}

///|
fn make_connection_id_generator(seed : Bytes) -> () -> String {
  let state : FixedArray[UInt64] = [
    read_u64_le(seed, 0),
    read_u64_le(seed, 8),
    read_u64_le(seed, 16),
    read_u64_le(seed, 24),
  ]
  if state[0] == 0UL && state[1] == 0UL && state[2] == 0UL && state[3] == 0UL {
    state[0] = 0x9e3779b97f4a7c15UL
  }
  let digits = "0123456789abcdef"
  () => {
    let id = StringBuilder()
    for _ in 0..<3 {
      let mut word = rotl64(state[1] * 5UL, 7) * 9UL
      let t = state[1] << 17
      state[2] = state[2] ^ state[0]
      state[3] = state[3] ^ state[1]
      state[1] = state[1] ^ state[2]
      state[0] = state[0] ^ state[3]
      state[2] = state[2] ^ t
      state[3] = rotl64(state[3], 45)
      for _ in 0..<8 {
        let byte = (word & 0xffUL).to_int()
        id.write_char(digits[byte >> 4].to_int().unsafe_to_char())
        id.write_char(digits[byte & 15].to_int().unsafe_to_char())
        word = word >> 8
      }
    }
    id.to_string()
  }
}

///|
async fn with_session(
  origin : String,
  token : String,
  body : async (@client.Client) -> Unit,
) -> Unit {
  let client = @client.Client::new()
  ignore(client.receive(@native_http.exchange(origin, client.connect(token))))
  {
    errdefer @async.protect_from_cancel(() => {
      if client.connected() {
        ignore(
          Some(
            client.receive(@native_http.exchange(origin, client.disconnect())),
          ) catch {
            _ => None
          },
        )
      }
    })
    body(client)
  }
  if client.connected() {
    ignore(client.receive(@native_http.exchange(origin, client.disconnect())))
  }
}

///|
async fn drain_remaining(
  client : @client.Client,
  origin : String,
  initial : @codec.QueryResult,
) -> @codec.QueryResult {
  let mut more = initial.more
  while more {
    let batch = client
      .receive(@native_http.exchange(origin, client.fetch()))
      .unwrap()
    for chunk in batch.chunks {
      initial.chunks.push(chunk)
    }
    more = batch.more
  }
  { ..initial, more: false, }
}

///|
async fn run_query(
  client : @client.Client,
  origin : String,
  sql : String,
  inline_rows~ : UInt64? = None,
) -> @codec.QueryResult {
  let initial = client
    .receive(@native_http.exchange(origin, client.query(sql, inline_rows~)))
    .unwrap()
  drain_remaining(client, origin, initial)
}

///|
fn parse_step_delay_ms() -> Int32 {
  match @env.get_env_var("QUACK_DEBUG_STEP_DELAY_MS") {
    None | Some("") => 0
    Some(raw) => {
      let parsed = @string.parse_int64(raw, radix=10) catch { _ => 0L }
      if parsed < 0L {
        0
      } else if parsed > 2000L {
        2000
      } else {
        parsed.to_int()
      }
    }
  }
}

///|
async fn main {
  let args = @env.args()
  let token = @env.get_env_var("QUACK_TOKEN").unwrap_or("")
  match args {
    [_, "serve", address] => {
      guard token != "" else { fail("QUACK_TOKEN is required") }
      guard address.has_prefix("127.0.0.1:") else {
        fail("serve accepts loopback addresses only")
      }
      let step_delay_ms = parse_step_delay_ms()
      let dev = @fs.open("/dev/urandom", mode=ReadOnly)
      let seed = {
        defer dev.close()
        dev.read_exactly(32)
      }
      let server = @server.Server::new(
        token,
        make_connection_id_generator(seed),
      )
      defer server.close()
      @native_http.serve(
        address,
        bytes => {
          let job = server.start_exchange(bytes, @async.now())
          defer job.close()
          let mut reply = b""
          while true {
            match job.step(@async.now()) {
              Done(response_bytes) => {
                reply = response_bytes
                break
              }
              Yield =>
                if step_delay_ms <= 0 {
                  @async.pause()
                } else {
                  let mut waited = 0
                  while waited < step_delay_ms && !job.is_cancelled() {
                    let slice = if step_delay_ms - waited < 10 {
                      step_delay_ms - waited
                    } else {
                      10
                    }
                    @async.sleep(slice)
                    waited += slice
                  }
                }
            }
          }
          reply
        },
        expire=() => server.expire(@async.now()),
        ready=() => println("Listening on \{address}"),
      )
    }
    [_, "query", origin, sql] =>
      with_session(origin, token, client => {
        println(@debug.to_string(run_query(client, origin, sql)))
      })
    [_, "query", "--inline-rows", raw, origin, sql]
    | [_, "query", origin, sql, "--inline-rows", raw] => {
      let rows = @string.parse_uint64(raw, radix=10)
      with_session(origin, token, client => {
        println(
          @debug.to_string(
            run_query(client, origin, sql, inline_rows=Some(rows)),
          ),
        )
      })
    }
    [_, "query-cancel", origin, sql, followup_sql] =>
      with_session(origin, token, client => {
        let initial = client
          .receive(
            @native_http.exchange(
              origin,
              client.query(sql, inline_rows=Some(0UL)),
            ),
          )
          .unwrap()
        let still_more = if initial.more {
          let first = client
            .receive(@native_http.exchange(origin, client.fetch()))
            .unwrap()
          first.more
        } else {
          false
        }
        guard still_more else {
          fail("expected active multi-batch stream before cancel()")
        }
        ignore(client.receive(@native_http.exchange(origin, client.cancel())))
        let after_cancel = Ok(client.fetch()) catch { e => Err(e) }
        guard after_cancel is Err(@client.State(_)) else {
          fail("expected fetch() after cancel() to fail locally")
        }
        let followup_result = run_query(client, origin, followup_sql)
        println(@debug.to_string(followup_result))
      })
    [_, "query-retry", origin, sql] =>
      with_session(origin, token, client => {
        let initial = client
          .receive(
            @native_http.exchange(
              origin,
              client.query(sql, inline_rows=Some(0UL)),
            ),
          )
          .unwrap()
        let result = if initial.more {
          let first = client
            .receive(
              @native_http.exchange(origin, client.fetch_batch(1UL, 0UL)),
            )
            .unwrap()
          let second = client
            .receive(
              @native_http.exchange(origin, client.fetch_batch(1UL, 0UL)),
            )
            .unwrap()
          guard first.chunks == second.chunks else {
            fail("retried batch differed")
          }
          for chunk in second.chunks {
            initial.chunks.push(chunk)
          }
          drain_remaining(client, origin, { ..initial, more: second.more, })
        } else {
          { ..initial, more: false, }
        }
        println(@debug.to_string(result))
      })
    [_, "query-ws", ws_url, sql] => {
      let ws = @native_http.WsClient::connect(ws_url)
      defer ws.close()
      let client = @client.Client::new()
      ignore(client.receive(ws.exchange(client.connect(token))))
      let initial = client.receive(ws.exchange(client.query(sql))).unwrap()
      let mut more = initial.more
      while more {
        let batch = client.receive(ws.exchange(client.fetch())).unwrap()
        for chunk in batch.chunks {
          initial.chunks.push(chunk)
        }
        more = batch.more
      }
      ignore(client.receive(ws.exchange(client.disconnect())))
      println(@debug.to_string({ ..initial, more: false, }))
    }
    [_, "query-qmux", ws_url, sql] => {
      let qmux = @native_http.QMuxWsClient::connect(ws_url)
      defer qmux.close()
      let sid = qmux.open_stream()
      let client = @client.Client::new()
      ignore(
        client.receive(qmux.exchange_on_stream(sid, client.connect(token))),
      )
      let initial = client
        .receive(qmux.exchange_on_stream(sid, client.query(sql)))
        .unwrap()
      let mut more = initial.more
      while more {
        let batch = client
          .receive(qmux.exchange_on_stream(sid, client.fetch()))
          .unwrap()
        for chunk in batch.chunks {
          initial.chunks.push(chunk)
        }
        more = batch.more
      }
      ignore(client.receive(qmux.exchange_on_stream(sid, client.disconnect())))
      qmux.close_stream(sid)
      println(@debug.to_string({ ..initial, more: false, }))
    }
    [_, "bench", layer, workload, address, raw_iters] => {
      let iters = @string.parse_int(raw_iters, radix=10)
      run_bench(layer, workload, address, token, iters)
    }
    [_, "attach-verify", origin] => {
      let session = @remote.RemoteSession::connect(token, bytes => {
        @native_http.exchange_sync(origin, bytes)
      })
      defer session.close()
      let db = @engine.Database::new()
      @remote.attach_remote(db, "rem", session)
      let conn = db.connect()
      defer conn.close()
      let exec_rows = fn(sql : String) -> Array[Array[String]] raise {
        let out = match conn.execute(sql) {
          Ok(o) => o
          Err(err) =>
            fail("attach-verify SQL failed (\{sql}): \{err.message()}")
        }
        let rows : Array[Array[String]] = []
        for chunk in out.chunks {
          for r in 0..<chunk.row_count {
            let row : Array[String] = []
            for c in 0..<chunk.columns.length() {
              row.push(chunk.columns[c].value_at(r).to_canonical_string())
            }
            rows.push(row)
          }
        }
        rows
      }
      // 1. Catalog discovery
      let discovered = exec_rows(
        "SELECT database_name, schema_name, table_name FROM duckdb_tables() WHERE database_name = 'rem' AND table_name = 'items'",
      )
      guard discovered == [["rem", "main", "items"]] else {
        fail("catalog discovery mismatch: \{@debug.to_string(discovered)}")
      }
      // 2. Projection pushdown
      session.clear_recorded_queries()
      let names = exec_rows("SELECT name FROM rem.items ORDER BY name")
      guard names == [["apple"], ["banana"], ["cherry"]] else {
        fail("projection query mismatch: \{@debug.to_string(names)}")
      }
      let mut saw_proj = false
      for q in session.recorded_queries() {
        if q == "SELECT \"name\" FROM \"main\".\"items\"" {
          saw_proj = true
        }
      }
      guard saw_proj else {
        fail("expected projection pushdown SQL in recorded queries")
      }
      // 3. Predicate pushdown
      session.clear_recorded_queries()
      let filtered = exec_rows(
        "SELECT id, name FROM rem.items WHERE id >= 2 ORDER BY id LIMIT 2",
      )
      guard filtered == [["2", "banana"], ["3", "cherry"]] else {
        fail("predicate query mismatch: \{@debug.to_string(filtered)}")
      }
      let mut saw_pred = false
      for q in session.recorded_queries() {
        if q.contains("WHERE") && q.contains("\"id\" >= 2") {
          saw_pred = true
        }
      }
      guard saw_pred else {
        fail("expected predicate pushdown SQL in recorded queries")
      }
      // 4. Local-remote JOIN
      ignore(exec_rows("CREATE TABLE local_qty(item_id INTEGER, qty INTEGER)"))
      ignore(exec_rows("INSERT INTO local_qty VALUES (1, 10), (3, 5)"))
      let joined = exec_rows(
        "SELECT l.item_id, r.name, l.qty FROM local_qty l JOIN rem.items r ON l.item_id = r.id ORDER BY l.item_id",
      )
      guard joined == [["1", "apple", "10"], ["3", "cherry", "5"]] else {
        fail("local-remote join mismatch: \{@debug.to_string(joined)}")
      }
      // 5. Remote write via SEND_DATA (9) -> SEND_DATA_RESPONSE (14)
      let before_send = session.send_data_count()
      ignore(exec_rows("INSERT INTO rem.items VALUES (4, 'date', 4.5)"))
      guard session.send_data_count() > before_send else {
        fail("expected SEND_DATA frames for remote INSERT")
      }
      let after_ins = exec_rows("SELECT id, name FROM rem.items WHERE id = 4")
      guard after_ins == [["4", "date"]] else {
        fail("post-insert query mismatch: \{@debug.to_string(after_ins)}")
      }
      // 6. Transaction rollback and commit
      ignore(exec_rows("BEGIN TRANSACTION"))
      ignore(exec_rows("INSERT INTO rem.items VALUES (5, 'rolled_back', 5.5)"))
      ignore(exec_rows("ROLLBACK"))
      let after_rb = exec_rows("SELECT count(*) FROM rem.items")
      guard after_rb == [["4"]] else {
        fail("post-rollback count mismatch: \{@debug.to_string(after_rb)}")
      }
      ignore(exec_rows("BEGIN TRANSACTION"))
      ignore(exec_rows("INSERT INTO rem.items VALUES (6, 'committed', 6.5)"))
      ignore(exec_rows("COMMIT"))
      let after_commit = exec_rows("SELECT count(*) FROM rem.items")
      guard after_commit == [["5"]] else {
        fail("post-commit count mismatch: \{@debug.to_string(after_commit)}")
      }
      println(
        "ATTACH_VERIFY_OK send_data=\{session.send_data_count()} queries=\{session.recorded_queries().length()}",
      )
    }
    _ =>
      fail(
        "Usage: native_cli serve 127.0.0.1:9494 | query [--inline-rows N] http://host:port SQL | query-ws ws://host:port/quack/ws SQL | query-qmux ws://host:port/quack/qmux SQL | query-cancel ... | query-retry ... | bench LAYER WORKLOAD ADDR ITERS | attach-verify http://host:port",
      )
  }
}

///|
fn bench_sql(workload : String) -> (String, UInt64?) {
  match workload {
    "scalar" => ("SELECT 42 AS answer", None)
    "columnar" => ("SELECT i FROM range(4096) AS t(i)", Some(4096UL))
    "backpressure" => ("SELECT i FROM range(8192) AS t(i)", Some(8192UL))
    _ => ("SELECT 42 AS answer", None)
  }
}

///|
async fn run_bench(
  layer : String,
  workload : String,
  address : String,
  token : String,
  iters : Int32,
) -> Unit {
  let (sql, inline_rows) = bench_sql(workload)
  let mut payload_tx = 0L
  let mut payload_rx = 0L
  let mut wire_tx = 0L
  let mut wire_rx = 0L
  let mut window_updates = 0
  let mut stalls = 0
  let mut peak_buf = 0
  let mut total_rows = 0
  let start_ms = @async.now()
  match layer {
    "memory" => {
      let server = @server.Server::new(token, () => {
        "0123456789abcdef0123456789abcdef0123456789abcdef"
      })
      defer server.close()
      let client = @client.Client::new()
      ignore(client.receive(server.exchange(client.connect(token), 0L)))
      for i in 0..<iters {
        let req = client.query(sql, inline_rows~)
        let resp = server.exchange(req, i.to_int64() + 1L)
        payload_tx += req.length().to_int64()
        payload_rx += resp.length().to_int64()
        wire_tx += req.length().to_int64()
        wire_rx += resp.length().to_int64()
        let res = client.receive(resp).unwrap()
        for chunk in res.chunks {
          total_rows += chunk.rows
        }
        let mut more = res.more
        while more {
          let freq = client.fetch()
          let fresp = server.exchange(freq, i.to_int64() + 1L)
          payload_tx += freq.length().to_int64()
          payload_rx += fresp.length().to_int64()
          wire_tx += freq.length().to_int64()
          wire_rx += fresp.length().to_int64()
          let batch = client.receive(fresp).unwrap()
          for chunk in batch.chunks {
            total_rows += chunk.rows
          }
          more = batch.more
        }
      }
      ignore(client.receive(server.exchange(client.disconnect(), 999L)))
    }
    "http" => {
      let origin = "http://\{address}"
      let client = @client.Client::new()
      ignore(
        client.receive(@native_http.exchange(origin, client.connect(token))),
      )
      for _ in 0..<iters {
        let req = client.query(sql, inline_rows~)
        let resp = @native_http.exchange(origin, req)
        payload_tx += req.length().to_int64()
        payload_rx += resp.length().to_int64()
        // HTTP/1.1 request + response header overhead (~175 B req + ~230 B resp)
        wire_tx += req.length().to_int64() + 175L
        wire_rx += resp.length().to_int64() + 230L
        let res = client.receive(resp).unwrap()
        for chunk in res.chunks {
          total_rows += chunk.rows
        }
        let mut more = res.more
        while more {
          let freq = client.fetch()
          let fresp = @native_http.exchange(origin, freq)
          payload_tx += freq.length().to_int64()
          payload_rx += fresp.length().to_int64()
          wire_tx += freq.length().to_int64() + 175L
          wire_rx += fresp.length().to_int64() + 230L
          let batch = client.receive(fresp).unwrap()
          for chunk in batch.chunks {
            total_rows += chunk.rows
          }
          more = batch.more
        }
      }
      ignore(client.receive(@native_http.exchange(origin, client.disconnect())))
    }
    "ws" => {
      let ws = @native_http.WsClient::connect("ws://\{address}/quack/ws")
      defer ws.close()
      let client = @client.Client::new()
      ignore(client.receive(ws.exchange(client.connect(token))))
      for _ in 0..<iters {
        let req = client.query(sql, inline_rows~)
        let resp = ws.exchange(req)
        payload_tx += req.length().to_int64()
        payload_rx += resp.length().to_int64()
        let req_hdr = if req.length() <= 125 {
          6L
        } else if req.length() <= 65535 {
          8L
        } else {
          14L
        }
        let resp_hdr = if resp.length() <= 125 {
          2L
        } else if resp.length() <= 65535 {
          4L
        } else {
          10L
        }
        wire_tx += req.length().to_int64() + req_hdr
        wire_rx += resp.length().to_int64() + resp_hdr
        let res = client.receive(resp).unwrap()
        for chunk in res.chunks {
          total_rows += chunk.rows
        }
        let mut more = res.more
        while more {
          let freq = client.fetch()
          let fresp = ws.exchange(freq)
          payload_tx += freq.length().to_int64()
          payload_rx += fresp.length().to_int64()
          let fhdr = if fresp.length() <= 125 {
            2L
          } else if fresp.length() <= 65535 {
            4L
          } else {
            10L
          }
          wire_tx += freq.length().to_int64() + 6L
          wire_rx += fresp.length().to_int64() + fhdr
          let batch = client.receive(fresp).unwrap()
          for chunk in batch.chunks {
            total_rows += chunk.rows
          }
          more = batch.more
        }
      }
      ignore(client.receive(ws.exchange(client.disconnect())))
    }
    "qmux" => {
      let bounded = workload == "backpressure"
      let path = if bounded { "/quack/qmux-bounded" } else { "/quack/qmux" }
      let config : @transport.QMuxConfig = if bounded {
        {
          initial_window: 4096,
          max_frame_payload: 2048,
          max_streams: 64,
          max_buffered_bytes: 262144,
          auto_window: true,
        }
      } else {
        @transport.QMuxConfig::default()
      }
      let qmux = @native_http.QMuxWsClient::connect(
        "ws://\{address}\{path}",
        config~,
      )
      defer qmux.close()
      let sid = qmux.open_stream()
      let client = @client.Client::new()
      ignore(
        client.receive(qmux.exchange_on_stream(sid, client.connect(token))),
      )
      for _ in 0..<iters {
        let req = client.query(sql, inline_rows~)
        let resp = qmux.exchange_on_stream(sid, req)
        payload_tx += req.length().to_int64()
        payload_rx += resp.length().to_int64()
        let res = client.receive(resp).unwrap()
        for chunk in res.chunks {
          total_rows += chunk.rows
        }
        let mut more = res.more
        while more {
          let freq = client.fetch()
          let fresp = qmux.exchange_on_stream(sid, freq)
          payload_tx += freq.length().to_int64()
          payload_rx += fresp.length().to_int64()
          let batch = client.receive(fresp).unwrap()
          for chunk in batch.chunks {
            total_rows += chunk.rows
          }
          more = batch.more
        }
      }
      ignore(client.receive(qmux.exchange_on_stream(sid, client.disconnect())))
      qmux.close_stream(sid)
      let st = qmux.stats()
      // Add per-WS-frame header overhead (6 B client->server masked, 4 B server->client unmasked)
      wire_tx = st.wire_bytes_sent + st.frames_sent.to_int64() * 6L
      wire_rx = st.wire_bytes_received + st.frames_received.to_int64() * 4L
      window_updates = st.window_updates_sent + st.window_updates_received
      stalls = st.backpressure_stalls
      peak_buf = st.peak_buffered_bytes
    }
    _ => fail("unknown bench layer: \{layer}")
  }
  let elapsed_ms = @async.now() - start_ms
  println(
    "{\"layer\":\"\{layer}\",\"workload\":\"\{workload}\",\"iters\":\{iters},\"elapsed_ms\":\{elapsed_ms},\"payload_tx\":\{payload_tx},\"payload_rx\":\{payload_rx},\"wire_tx\":\{wire_tx},\"wire_rx\":\{wire_rx},\"window_updates\":\{window_updates},\"stalls\":\{stalls},\"peak_buf\":\{peak_buf},\"total_rows\":\{total_rows}}",
  )
}
