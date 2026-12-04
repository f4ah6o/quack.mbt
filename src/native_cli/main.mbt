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
async fn main {
  let args = @env.args()
  let token = @env.get_env_var("QUACK_TOKEN").unwrap_or("")
  match args {
    [_, "serve", address] => {
      guard token != "" else { fail("QUACK_TOKEN is required") }
      guard address.has_prefix("127.0.0.1:") else {
        fail("serve accepts loopback addresses only")
      }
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
        bytes => server.exchange(bytes, @async.now()),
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
    _ =>
      fail(
        "Usage: native_cli serve 127.0.0.1:9494 | query [--inline-rows N] http://host:port SQL | query-cancel http://host:port SQL FOLLOWUP_SQL | query-retry http://host:port SQL",
      )
  }
}
