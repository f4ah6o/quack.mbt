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
      defer dev.close()
      let next_id = Ref("")
      let server = @server.Server::new(token, () => next_id.val)
      defer server.close()
      @native_http.serve(
        address,
        bytes => {
          let entropy = dev.read_exactly(24)
          let digits = "0123456789abcdef"
          let id = StringBuilder()
          for byte in entropy {
            let value = byte.to_int()
            id.write_char(digits[value >> 4].to_int().unsafe_to_char())
            id.write_char(digits[value & 15].to_int().unsafe_to_char())
          }
          next_id.val = id.to_string()
          server.exchange(bytes, @async.now())
        },
        expire=() => server.expire(@async.now()),
        ready=() => println("Listening on \{address}"),
      )
    }
    [_, "query", origin, sql] => {
      let client = @client.Client::new()
      ignore(
        client.receive(@native_http.exchange(origin, client.connect(token))),
      )
      let result = {
        errdefer @async.protect_from_cancel(() => {
          ignore(
            Some(
              client.receive(@native_http.exchange(origin, client.disconnect())),
            ) catch {
              _ => None
            },
          )
        })
        let initial = client
          .receive(@native_http.exchange(origin, client.query(sql)))
          .unwrap()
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
      ignore(client.receive(@native_http.exchange(origin, client.disconnect())))
      println(@debug.to_string(result))
    }
    _ =>
      fail(
        "Usage: native_cli serve 127.0.0.1:9494 | query http://host:port SQL",
      )
  }
}
