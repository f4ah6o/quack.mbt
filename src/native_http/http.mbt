///|
#derive(Debug)
pub suberror TransportError {
  HttpStatus(Int32)
  ContentType
  BodyLimit
}

///|
let media_type : String = "application/vnd.duckdb"

///|
async fn bounded_body(reader : &@io.Reader) -> Bytes {
  let bytes = []
  while reader.read_some(max_len=16384) is Some(block) {
    if block.length() > @codec.max_message_bytes - bytes.length() {
      raise BodyLimit
    }
    for byte in block {
      bytes.push(byte)
    }
  }
  Bytes::from_array(bytes)
}

///|
fn headers(entries : Array[(String, String)]) -> @http.Headers {
  let result = Map([])
  for pair in entries {
    result[@http.CaseInsensitiveString(pair.0)] = pair.1
  }
  result
}

///|
pub async fn exchange(origin : String, bytes : Bytes) -> Bytes {
  @async.with_timeout(8000, () => {
    let client = @http.Client(origin)
    defer client.close()
    let response = client.post(
      "/quack",
      bytes,
      extra_headers=headers([
        ("Content-Type", media_type),
        ("Accept", media_type),
        ("Content-Length", bytes.length().to_string()),
      ]),
    )
    if response.code != 200 {
      raise HttpStatus(response.code)
    }
    if response.headers.get(@http.CaseInsensitiveString("Content-Type")) !=
      Some(media_type) {
      raise ContentType
    }
    bounded_body(client)
  })
}

///|
async fn answer(
  conn : @http.ServerConnection,
  status : Int32,
  reason : String,
  body : Bytes,
  content_type : String,
) -> Unit {
  conn.send_response(
    status,
    reason,
    extra_headers=headers([
      ("Content-Type", content_type),
      ("Content-Length", body.length().to_string()),
      ("Access-Control-Allow-Origin", "*"),
      ("Access-Control-Allow-Methods", "GET, POST, OPTIONS"),
      ("Access-Control-Allow-Headers", "Content-Type, Accept"),
    ]),
  )
  if !body.is_empty() {
    conn.write(body)
  }
  conn.end_response()
}

///|
pub async fn serve(
  address : String,
  exchange_bytes : async (Bytes) -> Bytes,
  expire~ : () -> Unit = () => (),
  ready~ : () -> Unit = () => (),
) -> Unit {
  let listener = @http.Server(@socket.Addr::parse(address), reuse_addr=true)
  defer listener.close()
  ready()
  @async.with_task_group(group => {
    group.spawn_bg(no_wait=true, () => {
      while true {
        @async.sleep(1000)
        expire()
      }
    })
    listener.run_forever(
      (request, reader, conn) => {
        if request.path == "/quack/ws" && request.meth is Get {
          serve_ws_connection(request, conn, exchange_bytes)
          return
        }
        if request.path == "/quack/qmux" && request.meth is Get {
          serve_qmux_connection(request, conn, exchange_bytes)
          return
        }
        if request.path == "/quack/qmux-bounded" && request.meth is Get {
          serve_qmux_connection(request, conn, exchange_bytes, config={
            initial_window: 4096,
            max_frame_payload: 2048,
            max_streams: 64,
            max_buffered_bytes: 262144,
            auto_window: true,
          })
          return
        }
        @async.with_timeout(15000, () => {
          if request.path == "/" && request.meth is Get {
            answer(
              conn, 200, "OK", b"DuckDB Quack RPC endpoint\n", "text/plain",
            )
            return
          }
          if request.path != "/quack" {
            answer(conn, 404, "Not Found", b"", "text/plain")
            return
          }
          match request.meth {
            Options => answer(conn, 204, "No Content", b"", "text/plain")
            Get =>
              answer(
                conn, 200, "OK", b"DuckDB Quack RPC endpoint\n", "text/plain",
              )
            Post => {
              let body = bounded_body(reader) catch {
                BodyLimit => {
                  answer(conn, 413, "Payload Too Large", b"", "text/plain")
                  conn.close()
                  return
                }
                error => raise error
              }
              answer(conn, 200, "OK", exchange_bytes(body), media_type)
            }
            _ => answer(conn, 405, "Method Not Allowed", b"", "text/plain")
          }
        })
      },
      allow_failure=true,
      max_connections=64,
    )
  })
}
