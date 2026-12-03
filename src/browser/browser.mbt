///|
let input : Ref[FixedArray[Byte]] = Ref([])

///|
let output : Ref[Bytes] = Ref(b"")

///|
let client : @client.Client = @client.Client::new()

///|
let server : Ref[@server.Server?] = Ref(None)

///|
#export_name("input_size")
pub fn input_size(size : Int32) -> Unit {
  guard size >= 0 && size <= @codec.max_message_bytes else { return }
  input.val = FixedArray::make(size, b'\x00')
}

///|
#export_name("input_byte")
pub fn input_byte(index : Int32, value : Int32) -> Unit {
  input.val[index] = value.to_byte()
}

///|
#export_name("output_byte")
pub fn output_byte(index : Int32) -> Int32 {
  output.val[index].to_int()
}

///|
#export_name("output_size")
pub fn output_size() -> Int32 {
  output.val.length()
}

///|
#export_name("client_reset")
pub fn client_reset() -> Unit {
  client.reset()
}

///|
fn input_text() -> String raise {
  @utf8.decode(Bytes::from_array(input.val)[:])
}

///|
fn store_json(value : Json) -> Bytes {
  @utf8.encode(value.stringify())
}

///|
fn display_value(value : @codec.Value) -> Json {
  match value {
    Null => Json::null()
    Boolean(value) => Json::boolean(value)
    Signed(value) => Json::string(value.to_string())
    Unsigned(value) => Json::string(value.to_string())
    Float(value) => Json::string(value.to_string())
    Double(value) => Json::string(value.to_string())
    Text(value) => Json::string(value)
    Binary(value) =>
      Json::array(
        value.to_array().map(byte => Json::number(byte.to_int().to_double())),
      )
  }
}

///|
fn receive() -> Bytes raise {
  match client.receive(Bytes::from_array(input.val)) {
    None => store_json({ "connected": Json::boolean(client.connected()) })
    Some(result) => {
      let rows = []
      for chunk in result.chunks {
        for i in 0..<chunk.rows {
          rows.push(chunk.columns.map(column => display_value(column[i])))
        }
      }
      store_json({
        "names": Json::array(result.names.map(name => Json::string(name))),
        "types": Json::array(
          result.types.map(typ => Json::string(@debug.to_string(typ))),
        ),
        "more": Json::boolean(result.more),
        "rows": Json::array(rows.map(row => Json::array(row))),
        "connected": Json::boolean(client.connected()),
      })
    }
  }
}

///|
priv suberror BridgeError {
  MissingServer
  UnknownOperation
}

///|
fn operate(op : Int32, now_ms : Int64) -> Bytes raise {
  match op {
    0 => client.connect(input_text(), heartbeat=30UL)
    1 => client.query(input_text())
    2 => client.disconnect()
    3 => client.heartbeat()
    4 => receive()
    5 => {
      let prefix = input_text()
      let counter = Ref(0UL)
      server.val = Some(
        @server.Server::new("", () => {
          counter.val += 1UL
          "\{prefix}-\{counter.val}"
        }),
      )
      b""
    }
    6 => {
      guard server.val is Some(instance) else { raise MissingServer }
      instance.exchange(Bytes::from_array(input.val), now_ms)
    }
    7 => {
      if server.val is Some(instance) {
        instance.expire(now_ms)
      }
      b""
    }
    8 => {
      if server.val is Some(instance) {
        instance.close()
      }
      server.val = None
      b""
    }
    9 => client.fetch()
    10 => client.cancel()
    _ => raise UnknownOperation
  }
}

///|
#export_name("operation")
pub fn operation(op : Int32, now_ms : Double) -> Int32 {
  output.val = b""
  output.val = operate(op, now_ms.to_int64()) catch {
    @client.Remote(error) => {
      output.val = store_json({
        "error": Json::string(error.message),
        "kind": Json::string(error.kind),
        "connected": Json::boolean(client.connected()),
      })
      return 1
    }
    error => {
      output.val = store_json({
        "error": Json::string(error.to_string()),
        "connected": Json::boolean(client.connected()),
      })
      return 1
    }
  }
  0
}
