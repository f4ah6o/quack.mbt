///|
let input : Ref[FixedArray[Byte]] = Ref([])

///|
let output : Ref[Bytes] = Ref(b"")

///|
let client : @client.Client = @client.Client::new()

///|
let server : Ref[@server.Server?] = Ref(None)

///|
let jobs : Map[Int32, @server.ExchangeJob] = Map([])

///|
let next_job_id : Ref[Int32] = Ref(1)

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
fn format_decimal(upper : Int64, lower : UInt64, scale : Int32) -> String {
  let value = (@bigint.BigInt::from_int64(upper) << 64) +
    @bigint.BigInt::from_uint64(lower)
  let negative = value < @bigint.BigInt::from_int(0)
  let digits = value.abs().to_string()
  if scale <= 0 {
    return if negative { "-" + digits } else { digits }
  }
  let scale_int = scale.to_int()
  let mut padded = digits
  while padded.length() <= scale_int {
    padded = "0" + padded
  }
  let cut = padded.length() - scale_int
  let prefix = if negative { "-" } else { "" }
  prefix +
  padded[:cut].to_owned() +
  "." +
  padded[cut:padded.length()].to_owned()
}

///|
fn pad_two_digits(value : Int32) -> String {
  if value < 10 {
    "0" + value.to_string()
  } else {
    value.to_string()
  }
}

///|
fn format_interval_fraction(micros : Int32) -> String {
  if micros == 0 {
    return ""
  }
  let mut digits = micros.to_string()
  while digits.length() < 6 {
    digits = "0" + digits
  }
  let mut end = digits.length()
  while end > 0 && digits[end - 1] == '0' {
    end -= 1
  }
  "." + digits[:end].to_owned()
}

///|
fn format_interval(months : Int32, days : Int32, micros : Int64) -> String {
  let parts : Array[String] = []
  if months != 0 {
    let years = months / 12
    let rem_months = months % 12
    if years != 0 {
      parts.push(
        years.to_string() +
        (if years == 1 || years == -1 { " year" } else { " years" }),
      )
    }
    if rem_months != 0 {
      parts.push(
        rem_months.to_string() +
        (if rem_months == 1 || rem_months == -1 { " month" } else { " months" }),
      )
    }
  }
  if days != 0 {
    parts.push(
      days.to_string() +
      (if days == 1 || days == -1 { " day" } else { " days" }),
    )
  }
  if micros != 0L {
    let negative = micros < 0L
    let raw = @bigint.BigInt::from_int64(micros)
    let magnitude = if negative { -raw } else { raw }
    let million = @bigint.BigInt::from_int(1000000)
    let total_seconds = magnitude / million
    let frac = (magnitude % million).to_int()
    let hour_secs = @bigint.BigInt::from_int(3600)
    let hours = total_seconds / hour_secs
    let rem_secs = (total_seconds % hour_secs).to_int()
    let mins = rem_secs / 60
    let secs = rem_secs % 60
    let mut hh = hours.to_string()
    if hh.length() < 2 {
      hh = "0" + hh
    }
    let sign = if negative { "-" } else { "" }
    parts.push(
      sign +
      hh +
      ":" +
      pad_two_digits(mins) +
      ":" +
      pad_two_digits(secs) +
      format_interval_fraction(frac),
    )
  }
  if parts.is_empty() {
    "00:00:00"
  } else {
    parts.join(" ")
  }
}

///|
fn quote_escaped(text : String) -> String {
  let sb = StringBuilder()
  sb.write_char('\'')
  for ch in text {
    if ch == '\'' || ch == '\\' {
      sb.write_char('\\')
    }
    sb.write_char(ch)
  }
  sb.write_char('\'')
  sb.to_string()
}

///|
fn is_ascii_whitespace(ch : Char) -> Bool {
  match ch {
    ' ' | '\t' | '\n' | '\r' | '\u{b}' | '\u{c}' => true
    _ => false
  }
}

///|
fn format_nested_text(text : String) -> String {
  if text == "" || text.to_lower() == "null" {
    return quote_escaped(text)
  }
  let chars = text.to_array()
  if !chars.is_empty() &&
    (
      is_ascii_whitespace(chars[0]) ||
      is_ascii_whitespace(chars[chars.length() - 1])
    ) {
    return quote_escaped(text)
  }
  for ch in chars {
    match ch {
      ','
      | '\''
      | '"'
      | '{'
      | '}'
      | '['
      | ']'
      | ':'
      | '('
      | ')'
      | '='
      | '\\'
      | '\n'
      | '\t'
      | '\r'
      | '\u{b}'
      | '\u{c}' => return quote_escaped(text)
      _ => ()
    }
  }
  text
}

///|
fn format_nested(typ : @codec.Type, value : @codec.Value) -> String {
  match (typ, value) {
    (_, Null) => "NULL"
    (_, Boolean(value)) => value.to_string()
    (_, Signed(value)) => value.to_string()
    (_, Unsigned(value)) => value.to_string()
    (_, Float(value)) => value.to_string()
    (_, Double(value)) => value.to_string()
    (Decimal(_, scale), Decimal(upper, lower)) =>
      format_decimal(upper, lower, scale)
    (_, Decimal(upper, lower)) => format_decimal(upper, lower, 0)
    (_, Text(value)) => format_nested_text(value)
    (_, Binary(value)) => value.to_string()
    (_, Interval(months, days, micros)) =>
      format_nested_text(format_interval(months, days, micros))
    (_, List(items)) => {
      let inner = match typ {
        List(inner) => inner
        _ => SqlNull
      }
      "[" + items.map(item => format_nested(inner, item)).join(", ") + "]"
    }
    (_, Struct(values)) =>
      match typ {
        Struct(fields) =>
          "{" +
          fields
          .mapi((i, field) => {
            let rendered = if i < values.length() {
              format_nested(field.1, values[i])
            } else {
              "NULL"
            }
            quote_escaped(field.0) + ": " + rendered
          })
          .join(", ") +
          "}"
        _ =>
          "{" +
          values
          .mapi((i, item) => {
            quote_escaped(i.to_string()) + ": " + format_nested(SqlNull, item)
          })
          .join(", ") +
          "}"
      }
    (_, Map(entries)) => {
      let (key_type, val_type) : (@codec.Type, @codec.Type) = match typ {
        Map(kt, vt) => (kt, vt)
        _ => (SqlNull, SqlNull)
      }
      "{" +
      entries
      .map(entry => {
        format_nested(key_type, entry.0) +
        "=" +
        format_nested(val_type, entry.1)
      })
      .join(", ") +
      "}"
    }
  }
}

///|
fn display_value(typ : @codec.Type, value : @codec.Value) -> Json {
  match (typ, value) {
    (_, Null) => Json::null()
    (_, Boolean(value)) => Json::boolean(value)
    (_, Text(value)) => Json::string(value)
    (_, Binary(value)) =>
      Json::array(
        value.to_array().map(byte => Json::number(byte.to_int().to_double())),
      )
    _ => Json::string(format_nested(typ, value))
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
          rows.push(
            chunk.columns.mapi((col_idx, column) => {
              display_value(result.types[col_idx], column[i])
            }),
          )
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
  MissingJob
  InvalidJobId
  UnknownOperation
}

///|
fn allocate_job_id() -> Int32 {
  let mut id = next_job_id.val
  if id <= 0 {
    id = 1
  }
  while jobs.contains(id) {
    id = if id == 2147483647 { 1 } else { id + 1 }
  }
  next_job_id.val = if id == 2147483647 { 1 } else { id + 1 }
  id
}

///|
fn parse_job_id(text : String) -> Int32 raise BridgeError {
  if text.length() == 0 {
    raise InvalidJobId
  }
  let mut acc = 0L
  for ch in text {
    let code = ch.to_int()
    if code < 48 || code > 57 {
      raise InvalidJobId
    }
    acc = acc * 10L + (code - 48).to_int64()
    if acc > 2147483647L {
      raise InvalidJobId
    }
  }
  if acc <= 0L {
    raise InvalidJobId
  }
  acc.to_int()
}

///|
fn server_stats_json(stats : @server.ServerStats) -> Bytes {
  store_json({
    "active_sessions": Json::number(stats.active_sessions.to_double()),
    "active_streams": Json::number(stats.active_streams.to_double()),
    "buffered_bytes": Json::number(stats.buffered_bytes.to_double()),
    "peak_buffered_bytes": Json::number(stats.peak_buffered_bytes.to_double()),
    "retained_batches": Json::number(stats.retained_batches.to_double()),
    "peak_retained_batches": Json::number(
      stats.peak_retained_batches.to_double(),
    ),
    "backpressure_rejections": Json::number(
      stats.backpressure_rejections.to_double(),
    ),
    "cancelled_queries": Json::number(stats.cancelled_queries.to_double()),
    "expired_sessions": Json::number(stats.expired_sessions.to_double()),
    "expired_streams": Json::number(stats.expired_streams.to_double()),
  })
}

///|
fn step_exchange(now_ms : Int64) -> (Int32, Bytes) raise {
  guard server.val is Some(_) else { raise MissingServer }
  let job_id = parse_job_id(input_text())
  guard jobs.get(job_id) is Some(job) else { raise MissingJob }
  let step = {
    errdefer jobs.remove(job_id)
    job.step(now_ms)
  }
  match step {
    @server.Done(bytes) => {
      jobs.remove(job_id)
      (0, bytes)
    }
    @server.Yield => (2, b"")
  }
}

///|
fn close_jobs() -> Unit {
  for _, job in jobs {
    job.close()
  }
  jobs.clear()
  next_job_id.val = 1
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
      close_jobs()
      if server.val is Some(old) {
        old.close()
      }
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
      close_jobs()
      if server.val is Some(instance) {
        instance.close()
      }
      server.val = None
      b""
    }
    9 => client.fetch()
    10 => client.cancel()
    11 => {
      guard server.val is Some(instance) else { raise MissingServer }
      let job = instance.start_exchange(Bytes::from_array(input.val), now_ms)
      let job_id = allocate_job_id()
      jobs[job_id] = job
      @utf8.encode(job_id.to_string())
    }
    13 => client.encode_cancel_active()
    14 => {
      guard server.val is Some(instance) else { raise MissingServer }
      server_stats_json(instance.stats())
    }
    15 => client.query(input_text(), inline_rows=Some(0UL))
    16 => {
      let job_id = parse_job_id(input_text())
      match jobs.get(job_id) {
        Some(job) => if job.is_cancelled() { b"\x01" } else { b"\x00" }
        None => b"\x01"
      }
    }
    _ => raise UnknownOperation
  }
}

///|
fn operate_status(op : Int32, now_ms : Int64) -> (Int32, Bytes) raise {
  if op == 12 {
    step_exchange(now_ms)
  } else {
    (0, operate(op, now_ms))
  }
}

///|
#export_name("operation")
pub fn operation(op : Int32, now_ms : Double) -> Int32 {
  output.val = b""
  let (status, bytes) = operate_status(op, now_ms.to_int64()) catch {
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
  output.val = bytes
  status
}
