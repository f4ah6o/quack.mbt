///|
#derive(Debug)
pub suberror WireError {
  Malformed(String)
  Unsupported(String)
  Limit(String)
}

///|
pub let max_message_bytes : Int32 = 8 * 1024 * 1024

///|
priv struct Reader {
  bytes : Bytes
  mut position : Int32
}

///|
fn Reader::take(self : Reader, size : Int32) -> BytesView raise WireError {
  if size < 0 || size > self.bytes.length() - self.position {
    raise Malformed("truncated field")
  }
  let start = self.position
  self.position += size
  self.bytes[start:self.position]
}

///|
fn Reader::byte(self : Reader) -> UInt64 raise WireError {
  self.take(1)[0].to_uint64()
}

///|
fn Reader::fixed(self : Reader, size : Int32) -> UInt64 raise WireError {
  let bytes = self.take(size)
  let mut bits = 0UL
  for i in 0..<size {
    bits = bits | (bytes[i].to_uint64() << (8 * i))
  }
  bits
}

///|
fn Reader::peek_field(self : Reader) -> Int32 raise WireError {
  let field = self.fixed(2).to_int()
  self.position -= 2
  field
}

///|
fn Reader::field(self : Reader, expected : Int32) -> Unit raise WireError {
  let actual = self.fixed(2).to_int()
  if actual != expected {
    raise Malformed("expected property \{expected}, found \{actual}")
  }
}

///|
fn Reader::optional(self : Reader, id : Int32) -> Bool raise WireError {
  if self.peek_field() == id {
    self.position += 2
    true
  } else {
    false
  }
}

///|
fn Reader::uleb(self : Reader) -> UInt64 raise WireError {
  let mut result = 0UL
  for i in 0..<10 {
    let byte = self.byte()
    if i == 9 && byte > 1UL {
      raise Malformed("unsigned LEB128 overflow")
    }
    result = result | ((byte & 127UL) << (7 * i))
    if byte < 128UL {
      return result
    }
  }
  raise Malformed("unterminated unsigned LEB128")
}

///|
fn Reader::sleb(self : Reader) -> Int64 raise WireError {
  let mut result = 0UL
  for i in 0..<10 {
    let byte = self.byte()
    if i == 9 && byte != 0UL && byte != 127UL {
      raise Malformed("signed LEB128 overflow")
    }
    result = result | ((byte & 127UL) << (7 * i))
    if byte < 128UL {
      let width = 7 * (i + 1)
      if width < 64 && (byte & 64UL) != 0UL {
        result = result | (0xffffffffffffffffUL << width)
      }
      return result.reinterpret_as_int64()
    }
  }
  raise Malformed("unterminated signed LEB128")
}

///|
fn Reader::count(self : Reader, maximum : Int32) -> Int32 raise WireError {
  let length = self.uleb()
  if length > maximum.to_uint64() {
    raise Limit("field cardinality exceeds limit")
  }
  length.to_int()
}

///|
fn Reader::bool(self : Reader) -> Bool raise WireError {
  match self.byte() {
    0UL => false
    1UL => true
    _ => raise Malformed("invalid boolean")
  }
}

///|
fn Reader::blob(self : Reader) -> BytesView raise WireError {
  let length = self.count(max_message_bytes)
  self.take(length)
}

///|
fn decode_utf8(bytes : BytesView) -> String raise WireError {
  @utf8.decode(bytes) catch {
    _ => raise Malformed("invalid UTF-8")
  }
}

///|
fn Reader::text(self : Reader) -> String raise WireError {
  decode_utf8(self.blob())
}

///|
fn Reader::optional_text(self : Reader, id : Int32) -> String raise WireError {
  if self.optional(id) {
    self.text()
  } else {
    ""
  }
}

///|
fn Reader::optional_index(
  self : Reader,
  id : Int32,
  default : UInt64,
) -> UInt64 raise WireError {
  if self.optional(id) {
    self.uleb()
  } else {
    default
  }
}

///|
priv struct Writer {
  bytes : Array[Byte]
}

///|
fn Writer::fixed(self : Writer, value : UInt64, size : Int32) -> Unit {
  for i in 0..<size {
    self.bytes.push((value >> (8 * i)).to_byte())
  }
}

///|
fn Writer::field(self : Writer, id : Int32) -> Unit {
  self.fixed(id.to_uint64(), 2)
}

///|
fn Writer::uleb(self : Writer, value : UInt64) -> Unit {
  let mut remaining = value
  while remaining >= 128UL {
    self.bytes.push(((remaining & 127UL) | 128UL).to_byte())
    remaining = remaining >> 7
  }
  self.bytes.push(remaining.to_byte())
}

///|
fn Writer::sleb(self : Writer, value : Int64) -> Unit {
  let mut remaining = value
  while true {
    let bits = remaining & 127L
    remaining = remaining >> 7
    if (remaining == 0L && bits < 64L) || (remaining == -1L && bits >= 64L) {
      self.bytes.push(bits.to_byte())
      break
    }
    self.bytes.push((bits | 128L).to_byte())
  }
}

///|
fn Writer::index_field(self : Writer, field : Int32, value : UInt64) -> Unit {
  self.field(field)
  self.uleb(value)
}

///|
fn Writer::blob(self : Writer, value : BytesView) -> Unit raise WireError {
  if value.length() > max_message_bytes - self.bytes.length() {
    raise Limit("message exceeds byte budget")
  }
  self.uleb(value.length().to_uint64())
  for byte in value {
    self.bytes.push(byte)
  }
}

///|
fn Writer::text_field(
  self : Writer,
  field : Int32,
  value : String,
) -> Unit raise WireError {
  if value != "" {
    self.field(field)
    self.blob(@utf8.encode(value)[:])
  }
}

///|
let end_object : Int32 = 65535

///|
let unset_index : UInt64 = 0xffffffffffffffffUL
