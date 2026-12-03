///|
test "DuckDB BinarySerializer header field order and widths" {
  let message : Message = { connection: "", query: None, body: Success, }
  // Field 1 is uint16, type is ULEB, unset optional_idx is UINT64_MAX.
  let expected = b"\x01\x00\x0a\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\xff\xff"
  assert_eq(encode(message), expected)
  @debug.assert_eq(decode(expected), message)
}

///|
test "typed vectors, arbitrary bytes, Unicode, and independent validity" {
  let message : Message = {
    connection: "",
    query: None,
    body: Prepared(
      {
        types: [Integer, UBigInt, Varchar, Blob],
        names: ["i", "u", "s", "b"],
        chunks: [
          {
            rows: 3,
            columns: [
              [Signed(-2147483648L), Null, Signed(2147483647L)],
              [Unsigned(0xffffffffffffffffUL), Unsigned(0UL), Null],
              [Text("鴨"), Text(""), Null],
              [Binary(b"\x00\xff"), Null, Binary(b"")],
            ],
          },
        ],
        more: false,
      },
      { upper: -9223372036854775808L, lower: 0xffffffffffffffffUL, },
    ),
  }
  let bytes = encode(message)
  @debug.assert_eq(decode(bytes), message)
  for end in 0..<bytes.length() {
    let result = Ok(decode(bytes[:end].to_owned())) catch { e => Err(e) }
    assert_true(result is Err(_))
  }
}

///|
test "reject invalid field widths, unmatched schemas, and overlong integers" {
  let bytes = b"\x01\x00\x0a\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x02\xff\xff\xff\xff"
  let bad = Ok(decode(bytes)) catch { e => Err(e) }
  assert_true(bad is Err(Malformed(_)))
  let result = Ok(
    encode({
      connection: "",
      query: None,
      body: Prepared(
        {
          types: [TinyInt],
          names: ["i"],
          chunks: [{ rows: 1, columns: [[Signed(128L)]], }],
          more: false,
        },
        { upper: 0L, lower: 0UL, },
      ),
    }),
  ) catch {
    e => Err(e)
  }
  assert_true(result is Err(Malformed(_)))
}

///|
test "unsigned and signed LEB128 bit patterns round-trip over 1024 generated values" {
  let mut bits = 0xe34a95ced1a03927UL
  for _ in 0..<1024 {
    bits = bits ^ (bits << 13)
    bits = bits ^ (bits >> 7)
    bits = bits ^ (bits << 17)
    let writer : Writer = { bytes: [], }
    writer.uleb(bits)
    writer.sleb(bits.reinterpret_as_int64())
    let reader : Reader = {
      bytes: Bytes::from_array(writer.bytes),
      position: 0,
    }
    assert_eq(reader.uleb(), bits)
    assert_eq(reader.sleb(), bits.reinterpret_as_int64())
    assert_eq(reader.position, reader.bytes.length())
  }
}
