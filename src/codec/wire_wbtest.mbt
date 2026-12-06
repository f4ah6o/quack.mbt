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

///|
test "Ack omits default zero QueryId and round-trips nonzero QueryId" {
  let zero_msg : Message = {
    connection: "c1",
    query: None,
    body: Ack({ upper: 0L, lower: 0UL, }),
  }
  let zero_bytes = encode(zero_msg)
  assert_eq(
    zero_bytes, b"\x01\x00\x0f\x02\x00\x02c1\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\xff\xff",
  )
  @debug.assert_eq(decode(zero_bytes), zero_msg)
  // An explicit zero field 1 from a peer decodes identically.
  let explicit_zero = b"\x01\x00\x0f\x02\x00\x02c1\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x00\x00\xff\xff"
  @debug.assert_eq(decode(explicit_zero), zero_msg)
  let ids : Array[QueryId] = [
    { upper: 0L, lower: 1UL, },
    { upper: 1L, lower: 0UL, },
    { upper: -9223372036854775808L, lower: 0xffffffffffffffffUL, },
  ]
  for id in ids {
    let msg : Message = { connection: "c1", query: None, body: Ack(id), }
    let bytes = encode(msg)
    assert_true(bytes.length() > zero_bytes.length())
    @debug.assert_eq(decode(bytes), msg)
    for end in 0..<bytes.length() {
      let result = Ok(decode(bytes[:end].to_owned())) catch { e => Err(e) }
      assert_true(result is Err(_))
    }
    let with_query : Message = {
      connection: "c1",
      query: Some(7UL),
      body: Ack(id),
    }
    @debug.assert_eq(decode(encode(with_query)), with_query)
  }
}

///|
test "Fetched batch and terminal payloads round-trip" {
  let batch_msg : Message = {
    connection: "c1",
    query: Some(2UL),
    body: Fetched({
      types: [Integer, Varchar],
      chunks: [
        { rows: 2, columns: [[Signed(1L), Null], [Text("a"), Text("b")]], },
      ],
      index: Some(2UL),
      total: None,
    }),
  }
  let batch_bytes = encode(batch_msg)
  @debug.assert_eq(decode(batch_bytes), batch_msg)
  for end in 0..<batch_bytes.length() {
    let result = Ok(decode(batch_bytes[:end].to_owned())) catch { e => Err(e) }
    assert_true(result is Err(_))
  }
  let terminal_msg : Message = {
    connection: "c1",
    query: None,
    body: Fetched({ types: [], chunks: [], index: None, total: Some(5UL), }),
  }
  let terminal_bytes = encode(terminal_msg)
  @debug.assert_eq(decode(terminal_bytes), terminal_msg)
}

///|
fn assert_prefix_truncations_fail(bytes : Bytes) -> Unit raise {
  for end in 0..<bytes.length() {
    let result = Ok(decode(bytes[:end].to_owned())) catch { e => Err(e) }
    assert_true(result is Err(_))
  }
}

///|
fn single_column_message(
  typ : Type,
  values : Array[Value],
  name~ : String = "c",
  id_lower~ : UInt64 = 1UL,
) -> Message {
  {
    connection: "",
    query: None,
    body: Prepared(
      {
        types: [typ],
        names: [name],
        chunks: [{ rows: values.length(), columns: [values], }],
        more: false,
      },
      { upper: 0L, lower: id_lower, },
    ),
  }
}

///|
fn round_trip_message(message : Message) -> Unit raise {
  let bytes = encode(message)
  @debug.assert_eq(decode(bytes), message)
  assert_prefix_truncations_fail(bytes)
}

///|
fn expect_decode_malformed(bytes : Bytes) -> Unit raise {
  let result = Ok(decode(bytes)) catch { e => Err(e) }
  assert_true(result is Err(Malformed(_)))
}

///|
fn expect_encode_malformed(message : Message) -> Unit raise {
  let result = Ok(encode(message)) catch { e => Err(e) }
  assert_true(result is Err(Malformed(_)))
}

///|
fn expect_logical_type_error(
  bytes : Bytes,
  expected_kind : String,
  fragment : String,
) -> Unit raise {
  let reader : Reader = { bytes, position: 0, }
  let result = Ok(reader.logical_type()) catch { e => Err(e) }
  match (expected_kind, result) {
    ("Unsupported", Err(Unsupported(msg))) =>
      assert_true(msg.contains(fragment))
    ("Malformed", Err(Malformed(msg))) => assert_true(msg.contains(fragment))
    _ => fail("unexpected result: \{@debug.to_string(result)}")
  }
}

///|
test "DECIMAL(4/9/18/38), INTERVAL, and SQLNULL round-trip with NULLs and 0-row chunks" {
  let cases : Array[(Type, Array[Value])] = [
    (
      Decimal(1, 0),
      [Decimal(0L, 9UL), Decimal(-1L, (-9L).reinterpret_as_uint64()), Null],
    ),
    (
      Decimal(4, 2),
      [
        Decimal(0L, 1234UL),
        Null,
        Decimal(-1L, (-9999L).reinterpret_as_uint64()),
        Decimal(0L, 0UL),
      ],
    ),
    (
      Decimal(9, 4),
      [
        Decimal(0L, 123456789UL),
        Null,
        Decimal(-1L, (-999999999L).reinterpret_as_uint64()),
      ],
    ),
    (
      Decimal(18, 6),
      [
        Decimal(0L, 123456789012345678UL),
        Null,
        Decimal(-1L, (-999999999999999999L).reinterpret_as_uint64()),
      ],
    ),
    (
      Decimal(38, 0),
      [
        Decimal(5421010862427522170L, 687399551400673279UL),
        Null,
        Decimal(-5421010862427522171L, 17759344522308878337UL),
        Decimal(0L, 0UL),
      ],
    ),
    (
      Decimal(38, 18),
      [
        Decimal(669260594276348691L, 14143994781733811022UL),
        Null,
        Decimal(-669260594276348692L, 4302749291975740594UL),
      ],
    ),
    (
      Interval,
      [
        Interval(0, 0, 0L),
        Interval(14, 3, 14706789012L),
        Interval(-12, -2, -500000L),
        Interval(2147483647, -2147483648, 9223372036854775807L),
        Interval(-2147483648, 2147483647, -9223372036854775808L),
        Null,
      ],
    ),
    (SqlNull, [Null]),
    (SqlNull, [Null, Null, Null]),
    (SqlNull, Array::make(65, Null)),
  ]
  for entry in cases {
    round_trip_message(single_column_message(entry.0, entry.1))
    round_trip_message(single_column_message(entry.0, []))
  }
}

///|
test "real DuckDB v2.0.1 wire bytes decode and match encoder layout" {
  let sqlnull_1 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x01\xff\xff\x02\x00\x01\x04\x4e\x55\x4c\x4c\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x01\xff\xff\x66\x00\x01\x64\x00\x01\x65\x00\x08\xfe\xff\xff\xff\xff\xff\xff\xff\x66\x00\x04\x00\x00\x00\x80\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let sqlnull_3 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x01\xff\xff\x02\x00\x01\x04\x4e\x55\x4c\x4c\x04\x00\x01\x01\x2c\x01\x64\x00\x03\x65\x00\x01\x64\x00\x01\xff\xff\x66\x00\x01\x64\x00\x01\x65\x00\x08\xf8\xff\xff\xff\xff\xff\xff\xff\x66\x00\x0c\x00\x00\x00\x80\x00\x00\x00\x80\x00\x00\x00\x80\xff\xff\xff\xff\xff\xff\x05\x00\x00\x02\xff\xff"
  let sqlnull_0 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x01\xff\xff\x02\x00\x01\x04\x4e\x55\x4c\x4c\x05\x00\x00\x04\xff\xff"
  @debug.assert_eq(
    decode(sqlnull_1),
    single_column_message(SqlNull, [Null], name="NULL", id_lower=1UL),
  )
  @debug.assert_eq(
    decode(sqlnull_3),
    single_column_message(
      SqlNull,
      [Null, Null, Null],
      name="NULL",
      id_lower=2UL,
    ),
  )
  @debug.assert_eq(decode(sqlnull_0), {
    connection: "",
    query: None,
    body: Prepared(
      { types: [SqlNull], names: ["NULL"], chunks: [], more: false, },
      { upper: 0L, lower: 4UL, },
    ),
  })
  let dec_4_2 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x15\x65\x00\x01\x64\x00\x02\xc8\x00\x04\xc9\x00\x02\xff\xff\xff\xff\x02\x00\x01\x1c\x43\x41\x53\x54\x28\x31\x32\x2e\x33\x34\x20\x41\x53\x20\x44\x45\x43\x49\x4d\x41\x4c\x28\x34\x2c\x20\x32\x29\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x15\x65\x00\x01\x64\x00\x02\xc8\x00\x04\xc9\x00\x02\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x66\x00\x02\xd2\x04\xff\xff\xff\xff\xff\xff\x05\x00\x00\x05\xff\xff"
  let dec_4_0 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x15\x65\x00\x01\x64\x00\x02\xc8\x00\x04\xff\xff\xff\xff\x02\x00\x01\x19\x43\x41\x53\x54\x28\x31\x32\x20\x41\x53\x20\x44\x45\x43\x49\x4d\x41\x4c\x28\x34\x2c\x20\x30\x29\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x15\x65\x00\x01\x64\x00\x02\xc8\x00\x04\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x66\x00\x02\x0c\x00\xff\xff\xff\xff\xff\xff\x05\x00\x00\x06\xff\xff"
  let dec_9_4 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x15\x65\x00\x01\x64\x00\x02\xc8\x00\x09\xc9\x00\x04\xff\xff\xff\xff\x02\x00\x01\x21\x43\x41\x53\x54\x28\x31\x32\x33\x34\x35\x2e\x36\x37\x38\x39\x20\x41\x53\x20\x44\x45\x43\x49\x4d\x41\x4c\x28\x39\x2c\x20\x34\x29\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x15\x65\x00\x01\x64\x00\x02\xc8\x00\x09\xc9\x00\x04\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x66\x00\x04\x15\xcd\x5b\x07\xff\xff\xff\xff\xff\xff\x05\x00\x00\x07\xff\xff"
  let dec_18_6 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x15\x65\x00\x01\x64\x00\x02\xc8\x00\x12\xc9\x00\x06\xff\xff\xff\xff\x02\x00\x01\x2b\x43\x41\x53\x54\x28\x31\x32\x33\x34\x35\x36\x37\x38\x39\x30\x31\x32\x2e\x33\x34\x35\x36\x37\x38\x20\x41\x53\x20\x44\x45\x43\x49\x4d\x41\x4c\x28\x31\x38\x2c\x20\x36\x29\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x15\x65\x00\x01\x64\x00\x02\xc8\x00\x12\xc9\x00\x06\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x66\x00\x08\x4e\xf3\x30\xa6\x4b\x9b\xb6\x01\xff\xff\xff\xff\xff\xff\x05\x00\x00\x08\xff\xff"
  let dec_38_0 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x15\x65\x00\x01\x64\x00\x02\xc8\x00\x26\xff\xff\xff\xff\x02\x00\x01\x3e\x43\x41\x53\x54\x28\x31\x32\x33\x34\x35\x36\x37\x38\x39\x30\x31\x32\x33\x34\x35\x36\x37\x38\x39\x30\x31\x32\x33\x34\x35\x36\x37\x38\x39\x30\x31\x32\x33\x34\x35\x36\x37\x38\x20\x41\x53\x20\x44\x45\x43\x49\x4d\x41\x4c\x28\x33\x38\x2c\x20\x30\x29\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x15\x65\x00\x01\x64\x00\x02\xc8\x00\x26\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x66\x00\x10\x4e\xf3\x38\xde\x50\x90\x49\xc4\x13\x33\x02\xf0\xf6\xb0\x49\x09\xff\xff\xff\xff\xff\xff\x05\x00\x00\x09\xff\xff"
  let dec_38_18_neg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x15\x65\x00\x01\x64\x00\x02\xc8\x00\x26\xc9\x00\x12\xff\xff\xff\xff\x02\x00\x01\x41\x43\x41\x53\x54\x28\x2d\x31\x32\x33\x34\x35\x36\x37\x38\x39\x30\x31\x32\x33\x34\x35\x36\x37\x38\x39\x30\x2e\x31\x32\x33\x34\x35\x36\x37\x38\x39\x30\x31\x32\x33\x34\x35\x36\x37\x38\x20\x41\x53\x20\x44\x45\x43\x49\x4d\x41\x4c\x28\x33\x38\x2c\x20\x31\x38\x29\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x15\x65\x00\x01\x64\x00\x02\xc8\x00\x26\xc9\x00\x12\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x66\x00\x10\xb2\x0c\xc7\x21\xaf\x6f\xb6\x3b\xec\xcc\xfd\x0f\x09\x4f\xb6\xf6\xff\xff\xff\xff\xff\xff\x05\x00\x00\x0a\xff\xff"
  let dec_null = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x15\x65\x00\x01\x64\x00\x02\xc8\x00\x04\xc9\x00\x02\xff\xff\xff\xff\x02\x00\x01\x18\x43\x41\x53\x54\x28\x78\x20\x41\x53\x20\x44\x45\x43\x49\x4d\x41\x4c\x28\x34\x2c\x20\x32\x29\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x03\x65\x00\x01\x64\x00\x15\x65\x00\x01\x64\x00\x02\xc8\x00\x04\xc9\x00\x02\xff\xff\xff\xff\x66\x00\x01\x64\x00\x01\x65\x00\x08\xfd\xff\xff\xff\xff\xff\xff\xff\x66\x00\x06\x7b\x00\x00\x80\x38\xfe\xff\xff\xff\xff\xff\xff\x05\x00\x00\x0b\xff\xff"
  let interval_1 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x1b\xff\xff\x02\x00\x01\x3a\x43\x41\x53\x54\x28\x27\x31\x20\x79\x65\x61\x72\x20\x32\x20\x6d\x6f\x6e\x74\x68\x73\x20\x33\x20\x64\x61\x79\x73\x20\x30\x34\x3a\x30\x35\x3a\x30\x36\x2e\x37\x38\x39\x30\x31\x32\x27\x20\x41\x53\x20\x49\x4e\x54\x45\x52\x56\x41\x4c\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x1b\xff\xff\x66\x00\x01\x64\x00\x00\x66\x00\x10\x0e\x00\x00\x00\x03\x00\x00\x00\x94\xca\x97\x6c\x03\x00\x00\x00\xff\xff\xff\xff\xff\xff\x05\x00\x00\x0d\xff\xff"
  let interval_neg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x1b\xff\xff\x02\x00\x01\x2f\x43\x41\x53\x54\x28\x27\x2d\x31\x20\x79\x65\x61\x72\x20\x2d\x32\x20\x64\x61\x79\x73\x20\x2d\x30\x30\x3a\x30\x30\x3a\x30\x30\x2e\x35\x27\x20\x41\x53\x20\x49\x4e\x54\x45\x52\x56\x41\x4c\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x1b\xff\xff\x66\x00\x01\x64\x00\x00\x66\x00\x10\xf4\xff\xff\xff\xfe\xff\xff\xff\xe0\x5e\xf8\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x0e\xff\xff"
  let interval_null = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x1b\xff\xff\x02\x00\x01\x01\x78\x04\x00\x01\x01\x2c\x01\x64\x00\x02\x65\x00\x01\x64\x00\x1b\xff\xff\x66\x00\x01\x64\x00\x01\x65\x00\x08\xfd\xff\xff\xff\xff\xff\xff\xff\x66\x00\x20\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x80\x00\x00\x00\x80\x00\x00\x00\x00\x00\x00\x00\x80\xff\xff\xff\xff\xff\xff\x05\x00\x00\x0f\xff\xff"
  let exact_matches : Array[(Bytes, Message)] = [
    (
      dec_4_2,
      single_column_message(
        Decimal(4, 2),
        [Decimal(0L, 1234UL)],
        name="CAST(12.34 AS DECIMAL(4, 2))",
        id_lower=5UL,
      ),
    ),
    (
      dec_4_0,
      single_column_message(
        Decimal(4, 0),
        [Decimal(0L, 12UL)],
        name="CAST(12 AS DECIMAL(4, 0))",
        id_lower=6UL,
      ),
    ),
    (
      dec_9_4,
      single_column_message(
        Decimal(9, 4),
        [Decimal(0L, 123456789UL)],
        name="CAST(12345.6789 AS DECIMAL(9, 4))",
        id_lower=7UL,
      ),
    ),
    (
      dec_18_6,
      single_column_message(
        Decimal(18, 6),
        [Decimal(0L, 123456789012345678UL)],
        name="CAST(123456789012.345678 AS DECIMAL(18, 6))",
        id_lower=8UL,
      ),
    ),
    (
      dec_38_0,
      single_column_message(
        Decimal(38, 0),
        [Decimal(669260594276348691L, 14143994781733811022UL)],
        name="CAST(12345678901234567890123456789012345678 AS DECIMAL(38, 0))",
        id_lower=9UL,
      ),
    ),
    (
      dec_38_18_neg,
      single_column_message(
        Decimal(38, 18),
        [Decimal(-669260594276348692L, 4302749291975740594UL)],
        name="CAST(-12345678901234567890.123456789012345678 AS DECIMAL(38, 18))",
        id_lower=10UL,
      ),
    ),
    (
      interval_1,
      single_column_message(
        Interval,
        [Interval(14, 3, 14706789012L)],
        name="CAST('1 year 2 months 3 days 04:05:06.789012' AS INTERVAL)",
        id_lower=13UL,
      ),
    ),
    (
      interval_neg,
      single_column_message(
        Interval,
        [Interval(-12, -2, -500000L)],
        name="CAST('-1 year -2 days -00:00:00.5' AS INTERVAL)",
        id_lower=14UL,
      ),
    ),
  ]
  for item in exact_matches {
    @debug.assert_eq(decode(item.0), item.1)
    assert_eq(encode(item.1), item.0)
  }
  @debug.assert_eq(
    decode(dec_null),
    single_column_message(
      Decimal(4, 2),
      [Decimal(0L, 123UL), Null, Decimal(-1L, (-456L).reinterpret_as_uint64())],
      name="CAST(x AS DECIMAL(4, 2))",
      id_lower=11UL,
    ),
  )
  @debug.assert_eq(
    decode(interval_null),
    single_column_message(
      Interval,
      [Interval(0, 1, 0L), Null],
      name="x",
      id_lower=15UL,
    ),
  )
}

///|
test "constant SQLNULL vector decodes to N Null values and rejects valid bits" {
  // encoding=2 (CONSTANT_VECTOR), rows=3, has_validity_mask=1, mask=0xfe.., data=4 zero bytes
  let writer : Writer = { bytes: [], }
  writer.index_field(90, 2UL)
  writer.field(100)
  writer.fixed(1UL, 1)
  writer.index_field(101, 8UL)
  writer.fixed(0xfeUL, 1)
  for _ in 1..<8 {
    writer.fixed(0xffUL, 1)
  }
  writer.index_field(102, 4UL)
  writer.fixed(0UL, 4)
  writer.field(end_object)
  let reader : Reader = { bytes: Bytes::from_array(writer.bytes), position: 0, }
  @debug.assert_eq(reader.vector(SqlNull, 3), [Null, Null, Null])
  // SQLNULL with has_validity_mask=0 on non-empty vector is Malformed.
  let no_mask : Writer = { bytes: [], }
  no_mask.field(100)
  no_mask.fixed(0UL, 1)
  no_mask.index_field(102, 4UL)
  no_mask.fixed(0UL, 4)
  no_mask.field(end_object)
  let r_no_mask : Reader = {
    bytes: Bytes::from_array(no_mask.bytes),
    position: 0,
  }
  let res1 = Ok(r_no_mask.vector(SqlNull, 1)) catch { e => Err(e) }
  assert_true(res1 is Err(Malformed(_)))
  // SQLNULL with a valid bit set (bit 1 = 1) on 2 rows is Malformed.
  let bad_mask : Writer = { bytes: [], }
  bad_mask.field(100)
  bad_mask.fixed(1UL, 1)
  bad_mask.index_field(101, 8UL)
  bad_mask.fixed(0xfeUL, 1)
  for _ in 1..<8 {
    bad_mask.fixed(0xffUL, 1)
  }
  bad_mask.index_field(102, 8UL)
  bad_mask.fixed(0UL, 8)
  bad_mask.field(end_object)
  let r_bad_mask : Reader = {
    bytes: Bytes::from_array(bad_mask.bytes),
    position: 0,
  }
  let res2 = Ok(r_bad_mask.vector(SqlNull, 2)) catch { e => Err(e) }
  assert_true(res2 is Err(Malformed(_)))
}

///|
test "reject invalid DECIMAL precision/scale, wrong widths, and out-of-range magnitudes" {
  let bad_types : Array[Type] = [
    Decimal(0, 0),
    Decimal(39, 0),
    Decimal(5, 6),
    Decimal(4, -1),
  ]
  for typ in bad_types {
    expect_encode_malformed(single_column_message(typ, [Null]))
  }
  let bad_values : Array[(Type, Value)] = [
    (Decimal(4, 2), Decimal(0L, 10000UL)),
    (Decimal(4, 2), Decimal(-1L, (-10000L).reinterpret_as_uint64())),
    (Decimal(4, 2), Decimal(1L, 0UL)),
    (Decimal(38, 0), Decimal(5421010862427522170L, 687399551400673280UL)),
    (Decimal(38, 0), Decimal(-5421010862427522171L, 17759344522308878336UL)),
    (Decimal(38, 0), Decimal(-9223372036854775808L, 0UL)),
    (SqlNull, Signed(0L)),
    (Decimal(4, 2), Signed(1L)),
    (Integer, Decimal(0L, 1UL)),
    (Interval, Signed(0L)),
    (BigInt, Interval(0, 0, 0L)),
  ]
  for pair in bad_values {
    expect_encode_malformed(single_column_message(pair.0, [pair.1]))
  }
  // Decode out-of-range DECIMAL(4,2) = 10000 (0x2710).
  let valid_dec4 = encode(
    single_column_message(Decimal(4, 2), [Decimal(0L, 9999UL)]),
  )
  let bad_dec4 = valid_dec4.to_array()
  bad_dec4[bad_dec4.length() - 14] = b'\x10'
  bad_dec4[bad_dec4.length() - 13] = b'\x27'
  expect_decode_malformed(Bytes::from_array(bad_dec4))
  // Decode out-of-range DECIMAL(38,0) = 10^38 (bump lowest byte 0xff -> 0x00 and byte+1 -> 0x40? easier: add 1 to max).
  let max38 = encode(
    single_column_message(Decimal(38, 0), [
      Decimal(5421010862427522170L, 687399551400673279UL),
    ]),
  )
  // 0x098a223fffffffff + 1 = 0x098a224000000000 (first 8 bytes LE: 00 00 00 00 40 22 8a 09).
  let over38 = max38.to_array()
  let payload_start = over38.length() - 28
  for i in 0..<4 {
    over38[payload_start + i] = b'\x00'
  }
  over38[payload_start + 4] = b'\x40'
  expect_decode_malformed(Bytes::from_array(over38))
  // Wrong field 102 byte lengths on decode.
  let wrong_len_cases : Array[(Type, Int32)] = [
    (Decimal(4, 2), 4),
    (Decimal(38, 0), 8),
    (Interval, 8),
    (SqlNull, 0),
  ]
  for item in wrong_len_cases {
    let w : Writer = { bytes: [], }
    w.field(100)
    w.fixed(if item.0 is SqlNull { 1UL } else { 0UL }, 1)
    if item.0 is SqlNull {
      w.index_field(101, 8UL)
      w.fixed(0xfeUL, 1)
      for _ in 1..<8 {
        w.fixed(0xffUL, 1)
      }
    }
    w.index_field(102, item.1.to_uint64())
    for _ in 0..<item.1 {
      w.fixed(0UL, 1)
    }
    w.field(end_object)
    let r : Reader = { bytes: Bytes::from_array(w.bytes), position: 0, }
    let res = Ok(r.vector(item.0, 1)) catch { e => Err(e) }
    assert_true(res is Err(Malformed(_)))
  }
}

///|
test "named refusal of unsupported LogicalTypeInfoType and mismatched type info" {
  // Real DuckDB v2.0.1 wire bytes for ENUM, UNION, ARRAY, VARIANT, TUPLE, and VARCHAR COLLATE NOCASE.
  let enum_msg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x68\x65\x00\x01\x64\x00\x06\xc8\x00\x02\xc9\x00\x02\x03\x73\x61\x64\x05\x68\x61\x70\x70\x79\xff\xff\xff\xff\x02\x00\x01\x13\x43\x41\x53\x54\x28\x27\x73\x61\x64\x27\x20\x41\x53\x20\x6d\x6f\x6f\x64\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x68\x65\x00\x01\x64\x00\x06\xc8\x00\x02\xc9\x00\x02\x03\x73\x61\x64\x05\x68\x61\x70\x70\x79\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x66\x00\x01\x00\xff\xff\xff\xff\xff\xff\x05\x00\x00\x13\xff\xff"
  let tuple_msg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x6e\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x00\x01\x00\x64\x00\x0d\xff\xff\xff\xff\x00\x00\x00\x01\x00\x64\x00\x19\xff\xff\xff\xff\xff\xff\xff\xff\x02\x00\x01\x03\x74\x75\x70\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x6e\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x00\x01\x00\x64\x00\x0d\xff\xff\xff\xff\x00\x00\x00\x01\x00\x64\x00\x19\xff\xff\xff\xff\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x67\x00\x02\x64\x00\x00\x66\x00\x04\x01\x00\x00\x00\xff\xff\x64\x00\x00\x6b\x00\x01\x6c\x00\x04\x01\x00\x00\x00\x6d\x00\x01\x61\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let array_msg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x6c\x65\x00\x01\x64\x00\x09\xc8\x00\x64\x00\x0d\xff\xff\xc9\x00\x02\xff\xff\xff\xff\x02\x00\x01\x03\x61\x72\x72\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x6c\x65\x00\x01\x64\x00\x09\xc8\x00\x64\x00\x0d\xff\xff\xc9\x00\x02\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x67\x00\x02\x68\x00\x64\x00\x00\x66\x00\x08\x01\x00\x00\x00\x02\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let union_msg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x6b\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x00\x01\x00\x64\x00\x1c\xff\xff\xff\xff\x00\x00\x03\x6e\x75\x6d\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\x02\x00\x01\x01\x75\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x6b\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x00\x01\x00\x64\x00\x1c\xff\xff\xff\xff\x00\x00\x03\x6e\x75\x6d\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x67\x00\x02\x64\x00\x00\x66\x00\x01\x00\xff\xff\x64\x00\x00\x66\x00\x04\x01\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let variant_msg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x6d\x65\x00\x01\x64\x00\x05\xc8\x00\x04\x00\x00\x04\x6b\x65\x79\x73\x01\x00\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x19\xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\x08\x63\x68\x69\x6c\x64\x72\x65\x6e\x01\x00\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x0a\x6b\x65\x79\x73\x5f\x69\x6e\x64\x65\x78\x01\x00\x64\x00\x1e\xff\xff\xff\xff\x00\x00\x0c\x76\x61\x6c\x75\x65\x73\x5f\x69\x6e\x64\x65\x78\x01\x00\x64\x00\x1e\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\x06\x76\x61\x6c\x75\x65\x73\x01\x00\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x07\x74\x79\x70\x65\x5f\x69\x64\x01\x00\x64\x00\x1c\xff\xff\xff\xff\x00\x00\x0b\x62\x79\x74\x65\x5f\x6f\x66\x66\x73\x65\x74\x01\x00\x64\x00\x1e\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\x04\x64\x61\x74\x61\x01\x00\x64\x00\x1a\xff\xff\xff\xff\xff\xff\xff\xff\x02\x00\x01\x01\x76\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x6d\x65\x00\x01\x64\x00\x05\xc8\x00\x04\x00\x00\x04\x6b\x65\x79\x73\x01\x00\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x19\xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\x08\x63\x68\x69\x6c\x64\x72\x65\x6e\x01\x00\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x0a\x6b\x65\x79\x73\x5f\x69\x6e\x64\x65\x78\x01\x00\x64\x00\x1e\xff\xff\xff\xff\x00\x00\x0c\x76\x61\x6c\x75\x65\x73\x5f\x69\x6e\x64\x65\x78\x01\x00\x64\x00\x1e\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\x06\x76\x61\x6c\x75\x65\x73\x01\x00\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x07\x74\x79\x70\x65\x5f\x69\x64\x01\x00\x64\x00\x1c\xff\xff\xff\xff\x00\x00\x0b\x62\x79\x74\x65\x5f\x6f\x66\x66\x73\x65\x74\x01\x00\x64\x00\x1e\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\x04\x64\x61\x74\x61\x01\x00\x64\x00\x1a\xff\xff\xff\xff\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x67\x00\x04\x64\x00\x00\x68\x00\x00\x69\x00\x01\x64\x00\x00\x65\x00\x00\xff\xff\x6a\x00\x64\x00\x00\x6b\x00\x00\x6c\x00\x00\x6d\x00\x00\xff\xff\xff\xff\x64\x00\x00\x68\x00\x00\x69\x00\x01\x64\x00\x00\x65\x00\x00\xff\xff\x6a\x00\x64\x00\x00\x67\x00\x02\x64\x00\x00\x66\x00\x00\xff\xff\x64\x00\x00\x66\x00\x00\xff\xff\xff\xff\xff\xff\x64\x00\x00\x68\x00\x01\x69\x00\x01\x64\x00\x00\x65\x00\x01\xff\xff\x6a\x00\x64\x00\x00\x67\x00\x02\x64\x00\x00\x66\x00\x01\x05\xff\xff\x64\x00\x00\x66\x00\x04\x00\x00\x00\x00\xff\xff\xff\xff\xff\xff\x64\x00\x00\x6b\x00\x04\x6c\x00\x04\x04\x00\x00\x00\x6d\x00\x04\x01\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let collate_msg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x19\x65\x00\x01\x64\x00\x03\xc8\x00\x06\x4e\x4f\x43\x41\x53\x45\xff\xff\xff\xff\x02\x00\x01\x23\x43\x41\x53\x54\x28\x27\x61\x27\x20\x41\x53\x20\x56\x41\x52\x43\x48\x41\x52\x29\x20\x43\x4f\x4c\x4c\x41\x54\x45\x20\x4e\x4f\x43\x41\x53\x45\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x19\x65\x00\x01\x64\x00\x03\xc8\x00\x06\x4e\x4f\x43\x41\x53\x45\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x6b\x00\x01\x6c\x00\x04\x01\x00\x00\x00\x6d\x00\x01\x61\xff\xff\xff\xff\xff\xff\x05\x00\x00\x16\xff\xff"
  let duckdb_unsupported : Array[(Bytes, String)] = [
    (enum_msg, "ENUM_TYPE_INFO"),
    (tuple_msg, "TUPLE"),
    (array_msg, "ARRAY"),
    (union_msg, "UNION"),
    (variant_msg, "VARIANT"),
    (collate_msg, "STRING_TYPE_INFO"),
  ]
  for pair in duckdb_unsupported {
    let res = Ok(decode(pair.0)) catch { e => Err(e) }
    guard res is Err(Unsupported(msg)) else {
      fail("expected Unsupported for \{pair.1}")
    }
    assert_true(msg.contains(pair.1))
  }
  // Every unsupported LogicalTypeInfoType ID is refused by name.
  let info_names : Array[(UInt64, String)] = [
    (1UL, "GENERIC_TYPE_INFO"),
    (3UL, "STRING_TYPE_INFO"),
    (6UL, "ENUM_TYPE_INFO"),
    (7UL, "UNBOUND_TYPE_INFO"),
    (8UL, "LEGACY_AGGREGATE_STATE_TYPE_INFO"),
    (9UL, "ARRAY_TYPE_INFO"),
    (10UL, "ANY_TYPE_INFO"),
    (11UL, "INTEGER_LITERAL_TYPE_INFO"),
    (12UL, "TEMPLATE_TYPE_INFO"),
    (13UL, "GEO_TYPE_INFO"),
    (99UL, "unknown LogicalTypeInfoType 99"),
  ]
  for item in info_names {
    let w : Writer = { bytes: [], }
    w.index_field(100, 13UL)
    w.field(101)
    w.fixed(1UL, 1)
    w.index_field(100, item.0)
    w.field(end_object)
    w.field(end_object)
    expect_logical_type_error(Bytes::from_array(w.bytes), "Unsupported", item.1)
  }
  // Mismatched LIST_TYPE_INFO / STRUCT_TYPE_INFO and missing TypeInfo are Malformed.
  let mismatched_infos : Array[(UInt64, UInt64, String)] = [
    (13UL, 4UL, "LIST_TYPE_INFO"),
    (13UL, 5UL, "STRUCT_TYPE_INFO"),
    (100UL, 4UL, "STRUCT_TYPE_INFO"),
    (101UL, 5UL, "LIST_TYPE_INFO"),
    (102UL, 5UL, "LIST_TYPE_INFO"),
  ]
  for item in mismatched_infos {
    let w : Writer = { bytes: [], }
    w.index_field(100, item.0)
    w.field(101)
    w.fixed(1UL, 1)
    w.index_field(100, item.1)
    w.field(end_object)
    w.field(end_object)
    expect_logical_type_error(Bytes::from_array(w.bytes), "Malformed", item.2)
  }
  for
    pair in [
      (100UL, "StructTypeInfo"),
      (101UL, "ListTypeInfo"),
      (102UL, "ListTypeInfo"),
    ] {
    let w : Writer = { bytes: [], }
    w.index_field(100, pair.0)
    w.field(end_object)
    expect_logical_type_error(Bytes::from_array(w.bytes), "Malformed", pair.1)
  }
  // DECIMAL without DecimalTypeInfo, non-DECIMAL with DecimalTypeInfo, invalid width/scale.
  let dec_no_info : Writer = { bytes: [], }
  dec_no_info.index_field(100, 21UL)
  dec_no_info.field(end_object)
  expect_logical_type_error(
    Bytes::from_array(dec_no_info.bytes),
    "Malformed",
    "DecimalTypeInfo",
  )
  let dec_wrong_info : Writer = { bytes: [], }
  dec_wrong_info.index_field(100, 21UL)
  dec_wrong_info.field(101)
  dec_wrong_info.fixed(1UL, 1)
  dec_wrong_info.index_field(100, 1UL)
  dec_wrong_info.field(end_object)
  dec_wrong_info.field(end_object)
  expect_logical_type_error(
    Bytes::from_array(dec_wrong_info.bytes),
    "Malformed",
    "DECIMAL_TYPE_INFO",
  )
  let int_with_dec_info : Writer = { bytes: [], }
  int_with_dec_info.index_field(100, 13UL)
  int_with_dec_info.field(101)
  int_with_dec_info.fixed(1UL, 1)
  int_with_dec_info.index_field(100, 2UL)
  int_with_dec_info.index_field(200, 4UL)
  int_with_dec_info.index_field(201, 2UL)
  int_with_dec_info.field(end_object)
  int_with_dec_info.field(end_object)
  expect_logical_type_error(
    Bytes::from_array(int_with_dec_info.bytes),
    "Malformed",
    "DECIMAL_TYPE_INFO",
  )
  for bad in [(0UL, 0UL), (39UL, 0UL), (5UL, 6UL)] {
    let w : Writer = { bytes: [], }
    w.index_field(100, 21UL)
    w.field(101)
    w.fixed(1UL, 1)
    w.index_field(100, 2UL)
    w.index_field(200, bad.0)
    if bad.1 > 0UL {
      w.index_field(201, bad.1)
    }
    w.field(end_object)
    w.field(end_object)
    expect_logical_type_error(
      Bytes::from_array(w.bytes),
      "Malformed",
      "DECIMAL",
    )
  }
  // Non-empty alias or extension_info on DecimalTypeInfo are explicitly Unsupported.
  let dec_alias : Writer = { bytes: [], }
  dec_alias.index_field(100, 21UL)
  dec_alias.field(101)
  dec_alias.fixed(1UL, 1)
  dec_alias.index_field(100, 2UL)
  dec_alias.text_field(101, "money")
  dec_alias.index_field(200, 4UL)
  dec_alias.index_field(201, 2UL)
  dec_alias.field(end_object)
  dec_alias.field(end_object)
  expect_logical_type_error(
    Bytes::from_array(dec_alias.bytes),
    "Unsupported",
    "alias",
  )
  let dec_ext : Writer = { bytes: [], }
  dec_ext.index_field(100, 21UL)
  dec_ext.field(101)
  dec_ext.fixed(1UL, 1)
  dec_ext.index_field(100, 2UL)
  dec_ext.field(103)
  dec_ext.fixed(1UL, 1)
  dec_ext.index_field(200, 4UL)
  dec_ext.field(end_object)
  dec_ext.field(end_object)
  expect_logical_type_error(
    Bytes::from_array(dec_ext.bytes),
    "Unsupported",
    "extension_info",
  )
}

///|
fn write_validity(w : Writer, valid : Array[Bool]) -> Unit {
  let all_valid = valid.all(x => x)
  w.field(100)
  w.fixed(if all_valid { 0UL } else { 1UL }, 1)
  if !all_valid {
    let size = (valid.length() + 63) / 64 * 8
    w.index_field(101, size.to_uint64())
    for i in 0..<size {
      let mut byte = 255
      for bit in 0..<8 {
        let row = i * 8 + bit
        if row < valid.length() && !valid[row] {
          byte = byte ^ (1 << bit)
        }
      }
      w.fixed(byte.to_uint64(), 1)
    }
  }
}

///|
fn write_list_header(
  w : Writer,
  valid : Array[Bool],
  list_size : UInt64,
  entries : Array[(UInt64, UInt64)],
  encoding~ : UInt64 = 0UL,
) -> Unit {
  if encoding != 0UL {
    w.index_field(90, encoding)
  }
  write_validity(w, valid)
  w.index_field(104, list_size)
  w.index_field(105, entries.length().to_uint64())
  for entry in entries {
    w.index_field(100, entry.0)
    w.index_field(101, entry.1)
    w.field(end_object)
  }
  w.field(106)
}

///|
fn expect_chunk_limit(bytes : Bytes, budget : Int32) -> Unit raise {
  let reader : Reader = { bytes, position: 0, }
  let res = Ok(reader.chunk(None, budget)) catch { e => Err(e) }
  assert_true(res is Err(Limit(_)))
}

///|
test "LIST, STRUCT, and MAP round-trip with NULLs, empty containers, nested scalars, and 0-row chunks" {
  let dec4 = Type::Decimal(4, 2)
  let dec38 = Type::Decimal(38, 18)
  let dec_pos = Value::Decimal(0L, 1234UL)
  let dec_neg = Value::Decimal(-1L, (-456L).reinterpret_as_uint64())
  let dec38_val = Value::Decimal(669260594276348691L, 14143994781733811022UL)
  let iv1 = Value::Interval(14, 3, 14706789012L)
  let iv2 = Value::Interval(-12, -2, -500000L)
  let cases : Array[(Type, Array[Value])] = [
    (
      List(Integer),
      [
        List([Signed(1L), Null, Signed(2L)]),
        Null,
        List([]),
        List([Signed(-100L)]),
      ],
    ),
    (List(SqlNull), [List([Null, Null]), Null, List([])]),
    (List(dec4), [List([dec_pos, Null, dec_neg]), Null, List([])]),
    (List(Interval), [List([iv1, Null, iv2]), Null]),
    (
      Struct([
        ("i", Integer),
        ("s", Varchar),
        ("d", dec38),
        ("iv", Interval),
        ("n", SqlNull),
      ]),
      [
        Struct([Signed(7L), Text("duck"), dec38_val, iv1, Null]),
        Null,
        Struct([Null, Null, Null, Null, Null]),
      ],
    ),
    (
      Map(Varchar, Integer),
      [
        Map([(Text("a"), Signed(1L)), (Text("b"), Null)]),
        Null,
        Map([]),
        Map([(Text("c"), Signed(-5L))]),
      ],
    ),
    (Map(SqlNull, SqlNull), [Map([]), Null]),
    (
      Map(dec4, Interval),
      [Map([(dec_pos, iv1), (dec_neg, Null)]), Null, Map([])],
    ),
    (
      Map(Struct([("id", Integer)]), List(Interval)),
      [
        Map([
          (Struct([Signed(1L)]), List([iv1, Null])),
          (Struct([Null]), List([])),
        ]),
        Null,
      ],
    ),
    (
      List(Struct([("m", Map(Varchar, List(Decimal(9, 2))))])),
      [
        List([
          Struct([
            Map([
              (Text("k"), List([Decimal(0L, 12345UL), Null])),
              (Text("empty"), List([])),
            ]),
          ]),
          Null,
          Struct([Null]),
        ]),
        Null,
        List([]),
      ],
    ),
  ]
  for entry in cases {
    round_trip_message(single_column_message(entry.0, entry.1))
    round_trip_message(single_column_message(entry.0, []))
    round_trip_message({
      connection: "c1",
      query: None,
      body: Prepared(
        { types: [entry.0], names: ["c"], chunks: [], more: false, },
        { upper: 0L, lower: 99UL, },
      ),
    })
  }
  // Multi-word validity bitmaps (> 64 rows) for nested types and Fetched batch round-trip.
  let long_lists = Array::makei(67, i => {
    if i % 3 == 0 {
      Value::Null
    } else {
      List([Signed(i.to_int64()), Null])
    }
  })
  let long_structs = Array::makei(67, i => {
    if i % 4 == 0 {
      Value::Null
    } else {
      Struct([Signed(i.to_int64()), if i % 2 == 0 { Null } else { Text("ok") }])
    }
  })
  let long_maps = Array::makei(67, i => {
    if i % 5 == 0 {
      Value::Null
    } else {
      Map([(Text("k"), Signed(i.to_int64()))])
    }
  })
  let batch_types : Array[Type] = [
    List(Integer),
    Struct([("id", Integer), ("tag", Varchar)]),
    Map(Varchar, Integer),
  ]
  round_trip_message({
    connection: "c1",
    query: Some(1UL),
    body: Fetched({
      types: batch_types,
      chunks: [{ rows: 67, columns: [long_lists, long_structs, long_maps], }],
      index: Some(1UL),
      total: None,
    }),
  })
}

///|
test "real DuckDB v2.0.1 LIST, STRUCT, MAP, and CONSTANT_VECTOR wire bytes match encoder" {
  let list_msg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\x02\x00\x01\x10\x6c\x69\x73\x74\x5f\x76\x61\x6c\x75\x65\x28\x31\x2c\x20\x32\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x68\x00\x02\x69\x00\x01\x64\x00\x00\x65\x00\x02\xff\xff\x6a\x00\x64\x00\x00\x66\x00\x08\x01\x00\x00\x00\x02\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x14\xff\xff"
  let struct_msg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x01\x00\x00\x01\x61\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\x02\x00\x01\x13\x73\x74\x72\x75\x63\x74\x5f\x70\x61\x63\x6b\x28\x61\x20\x3a\x3d\x20\x31\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x01\x00\x00\x01\x61\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x67\x00\x01\x64\x00\x00\x66\x00\x04\x01\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x15\xff\xff"
  let list_empty = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x01\xff\xff\xff\xff\xff\xff\x02\x00\x01\x09\x65\x6d\x70\x74\x79\x5f\x6c\x73\x74\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x01\xff\xff\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x68\x00\x00\x69\x00\x01\x64\x00\x00\x65\x00\x00\xff\xff\x6a\x00\x64\x00\x00\x66\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let list_null = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\x02\x00\x01\x08\x6e\x75\x6c\x6c\x5f\x6c\x73\x74\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\x66\x00\x01\x64\x00\x01\x65\x00\x08\xfe\xff\xff\xff\xff\xff\xff\xff\x68\x00\x00\x69\x00\x01\x64\x00\x00\x65\x00\x00\xff\xff\x6a\x00\x64\x00\x00\x66\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let struct_outer_null = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x01\x61\x01\x00\x64\x00\x0d\xff\xff\xff\xff\x00\x00\x01\x62\x01\x00\x64\x00\x19\xff\xff\xff\xff\xff\xff\xff\xff\x02\x00\x01\x06\x73\x74\x5f\x6f\x75\x74\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x01\x61\x01\x00\x64\x00\x0d\xff\xff\xff\xff\x00\x00\x01\x62\x01\x00\x64\x00\x19\xff\xff\xff\xff\xff\xff\xff\xff\x66\x00\x01\x64\x00\x01\x65\x00\x08\xfe\xff\xff\xff\xff\xff\xff\xff\x67\x00\x02\x64\x00\x01\x65\x00\x08\xfe\xff\xff\xff\xff\xff\xff\xff\x66\x00\x04\x00\x00\x00\x80\xff\xff\x64\x00\x01\x65\x00\x08\xfe\xff\xff\xff\xff\xff\xff\xff\x6b\x00\x00\x6c\x00\x04\x00\x00\x00\x00\x6d\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let map_basic = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x66\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x03\x6b\x65\x79\x01\x00\x64\x00\x19\xff\xff\xff\xff\x00\x00\x05\x76\x61\x6c\x75\x65\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x02\x00\x01\x02\x6d\x70\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x66\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x03\x6b\x65\x79\x01\x00\x64\x00\x19\xff\xff\xff\xff\x00\x00\x05\x76\x61\x6c\x75\x65\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x68\x00\x02\x69\x00\x01\x64\x00\x00\x65\x00\x02\xff\xff\x6a\x00\x64\x00\x00\x67\x00\x02\x64\x00\x00\x6b\x00\x02\x6c\x00\x08\x01\x00\x00\x00\x01\x00\x00\x00\x6d\x00\x02\x61\x62\xff\xff\x64\x00\x01\x65\x00\x08\xfd\xff\xff\xff\xff\xff\xff\xff\x66\x00\x08\x01\x00\x00\x00\x00\x00\x00\x80\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let map_empty = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x66\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x03\x6b\x65\x79\x01\x00\x64\x00\x01\xff\xff\xff\xff\x00\x00\x05\x76\x61\x6c\x75\x65\x01\x00\x64\x00\x01\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x02\x00\x01\x08\x65\x6d\x70\x74\x79\x5f\x6d\x70\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x66\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x03\x6b\x65\x79\x01\x00\x64\x00\x01\xff\xff\xff\xff\x00\x00\x05\x76\x61\x6c\x75\x65\x01\x00\x64\x00\x01\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x68\x00\x00\x69\x00\x01\x64\x00\x00\x65\x00\x00\xff\xff\x6a\x00\x64\x00\x00\x67\x00\x02\x64\x00\x00\x66\x00\x00\xff\xff\x64\x00\x00\x66\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let nested = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x01\x00\x00\x01\x61\x01\x00\x64\x00\x66\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x03\x6b\x65\x79\x01\x00\x64\x00\x19\xff\xff\xff\xff\x00\x00\x05\x76\x61\x6c\x75\x65\x01\x00\x64\x00\x1b\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x02\x00\x01\x01\x6e\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x01\x00\x00\x01\x61\x01\x00\x64\x00\x66\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x03\x6b\x65\x79\x01\x00\x64\x00\x19\xff\xff\xff\xff\x00\x00\x05\x76\x61\x6c\x75\x65\x01\x00\x64\x00\x1b\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x68\x00\x01\x69\x00\x01\x64\x00\x00\x65\x00\x01\xff\xff\x6a\x00\x64\x00\x00\x67\x00\x01\x64\x00\x00\x68\x00\x01\x69\x00\x01\x64\x00\x00\x65\x00\x01\xff\xff\x6a\x00\x64\x00\x00\x67\x00\x02\x64\x00\x00\x6b\x00\x01\x6c\x00\x04\x01\x00\x00\x00\x6d\x00\x01\x6b\xff\xff\x64\x00\x00\x66\x00\x10\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let exact : Array[(Bytes, Message)] = [
    (
      list_msg,
      single_column_message(
        List(Integer),
        [List([Signed(1L), Signed(2L)])],
        name="list_value(1, 2)",
        id_lower=20UL,
      ),
    ),
    (
      struct_msg,
      single_column_message(
        Struct([("a", Integer)]),
        [Struct([Signed(1L)])],
        name="struct_pack(a := 1)",
        id_lower=21UL,
      ),
    ),
    (
      list_empty,
      single_column_message(List(SqlNull), [List([])], name="empty_lst"),
    ),
    (list_null, single_column_message(List(Integer), [Null], name="null_lst")),
    (
      map_empty,
      single_column_message(Map(SqlNull, SqlNull), [Map([])], name="empty_mp"),
    ),
    (
      nested,
      single_column_message(
        List(Struct([("a", Map(Varchar, Interval))])),
        [List([Struct([Map([(Text("k"), Interval(0, 1, 0L))])])])],
        name="n",
      ),
    ),
  ]
  for item in exact {
    @debug.assert_eq(decode(item.0), item.1)
    assert_eq(encode(item.1), item.0)
  }
  let decode_only : Array[(Bytes, Message)] = [
    (
      struct_outer_null,
      single_column_message(
        Struct([("a", Integer), ("b", Varchar)]),
        [Null],
        name="st_out",
      ),
    ),
    (
      map_basic,
      single_column_message(
        Map(Varchar, Integer),
        [Map([(Text("a"), Signed(1L)), (Text("b"), Null)])],
        name="mp",
      ),
    ),
  ]
  for item in decode_only {
    @debug.assert_eq(decode(item.0), item.1)
    @debug.assert_eq(decode(encode(item.1)), item.1)
  }
  // Real DuckDB v2.0.1 CONSTANT_VECTOR (encoding = 2) for 2048 rows of LIST/STRUCT/MAP (valid and NULL).
  let const_list_2048 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\x02\x00\x01\x10\x6c\x69\x73\x74\x5f\x76\x61\x6c\x75\x65\x28\x31\x2c\x20\x32\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x80\x10\x65\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\x66\x00\x01\x5a\x00\x02\x64\x00\x00\x68\x00\x02\x69\x00\x01\x64\x00\x00\x65\x00\x02\xff\xff\x6a\x00\x64\x00\x00\x66\x00\x08\x01\x00\x00\x00\x02\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let const_null_list_2048 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\x02\x00\x01\x17\x43\x41\x53\x54\x28\x4e\x55\x4c\x4c\x20\x41\x53\x20\x49\x4e\x54\x45\x47\x45\x52\x5b\x5d\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x80\x10\x65\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\x66\x00\x01\x5a\x00\x02\x64\x00\x01\x65\x00\x08\xfe\xff\xff\xff\xff\xff\xff\xff\x68\x00\x01\x69\x00\x01\x64\x00\x00\x65\x00\x00\xff\xff\x6a\x00\x64\x00\x01\x65\x00\x08\xfe\xff\xff\xff\xff\xff\xff\xff\x66\x00\x04\x00\x00\x00\x80\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let const_null_struct_2048 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x01\x00\x00\x01\x61\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\x02\x00\x01\x1f\x43\x41\x53\x54\x28\x4e\x55\x4c\x4c\x20\x41\x53\x20\x53\x54\x52\x55\x43\x54\x28\x61\x20\x49\x4e\x54\x45\x47\x45\x52\x29\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x80\x10\x65\x00\x01\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x01\x00\x00\x01\x61\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\x66\x00\x01\x5a\x00\x02\x64\x00\x01\x65\x00\x08\xfe\xff\xff\xff\xff\xff\xff\xff\x67\x00\x01\x64\x00\x01\x65\x00\x08\xfe\xff\xff\xff\xff\xff\xff\xff\x66\x00\x04\x00\x00\x00\x80\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let const_map_2048 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x66\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x03\x6b\x65\x79\x01\x00\x64\x00\x19\xff\xff\xff\xff\x00\x00\x05\x76\x61\x6c\x75\x65\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x02\x00\x01\x25\x22\x6d\x61\x70\x22\x28\x6c\x69\x73\x74\x5f\x76\x61\x6c\x75\x65\x28\x27\x61\x27\x29\x2c\x20\x6c\x69\x73\x74\x5f\x76\x61\x6c\x75\x65\x28\x31\x29\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x80\x10\x65\x00\x01\x64\x00\x66\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x03\x6b\x65\x79\x01\x00\x64\x00\x19\xff\xff\xff\xff\x00\x00\x05\x76\x61\x6c\x75\x65\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x66\x00\x01\x5a\x00\x02\x64\x00\x00\x68\x00\x01\x69\x00\x01\x64\x00\x00\x65\x00\x01\xff\xff\x6a\x00\x64\x00\x00\x67\x00\x02\x64\x00\x00\x6b\x00\x01\x6c\x00\x04\x01\x00\x00\x00\x6d\x00\x01\x61\xff\xff\x64\x00\x00\x66\x00\x04\x01\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let const_null_map_2048 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x66\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x03\x6b\x65\x79\x01\x00\x64\x00\x19\xff\xff\xff\xff\x00\x00\x05\x76\x61\x6c\x75\x65\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x02\x00\x01\x23\x43\x41\x53\x54\x28\x4e\x55\x4c\x4c\x20\x41\x53\x20\x4d\x41\x50\x28\x56\x41\x52\x43\x48\x41\x52\x2c\x20\x49\x4e\x54\x45\x47\x45\x52\x29\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x80\x10\x65\x00\x01\x64\x00\x66\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x03\x6b\x65\x79\x01\x00\x64\x00\x19\xff\xff\xff\xff\x00\x00\x05\x76\x61\x6c\x75\x65\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x66\x00\x01\x5a\x00\x02\x64\x00\x01\x65\x00\x08\xfe\xff\xff\xff\xff\xff\xff\xff\x68\x00\x01\x69\x00\x01\x64\x00\x00\x65\x00\x00\xff\xff\x6a\x00\x64\x00\x01\x65\x00\x08\xfe\xff\xff\xff\xff\xff\xff\xff\x67\x00\x02\x64\x00\x01\x65\x00\x08\xfe\xff\xff\xff\xff\xff\xff\xff\x6b\x00\x00\x6c\x00\x04\x00\x00\x00\x00\x6d\x00\x00\xff\xff\x64\x00\x01\x65\x00\x08\xfe\xff\xff\xff\xff\xff\xff\xff\x66\x00\x04\x00\x00\x00\x80\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  @debug.assert_eq(
    decode(const_list_2048),
    single_column_message(
      List(Integer),
      Array::make(2048, Value::List([Signed(1L), Signed(2L)])),
      name="list_value(1, 2)",
    ),
  )
  @debug.assert_eq(
    decode(const_null_list_2048),
    single_column_message(
      List(Integer),
      Array::make(2048, Value::Null),
      name="CAST(NULL AS INTEGER[])",
    ),
  )
  @debug.assert_eq(
    decode(const_null_struct_2048),
    single_column_message(
      Struct([("a", Integer)]),
      Array::make(2048, Value::Null),
      name="CAST(NULL AS STRUCT(a INTEGER))",
    ),
  )
  @debug.assert_eq(
    decode(const_map_2048),
    single_column_message(
      Map(Varchar, Integer),
      Array::make(2048, Value::Map([(Text("a"), Signed(1L))])),
      name="\"map\"(list_value('a'), list_value(1))",
    ),
  )
  @debug.assert_eq(
    decode(const_null_map_2048),
    single_column_message(
      Map(Varchar, Integer),
      Array::make(2048, Value::Null),
      name="CAST(NULL AS MAP(VARCHAR, INTEGER))",
    ),
  )
}

///|
test "nested CONSTANT_VECTOR decoding inside LIST and STRUCT and rows=0 guard" {
  // STRUCT(a INTEGER, b VARCHAR) with CONSTANT_VECTOR child "a" and flat child "b".
  let struct_w : Writer = { bytes: [], }
  write_validity(struct_w, [true, true, true])
  struct_w.index_field(103, 2UL)
  struct_w.index_field(90, 2UL)
  struct_w.vector(Integer, [Signed(42L)])
  struct_w.vector(Varchar, [Text("x"), Null, Text("z")])
  struct_w.field(end_object)
  let struct_r : Reader = {
    bytes: Bytes::from_array(struct_w.bytes),
    position: 0,
  }
  @debug.assert_eq(
    struct_r.vector(Struct([("a", Integer), ("b", Varchar)]), 3),
    [
      Struct([Signed(42L), Text("x")]),
      Struct([Signed(42L), Null]),
      Struct([Signed(42L), Text("z")]),
    ],
  )
  // LIST(INTEGER) with CONSTANT_VECTOR child.
  let list_w : Writer = { bytes: [], }
  write_list_header(list_w, [true, true], 4UL, [(0UL, 2UL), (2UL, 2UL)])
  list_w.index_field(90, 2UL)
  list_w.vector(Integer, [Signed(7L)])
  list_w.field(end_object)
  let list_r : Reader = { bytes: Bytes::from_array(list_w.bytes), position: 0, }
  @debug.assert_eq(list_r.vector(List(Integer), 2), [
    List([Signed(7L), Signed(7L)]),
    List([Signed(7L), Signed(7L)]),
  ])
  // Guard encoding = 2 on rows == 0 (outer and nested child when list_size == 0).
  let zero_outer : Writer = { bytes: [], }
  zero_outer.index_field(90, 2UL)
  zero_outer.vector(Integer, [Signed(1L)])
  let zero_outer_r : Reader = {
    bytes: Bytes::from_array(zero_outer.bytes),
    position: 0,
  }
  let res_outer = Ok(zero_outer_r.vector(List(Integer), 0)) catch {
    e => Err(e)
  }
  assert_true(res_outer is Err(Unsupported(_)))
  let zero_child : Writer = { bytes: [], }
  write_list_header(zero_child, [true], 0UL, [(0UL, 0UL)])
  zero_child.index_field(90, 2UL)
  zero_child.vector(Integer, [Signed(1L)])
  zero_child.field(end_object)
  let zero_child_r : Reader = {
    bytes: Bytes::from_array(zero_child.bytes),
    position: 0,
  }
  let res_child = Ok(zero_child_r.vector(List(Integer), 1)) catch {
    e => Err(e)
  }
  assert_true(res_child is Err(Unsupported(_)))
}

///|
test "nested LogicalType and Vector error handling (bounds, overflow, wrong counts, null map keys, empty struct)" {
  // Out-of-range offset, length, and UInt64 offset+length overflow on valid LIST rows.
  let bad_ranges : Array[(UInt64, UInt64, UInt64)] = [
    (2UL, 0UL, 3UL),
    (2UL, 2UL, 1UL),
    (2UL, 0xffffffffffffffffUL, 2UL),
    (1UL, 0xffffffffffffffffUL, 1UL),
  ]
  for item in bad_ranges {
    let w : Writer = { bytes: [], }
    write_list_header(w, [true], item.0, [(item.1, item.2)])
    w.vector(Integer, Array::make(item.0.to_int(), Value::Signed(1L)))
    w.field(end_object)
    let r : Reader = { bytes: Bytes::from_array(w.bytes), position: 0, }
    let res = Ok(r.vector(List(Integer), 1)) catch { e => Err(e) }
    assert_true(res is Err(Malformed(_)))
  }
  // Sentinel out-of-range offset/length on invalid (NULL) LIST/MAP row is ignored on read.
  let sentinel_w : Writer = { bytes: [], }
  write_list_header(sentinel_w, [false], 0UL, [(999UL, 888UL)])
  sentinel_w.vector(Integer, [])
  sentinel_w.field(end_object)
  let sentinel_r : Reader = {
    bytes: Bytes::from_array(sentinel_w.bytes),
    position: 0,
  }
  @debug.assert_eq(sentinel_r.vector(List(Integer), 1), [Null])
  // Encoder emits (0, 0) for invalid/null LIST rows.
  let encoded_null_list = encode(
    single_column_message(List(Integer), [Null, List([Signed(5L)])]),
  )
  @debug.assert_eq(
    decode(encoded_null_list),
    single_column_message(List(Integer), [Null, List([Signed(5L)])]),
  )
  // Wrong LIST entry count (< count and > count).
  for bad_entries in [[], [(0UL, 0UL), (0UL, 0UL)]] {
    let w : Writer = { bytes: [], }
    write_list_header(w, [true], 0UL, bad_entries)
    w.vector(Integer, [])
    w.field(end_object)
    let r : Reader = { bytes: Bytes::from_array(w.bytes), position: 0, }
    let res = Ok(r.vector(List(Integer), 1)) catch { e => Err(e) }
    assert_true(res is Err(Malformed(_)))
  }
  // Wrong STRUCT child vector count.
  let wrong_struct_cnt : Writer = { bytes: [], }
  write_validity(wrong_struct_cnt, [true])
  wrong_struct_cnt.index_field(103, 1UL)
  wrong_struct_cnt.vector(Integer, [Signed(1L)])
  wrong_struct_cnt.field(end_object)
  let r_sc : Reader = {
    bytes: Bytes::from_array(wrong_struct_cnt.bytes),
    position: 0,
  }
  let res_sc = Ok(r_sc.vector(Struct([("a", Integer), ("b", Varchar)]), 1)) catch {
    e => Err(e)
  }
  assert_true(res_sc is Err(Malformed(_)))
  // Wrong MAP child LogicalType schemas.
  let bad_map_children : Array[Type] = [
    Integer,
    Struct([("k", Integer), ("v", Integer)]),
    Struct([("key", Integer)]),
    Struct([("value", Integer), ("key", Integer)]),
    Struct([("key", Integer), ("value", Integer), ("extra", Integer)]),
  ]
  for child in bad_map_children {
    let w : Writer = { bytes: [], }
    w.index_field(100, 102UL)
    w.field(101)
    w.fixed(1UL, 1)
    w.index_field(100, 4UL)
    w.field(200)
    w.logical_type(child)
    w.field(end_object)
    w.field(end_object)
    expect_logical_type_error(Bytes::from_array(w.bytes), "Malformed", "MAP")
  }
  // Null MAP entry (child Struct row is Null) on a valid map row -> Malformed.
  let null_map_entry : Writer = { bytes: [], }
  write_list_header(null_map_entry, [true], 1UL, [(0UL, 1UL)])
  null_map_entry.vector(Struct([("key", Integer), ("value", Integer)]), [Null])
  null_map_entry.field(end_object)
  let r_nme : Reader = {
    bytes: Bytes::from_array(null_map_entry.bytes),
    position: 0,
  }
  let res_nme = Ok(r_nme.vector(Map(Integer, Integer), 1)) catch { e => Err(e) }
  assert_true(res_nme is Err(Malformed(_)))
  // Null MAP key on a valid map row -> Malformed on both read and write.
  let null_map_key : Writer = { bytes: [], }
  write_list_header(null_map_key, [true], 1UL, [(0UL, 1UL)])
  null_map_key.vector(Struct([("key", Integer), ("value", Integer)]), [
    Struct([Null, Signed(1L)]),
  ])
  null_map_key.field(end_object)
  let r_nmk : Reader = {
    bytes: Bytes::from_array(null_map_key.bytes),
    position: 0,
  }
  let res_nmk = Ok(r_nmk.vector(Map(Integer, Integer), 1)) catch { e => Err(e) }
  assert_true(res_nmk is Err(Malformed(_)))
  expect_encode_malformed(
    single_column_message(Map(Integer, Integer), [Map([(Null, Signed(1L))])]),
  )
  // Empty STRUCT (0 fields, omitted field 200 and field 200 = 0) and > max_columns STRUCT fields.
  let empty_struct_omitted : Writer = { bytes: [], }
  empty_struct_omitted.index_field(100, 100UL)
  empty_struct_omitted.field(101)
  empty_struct_omitted.fixed(1UL, 1)
  empty_struct_omitted.index_field(100, 5UL)
  empty_struct_omitted.field(end_object)
  empty_struct_omitted.field(end_object)
  expect_logical_type_error(
    Bytes::from_array(empty_struct_omitted.bytes),
    "Malformed",
    "STRUCT",
  )
  let empty_struct_zero : Writer = { bytes: [], }
  empty_struct_zero.index_field(100, 100UL)
  empty_struct_zero.field(101)
  empty_struct_zero.fixed(1UL, 1)
  empty_struct_zero.index_field(100, 5UL)
  empty_struct_zero.index_field(200, 0UL)
  empty_struct_zero.field(end_object)
  empty_struct_zero.field(end_object)
  expect_logical_type_error(
    Bytes::from_array(empty_struct_zero.bytes),
    "Malformed",
    "STRUCT",
  )
  expect_encode_malformed(single_column_message(Struct([]), []))
  let too_many_fields : Array[(String, Type)] = Array::makei(257, i => {
    ("f\{i}", Integer)
  })
  let res_257 = Ok(encode(single_column_message(Struct(too_many_fields), []))) catch {
    e => Err(e)
  }
  assert_true(res_257 is Err(Limit(_)))
  // Mismatched STRUCT value count / variant and nested invalid Decimal on write.
  expect_encode_malformed(
    single_column_message(Struct([("a", Integer), ("b", Varchar)]), [
      Struct([Signed(1L)]),
    ]),
  )
  expect_encode_malformed(
    single_column_message(Struct([("a", Integer)]), [List([])]),
  )
  expect_encode_malformed(single_column_message(List(Decimal(40, 0)), []))
  // Alias and extension_info on STRUCT/LIST are Unsupported.
  let struct_alias : Writer = { bytes: [], }
  struct_alias.index_field(100, 100UL)
  struct_alias.field(101)
  struct_alias.fixed(1UL, 1)
  struct_alias.index_field(100, 5UL)
  struct_alias.text_field(101, "point")
  struct_alias.index_field(200, 1UL)
  struct_alias.field(0)
  struct_alias.blob(b"x"[:])
  struct_alias.field(1)
  struct_alias.logical_type(Integer)
  struct_alias.field(end_object)
  struct_alias.field(end_object)
  struct_alias.field(end_object)
  expect_logical_type_error(
    Bytes::from_array(struct_alias.bytes),
    "Unsupported",
    "alias",
  )
  let list_ext : Writer = { bytes: [], }
  list_ext.index_field(100, 101UL)
  list_ext.field(101)
  list_ext.fixed(1UL, 1)
  list_ext.index_field(100, 4UL)
  list_ext.field(103)
  list_ext.fixed(1UL, 1)
  list_ext.field(200)
  list_ext.logical_type(Integer)
  list_ext.field(end_object)
  list_ext.field(end_object)
  expect_logical_type_error(
    Bytes::from_array(list_ext.bytes),
    "Unsupported",
    "extension_info",
  )
}

///|
test "max_nesting_depth = 16 and shared cell budget enforcement" {
  // Depth 16 succeeds; depth 17 raises Limit on both encode and decode.
  let mut t16 : Type = Integer
  let mut v16 : Value = Signed(42L)
  for _ in 0..<16 {
    t16 = List(t16)
    v16 = List([v16])
  }
  round_trip_message(single_column_message(t16, [v16]))
  let t17 : Type = List(t16)
  let v17 : Value = List([v16])
  let res_w17 = Ok(encode(single_column_message(t17, [v17]))) catch {
    e => Err(e)
  }
  assert_true(res_w17 is Err(Limit(_)))
  // Hand-crafted depth-17 LogicalType wire payload raises Limit on decode.
  let raw_t17 : Writer = { bytes: [], }
  for _ in 0..<17 {
    raw_t17.index_field(100, 101UL)
    raw_t17.field(101)
    raw_t17.fixed(1UL, 1)
    raw_t17.index_field(100, 4UL)
    raw_t17.field(200)
  }
  raw_t17.index_field(100, 13UL)
  raw_t17.field(end_object)
  for _ in 0..<17 {
    raw_t17.field(end_object)
    raw_t17.field(end_object)
  }
  let r_t17 : Reader = { bytes: Bytes::from_array(raw_t17.bytes), position: 0, }
  let res_r17 = Ok(r_t17.logical_type()) catch { e => Err(e) }
  assert_true(res_r17 is Err(Limit(_)))
  // MAP^8 (wire depth 16) round-trips; MAP^9 (wire depth 18 > 16) raises Limit.
  let mut m8 : Type = Integer
  let mut mv8 : Value = Signed(1L)
  for _ in 0..<8 {
    m8 = Map(Integer, m8)
    mv8 = Map([(Signed(1L), mv8)])
  }
  round_trip_message(single_column_message(m8, [mv8]))
  let m9 : Type = Map(Integer, m8)
  let mv9 : Value = Map([(Signed(1L), mv8)])
  let res_m9 = Ok(encode(single_column_message(m9, [mv9]))) catch {
    e => Err(e)
  }
  assert_true(res_m9 is Err(Limit(_)))
  // Shared cell budget: List(Integer) rows=4, list_size=6 (total 10 <= 10) vs list_size=7 (11 > 10).
  let ok_bytes = {
    let w : Writer = { bytes: [], }
    w.chunk([List(Integer)], {
      rows: 4,
      columns: [
        [
          List([Signed(1L), Signed(2L)]),
          List([Signed(3L), Signed(4L)]),
          List([Signed(5L), Signed(6L)]),
          List([]),
        ],
      ],
    })
    Bytes::from_array(w.bytes)
  }
  let ok_r : Reader = { bytes: ok_bytes, position: 0, }
  ignore(ok_r.chunk(None, 10))
  expect_chunk_limit(ok_bytes, 9)
  // STRUCT with 2 fields, rows=4 -> 4 + 4 + 4 = 12 > 10.
  let st_bytes = {
    let w : Writer = { bytes: [], }
    w.chunk([Struct([("a", Integer), ("b", Integer)])], {
      rows: 4,
      columns: [Array::make(4, Value::Struct([Signed(1L), Signed(2L)]))],
    })
    Bytes::from_array(w.bytes)
  }
  expect_chunk_limit(st_bytes, 10)
  // Outer CONSTANT_VECTOR STRUCT with 2 fields, rows=4 -> 12 > 10.
  let const_st_bytes = {
    let w : Writer = { bytes: [], }
    w.index_field(100, 4UL)
    w.index_field(101, 1UL)
    w.logical_type(Struct([("a", Integer), ("b", Integer)]))
    w.index_field(102, 1UL)
    w.index_field(90, 2UL)
    w.vector(Struct([("a", Integer), ("b", Integer)]), [
      Struct([Signed(1L), Signed(2L)]),
    ])
    w.field(end_object)
    Bytes::from_array(w.bytes)
  }
  expect_chunk_limit(const_st_bytes, 10)
  // Nested CONSTANT_VECTOR amplification bomb (rows=2048, encoding=2, list_size=2048, child encoding=2).
  let bomb_bytes = {
    let w : Writer = { bytes: [], }
    w.index_field(100, 2048UL)
    w.index_field(101, 1UL)
    w.logical_type(List(List(Integer)))
    w.index_field(102, 1UL)
    write_list_header(w, [true], 2048UL, [(0UL, 2048UL)], encoding=2UL)
    write_list_header(w, [true], 1UL, [(0UL, 1UL)], encoding=2UL)
    w.vector(Integer, [Signed(1L)])
    w.field(end_object)
    w.field(end_object)
    w.field(end_object)
    Bytes::from_array(w.bytes)
  }
  expect_chunk_limit(bomb_bytes, max_cells)
  // list_size > max_cells raises Limit.
  let huge_list_size : Writer = { bytes: [], }
  write_list_header(huge_list_size, [true], (max_cells + 1).to_uint64(), [
    (0UL, 0UL),
  ])
  let r_hls : Reader = {
    bytes: Bytes::from_array(huge_list_size.bytes),
    position: 0,
  }
  let res_hls = Ok(r_hls.vector(List(Integer), 1)) catch { e => Err(e) }
  assert_true(res_hls is Err(Limit(_)))
  // Writer::chunk rejects total cells > max_cells.
  let giant_list = Value::List(Array::make(max_cells, Value::Signed(1L)))
  let res_giant = Ok(encode(single_column_message(List(Integer), [giant_list]))) catch {
    e => Err(e)
  }
  assert_true(res_giant is Err(Limit(_)))
  // Overlapping LIST entries (rows=2048, list_size=2000, all entries=(0,2000)) must hit cell budget Limit.
  let overlap_bytes = {
    let w : Writer = { bytes: [], }
    w.index_field(100, 2048UL)
    w.index_field(101, 1UL)
    w.logical_type(List(Integer))
    w.index_field(102, 1UL)
    write_list_header(
      w,
      Array::make(2048, true),
      2000UL,
      Array::make(2048, (0UL, 2000UL)),
    )
    w.vector(Integer, Array::make(2000, Value::Signed(1L)))
    w.field(end_object)
    w.field(end_object)
    Bytes::from_array(w.bytes)
  }
  expect_chunk_limit(overlap_bytes, max_cells)
  // Aliased nested LIST(LIST(INTEGER)): 2048 entries pointing to one inner slice of length 2048 -> Limit.
  let alias_nested_bytes = {
    let w : Writer = { bytes: [], }
    w.index_field(100, 2048UL)
    w.index_field(101, 1UL)
    w.logical_type(List(List(Integer)))
    w.index_field(102, 1UL)
    write_list_header(
      w,
      Array::make(2048, true),
      1UL,
      Array::make(2048, (0UL, 1UL)),
    )
    write_list_header(w, [true], 2048UL, [(0UL, 2048UL)])
    w.vector(Integer, Array::make(2048, Value::Signed(7L)))
    w.field(end_object)
    w.field(end_object)
    w.field(end_object)
    Bytes::from_array(w.bytes)
  }
  expect_chunk_limit(alias_nested_bytes, max_cells)
  // Aliased depth-16 List^16 DAG (rows=16, list_size=16, all entries (0, 16)) must fail fast via next_scale.
  let mut t16_dag : Type = Integer
  for _ in 0..<16 {
    t16_dag = List(t16_dag)
  }
  let dag_bytes = {
    let w : Writer = { bytes: [], }
    w.index_field(100, 16UL)
    w.index_field(101, 1UL)
    w.logical_type(t16_dag)
    w.index_field(102, 1UL)
    for _ in 0..<16 {
      write_list_header(
        w,
        Array::make(16, true),
        16UL,
        Array::make(16, (0UL, 16UL)),
      )
    }
    w.vector(Integer, Array::make(16, Value::Signed(3L)))
    for _ in 0..<16 {
      w.field(end_object)
    }
    w.field(end_object)
    Bytes::from_array(w.bytes)
  }
  expect_chunk_limit(dag_bytes, max_cells)
  // Multi-chunk Prepared & Fetched messages must share the nested cell budget across chunks.
  let big_list_chunk = Chunk::{
    rows: 1,
    columns: [[List(Array::make(270000, Value::Signed(1L)))]],
  }
  let w_one_const_chunk = () => {
    let w : Writer = { bytes: [], }
    w.index_field(100, 2048UL)
    w.index_field(101, 1UL)
    w.logical_type(List(Integer))
    w.index_field(102, 1UL)
    write_list_header(w, [true], 200UL, [(0UL, 200UL)], encoding=2UL)
    w.vector(Integer, Array::make(200, Value::Signed(1L)))
    w.field(end_object)
    w.field(end_object)
    w.bytes
  }
  let const_chunk_bytes = w_one_const_chunk()
  let prep_multi = {
    let w : Writer = { bytes: [], }
    w.index_field(1, 4UL)
    w.text_field(2, "c1")
    w.index_field(3, unset_index)
    w.field(end_object)
    w.index_field(1, 1UL)
    w.logical_type(List(Integer))
    w.index_field(2, 1UL)
    w.blob(b"xs"[:])
    w.index_field(4, 2UL)
    for _ in 0..<2 {
      w.fixed(1UL, 1)
      w.field(300)
      for b in const_chunk_bytes {
        w.bytes.push(b)
      }
      w.field(end_object)
    }
    w.query_id(5, { upper: 0L, lower: 1UL, })
    w.field(end_object)
    Bytes::from_array(w.bytes)
  }
  let res_prep_multi = Ok(decode(prep_multi)) catch { e => Err(e) }
  assert_true(res_prep_multi is Err(Limit(_)))
  let fetch_multi = {
    let w : Writer = { bytes: [], }
    w.index_field(1, 8UL)
    w.text_field(2, "c1")
    w.index_field(3, unset_index)
    w.field(end_object)
    w.index_field(1, 2UL)
    w.index_field(2, 2UL)
    w.index_field(3, 1UL)
    w.field(end_object)
    for _ in 0..<2 {
      for b in const_chunk_bytes {
        w.bytes.push(b)
      }
    }
    Bytes::from_array(w.bytes)
  }
  let res_fetch_multi = Ok(decode(fetch_multi)) catch { e => Err(e) }
  assert_true(res_fetch_multi is Err(Limit(_)))
  let res_enc_multi = Ok(
    encode({
      connection: "c1",
      query: None,
      body: Fetched({
        types: [List(Integer)],
        chunks: [big_list_chunk, big_list_chunk],
        index: Some(1UL),
        total: Some(1UL),
      }),
    }),
  ) catch {
    e => Err(e)
  }
  assert_true(res_enc_multi is Err(Limit(_)))
}

///|
fn concat_bytes(parts : Array[Bytes]) -> Bytes {
  let out : Array[Byte] = []
  for part in parts {
    for b in part {
      out.push(b)
    }
  }
  Bytes::from_array(out)
}

///|
fn sel_u32_bytes(indices : Array[Int32]) -> Bytes {
  let w : Writer = { bytes: [], }
  for idx in indices {
    w.fixed(idx.to_uint64(), 4)
  }
  Bytes::from_array(w.bytes)
}

///|
fn expect_vector_unsupported(
  bytes : Bytes,
  typ : Type,
  rows : Int32,
  fragment : String,
) -> Unit raise {
  let r : Reader = { bytes, position: 0, }
  let res = Ok(r.vector(typ, rows)) catch { e => Err(e) }
  guard res is Err(Unsupported(msg)) else {
    fail("expected Unsupported(\{fragment}), got \{@debug.to_string(res)}")
  }
  assert_true(msg.contains(fragment))
}

///|
fn expect_vector_malformed(
  bytes : Bytes,
  typ : Type,
  rows : Int32,
  fragment : String,
) -> Unit raise {
  let r : Reader = { bytes, position: 0, }
  let res = Ok(r.vector(typ, rows)) catch { e => Err(e) }
  guard res is Err(Malformed(msg)) else {
    fail("expected Malformed(\{fragment}), got \{@debug.to_string(res)}")
  }
  assert_true(msg.contains(fragment))
}

///|
fn expect_vector_limit(
  bytes : Bytes,
  typ : Type,
  rows : Int32,
  budget : Int32,
) -> Unit raise {
  let r : Reader = { bytes, position: 0, }
  let res = Ok(r.vector(typ, rows, budget=Ref(budget))) catch { e => Err(e) }
  assert_true(res is Err(Limit(_)))
}

///|
fn write_flat_vector(
  w : Writer,
  typ : Type,
  values : Array[Value],
) -> Unit raise {
  w.write_flat_payload(typ, values, Ref(max_cells), 0, 1, None)
}

///|
fn write_seq_bytes(start : Int64, increment : Int64) -> Bytes {
  let w : Writer = { bytes: [], }
  w.index_field(90, 4UL)
  w.field(91)
  w.sleb(start)
  w.field(92)
  w.sleb(increment)
  w.field(end_object)
  Bytes::from_array(w.bytes)
}

///|
test "real DuckDB v2.0.1 SEQUENCE_VECTOR and DICTIONARY_VECTOR wire bytes decode and match encoder" {
  let seq_2048 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x0e\xff\xff\x02\x00\x01\x05\x72\x61\x6e\x67\x65\x04\x00\x01\x01\x2c\x01\x64\x00\x80\x10\x65\x00\x01\x64\x00\x0e\xff\xff\x66\x00\x01\x5a\x00\x04\x5b\x00\x00\x5c\x00\x01\xff\xff\xff\xff\xff\xff\x05\x00\x00\x01\xff\xff"
  let seq_2048_msg = single_column_message(
    BigInt,
    Array::makei(2048, i => Value::Signed(i.to_int64())),
    name="range",
    id_lower=1UL,
  )
  @debug.assert_eq(decode(seq_2048), seq_2048_msg)
  assert_eq(encode(seq_2048_msg), seq_2048)

  // Multi-chunk SELECT range FROM range(4000): 2048 + 1952 rows, both SEQUENCE_VECTOR.
  let seq_4000 = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x0e\xff\xff\x02\x00\x01\x05\x72\x61\x6e\x67\x65\x04\x00\x02\x01\x2c\x01\x64\x00\x80\x10\x65\x00\x01\x64\x00\x0e\xff\xff\x66\x00\x01\x5a\x00\x04\x5b\x00\x00\x5c\x00\x01\xff\xff\xff\xff\xff\xff\x01\x2c\x01\x64\x00\xa0\x0f\x65\x00\x01\x64\x00\x0e\xff\xff\x66\x00\x01\x5a\x00\x04\x5b\x00\x80\x10\x5c\x00\x01\xff\xff\xff\xff\xff\xff\x05\x00\x00\x02\xff\xff"
  let seq_4000_msg : Message = {
    connection: "",
    query: None,
    body: Prepared(
      {
        types: [BigInt],
        names: ["range"],
        chunks: [
          {
            rows: 2048,
            columns: [Array::makei(2048, i => Value::Signed(i.to_int64()))],
          },
          {
            rows: 1952,
            columns: [
              Array::makei(1952, i => Value::Signed((2048 + i).to_int64())),
            ],
          },
        ],
        more: false,
      },
      { upper: 0L, lower: 2UL, },
    ),
  }
  @debug.assert_eq(decode(seq_4000), seq_4000_msg)
  assert_eq(encode(seq_4000_msg), seq_4000)

  // Negative start and negative increment: SELECT range FROM range(-5, -4096, -2) -> 2046 rows.
  let seq_neg_neg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x0e\xff\xff\x02\x00\x01\x05\x72\x61\x6e\x67\x65\x04\x00\x01\x01\x2c\x01\x64\x00\xfe\x0f\x65\x00\x01\x64\x00\x0e\xff\xff\x66\x00\x01\x5a\x00\x04\x5b\x00\x7b\x5c\x00\x7e\xff\xff\xff\xff\xff\xff\x05\x00\x00\x03\xff\xff"
  let seq_neg_msg = single_column_message(
    BigInt,
    Array::makei(2046, i => Value::Signed(-5L - i.to_int64() * 2L)),
    name="range",
    id_lower=3UL,
  )
  @debug.assert_eq(decode(seq_neg_neg), seq_neg_msg)
  assert_eq(encode(seq_neg_msg), seq_neg_neg)

  // Real DuckDB v2.0.1 DICTIONARY_VECTOR (VARCHAR with NULL): SELECT ['a', NULL, 'b'][1 + (i % 3)] FROM range(1024) t(i)
  let dict_1024_null = concat_bytes([
    b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x19\xff\xff\x02\x00\x01\x29\x6c\x69\x73\x74\x5f\x76\x61\x6c\x75\x65\x28\x27\x61\x27\x2c\x20\x4e\x55\x4c\x4c\x2c\x20\x27\x62\x27\x29\x5b\x28\x31\x20\x2b\x20\x28\x69\x20\x25\x20\x33\x29\x29\x5d\x04\x00\x01\x01\x2c\x01\x64\x00\x80\x08\x65\x00\x01\x64\x00\x19\xff\xff\x66\x00\x01\x5a\x00\x03\x5b\x00\x80\x20",
    sel_u32_bytes(Array::makei(1024, i => i % 3)),
    b"\x5c\x00\x03\x64\x00\x01\x65\x00\x08\xfd\xff\xff\xff\xff\xff\xff\xff\x6b\x00\x02\x6c\x00\x0c\x01\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x6d\x00\x02\x61\x62\xff\xff\xff\xff\xff\xff\x05\x00\x00\x04\xff\xff",
  ])
  let dict_1024_null_vals = Array::makei(1024, i => {
    match i % 3 {
      0 => Value::Text("a")
      1 => Null
      _ => Text("b")
    }
  })
  let dict_1024_null_msg = single_column_message(
    Varchar,
    dict_1024_null_vals,
    name="list_value('a', NULL, 'b')[(1 + (i % 3))]",
    id_lower=4UL,
  )
  @debug.assert_eq(decode(dict_1024_null), dict_1024_null_msg)
  assert_eq(encode(dict_1024_null_msg), dict_1024_null)

  // Real DuckDB v2.0.1 DICTIONARY_VECTOR (LIST(INTEGER)): SELECT [[1, 2], [3]][1 + (i % 2)] FROM range(1024) t(i)
  let dict_1024_list = concat_bytes([
    b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\x02\x00\x01\x3a\x6c\x69\x73\x74\x5f\x76\x61\x6c\x75\x65\x28\x6c\x69\x73\x74\x5f\x76\x61\x6c\x75\x65\x28\x31\x2c\x20\x32\x29\x2c\x20\x6c\x69\x73\x74\x5f\x76\x61\x6c\x75\x65\x28\x33\x29\x29\x5b\x28\x31\x20\x2b\x20\x28\x69\x20\x25\x20\x32\x29\x29\x5d\x04\x00\x01\x01\x2c\x01\x64\x00\x80\x08\x65\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\x66\x00\x01\x5a\x00\x03\x5b\x00\x80\x20",
    sel_u32_bytes(Array::makei(1024, i => i % 2)),
    b"\x5c\x00\x02\x64\x00\x00\x68\x00\x03\x69\x00\x02\x64\x00\x00\x65\x00\x02\xff\xff\x64\x00\x02\x65\x00\x01\xff\xff\x6a\x00\x64\x00\x00\x66\x00\x0c\x01\x00\x00\x00\x02\x00\x00\x00\x03\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x05\xff\xff",
  ])
  let dict_1024_list_vals = Array::makei(1024, i => {
    if i % 2 == 0 {
      Value::List([Signed(1L), Signed(2L)])
    } else {
      List([Signed(3L)])
    }
  })
  let dict_1024_list_msg = single_column_message(
    List(Integer),
    dict_1024_list_vals,
    name="list_value(list_value(1, 2), list_value(3))[(1 + (i % 2))]",
    id_lower=5UL,
  )
  @debug.assert_eq(decode(dict_1024_list), dict_1024_list_msg)
  assert_eq(encode(dict_1024_list_msg), dict_1024_list)

  // Real DuckDB v2.0.1 DICTIONARY_VECTOR (MAP(VARCHAR, INTEGER)) with empty MAP slot.
  let dict_1024_map = concat_bytes([
    b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x66\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x03\x6b\x65\x79\x01\x00\x64\x00\x19\xff\xff\xff\xff\x00\x00\x05\x76\x61\x6c\x75\x65\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x02\x00\x01\x63\x6c\x69\x73\x74\x5f\x76\x61\x6c\x75\x65\x28\x22\x6d\x61\x70\x22\x28\x6c\x69\x73\x74\x5f\x76\x61\x6c\x75\x65\x28\x27\x61\x27\x29\x2c\x20\x6c\x69\x73\x74\x5f\x76\x61\x6c\x75\x65\x28\x31\x29\x29\x2c\x20\x22\x6d\x61\x70\x22\x28\x6c\x69\x73\x74\x5f\x76\x61\x6c\x75\x65\x28\x29\x2c\x20\x6c\x69\x73\x74\x5f\x76\x61\x6c\x75\x65\x28\x29\x29\x29\x5b\x28\x31\x20\x2b\x20\x28\x69\x20\x25\x20\x32\x29\x29\x5d\x04\x00\x01\x01\x2c\x01\x64\x00\x80\x08\x65\x00\x01\x64\x00\x66\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x02\x00\x00\x03\x6b\x65\x79\x01\x00\x64\x00\x19\xff\xff\xff\xff\x00\x00\x05\x76\x61\x6c\x75\x65\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x66\x00\x01\x5a\x00\x03\x5b\x00\x80\x20",
    sel_u32_bytes(Array::makei(1024, i => i % 2)),
    b"\x5c\x00\x02\x64\x00\x00\x68\x00\x01\x69\x00\x02\x64\x00\x00\x65\x00\x01\xff\xff\x64\x00\x01\x65\x00\x00\xff\xff\x6a\x00\x64\x00\x00\x67\x00\x02\x64\x00\x00\x6b\x00\x01\x6c\x00\x04\x01\x00\x00\x00\x6d\x00\x01\x61\xff\xff\x64\x00\x00\x66\x00\x04\x01\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x06\xff\xff",
  ])
  let dict_1024_map_vals = Array::makei(1024, i => {
    if i % 2 == 0 {
      Value::Map([(Text("a"), Signed(1L))])
    } else {
      Map([])
    }
  })
  let dict_1024_map_msg = single_column_message(
    Map(Varchar, Integer),
    dict_1024_map_vals,
    name="list_value(\"map\"(list_value('a'), list_value(1)), \"map\"(list_value(), list_value()))[(1 + (i % 2))]",
    id_lower=6UL,
  )
  @debug.assert_eq(decode(dict_1024_map), dict_1024_map_msg)
  @debug.assert_eq(decode(encode(dict_1024_map_msg)), dict_1024_map_msg)
}

///|
test "VectorType unsupported encodings, SEQUENCE_VECTOR validation/overflow, and DICTIONARY_VECTOR validation" {
  // Unsupported encodings: FSST_VECTOR (1), SHREDDED_VECTOR (5), and unknown (6).
  for
    pair in [
      (1UL, "FSST_VECTOR (1)"),
      (5UL, "SHREDDED_VECTOR (5)"),
      (6UL, "vector encoding 6"),
    ] {
    let w : Writer = { bytes: [], }
    w.index_field(90, pair.0)
    expect_vector_unsupported(Bytes::from_array(w.bytes), Varchar, 1, pair.1)
  }

  // SEQUENCE_VECTOR valid signed types, zero increment, 0 rows, and exact bounds.
  let r_tiny : Reader = { bytes: write_seq_bytes(-128L, 127L), position: 0, }
  @debug.assert_eq(r_tiny.vector(TinyInt, 3), [
    Signed(-128L),
    Signed(-1L),
    Signed(126L),
  ])
  let r_small : Reader = {
    bytes: write_seq_bytes(32767L, -32768L),
    position: 0,
  }
  @debug.assert_eq(r_small.vector(SmallInt, 2), [Signed(32767L), Signed(-1L)])
  let r_int : Reader = {
    bytes: write_seq_bytes(-2147483648L, 2147483647L),
    position: 0,
  }
  @debug.assert_eq(r_int.vector(Integer, 3), [
    Signed(-2147483648L),
    Signed(-1L),
    Signed(2147483646L),
  ])
  let r_big : Reader = {
    bytes: write_seq_bytes(-9223372036854775808L, 9223372036854775807L),
    position: 0,
  }
  @debug.assert_eq(r_big.vector(BigInt, 3), [
    Signed(-9223372036854775808L),
    Signed(-1L),
    Signed(9223372036854775806L),
  ])
  let r_zero_inc : Reader = { bytes: write_seq_bytes(42L, 0L), position: 0, }
  @debug.assert_eq(r_zero_inc.vector(Integer, 3), [
    Signed(42L),
    Signed(42L),
    Signed(42L),
  ])
  let r_zero_rows : Reader = { bytes: write_seq_bytes(127L, 1L), position: 0, }
  @debug.assert_eq(r_zero_rows.vector(TinyInt, 0), [])

  // SEQUENCE_VECTOR rejects non-signed integer types.
  let seq_bytes = write_seq_bytes(0L, 1L)
  for
    bad_typ in [
      UTinyInt,
      USmallInt,
      UInteger,
      UBigInt,
      Decimal(4, 0),
      Date,
      Time,
      Timestamp,
      Boolean,
      Float,
      Double,
      Varchar,
      Blob,
      SqlNull,
      List(Integer),
      Struct([("a", Integer)]),
    ] {
    expect_vector_malformed(
      seq_bytes, bad_typ, 2, "SEQUENCE_VECTOR is only supported for signed integer types",
    )
  }

  // SEQUENCE_VECTOR rejects out-of-range start, increment, and overflowed steps (including Int64 wraparound).
  let bad_seq_cases : Array[(Type, Int32, Int64, Int64)] = [
    (TinyInt, 0, 128L, 1L),
    (TinyInt, 0, -129L, 1L),
    (TinyInt, 0, 0L, 128L),
    (TinyInt, 0, 0L, -129L),
    (TinyInt, 2, 127L, 1L),
    (SmallInt, 2, -32768L, -1L),
    (Integer, 2, 2147483647L, 1L),
    (BigInt, 2, 9223372036854775807L, 1L),
    (BigInt, 2, -9223372036854775808L, -1L),
    (BigInt, 4, -9223372036854775808L, 9223372036854775807L),
  ]
  for item in bad_seq_cases {
    expect_vector_malformed(
      write_seq_bytes(item.2, item.3),
      item.0,
      item.1,
      "SEQUENCE_VECTOR value out of range",
    )
  }
  // Truncated / malformed field framing in SEQUENCE_VECTOR.
  let missing_92 : Writer = { bytes: [], }
  missing_92.index_field(90, 4UL)
  missing_92.field(91)
  missing_92.sleb(0L)
  missing_92.field(end_object)
  expect_vector_malformed(
    Bytes::from_array(missing_92.bytes),
    Integer,
    1,
    "expected property 92",
  )

  // DICTIONARY_VECTOR boundary & error cases:
  // rows == 0 && dict_count == 0 -> []; rows == 0 && dict_count > 0 -> [] consuming dict payload.
  let dict_0_0 : Writer = { bytes: [], }
  dict_0_0.index_field(90, 3UL)
  dict_0_0.index_field(91, 0UL)
  dict_0_0.index_field(92, 0UL)
  dict_0_0.vector(Integer, [])
  let r_dict_0_0 : Reader = {
    bytes: Bytes::from_array(dict_0_0.bytes),
    position: 0,
  }
  @debug.assert_eq(r_dict_0_0.vector(Integer, 0), [])
  assert_eq(r_dict_0_0.position, dict_0_0.bytes.length())

  let dict_0_2 : Writer = { bytes: [], }
  dict_0_2.index_field(90, 3UL)
  dict_0_2.index_field(91, 0UL)
  dict_0_2.index_field(92, 2UL)
  dict_0_2.vector(Integer, [Signed(10L), Signed(20L)])
  let r_dict_0_2 : Reader = {
    bytes: Bytes::from_array(dict_0_2.bytes),
    position: 0,
  }
  @debug.assert_eq(r_dict_0_2.vector(Integer, 0), [])
  assert_eq(r_dict_0_2.position, dict_0_2.bytes.length())

  // rows == 1 && dict_count == 0 -> Malformed index out of range.
  let dict_1_0 : Writer = { bytes: [], }
  dict_1_0.index_field(90, 3UL)
  dict_1_0.field(91)
  dict_1_0.blob(sel_u32_bytes([0])[:])
  dict_1_0.index_field(92, 0UL)
  dict_1_0.vector(Integer, [])
  expect_vector_malformed(
    Bytes::from_array(dict_1_0.bytes),
    Integer,
    1,
    "dictionary selection index out of range",
  )

  // Wrong sel_vector size (3 bytes instead of 4, and 8 bytes instead of 4).
  for bad_sel in [b"\x00\x00\x00", b"\x00\x00\x00\x00\x00\x00\x00\x00"] {
    let w : Writer = { bytes: [], }
    w.index_field(90, 3UL)
    w.field(91)
    w.blob(bad_sel[:])
    w.index_field(92, 1UL)
    w.vector(Integer, [Signed(1L)])
    expect_vector_malformed(
      Bytes::from_array(w.bytes),
      Integer,
      1,
      "incorrect dictionary selection vector size",
    )
  }

  // Selection index out of range (idx == dict_count, and idx = 0xffffffffU).
  for bad_idx in [1, -1] {
    let w : Writer = { bytes: [], }
    w.index_field(90, 3UL)
    w.field(91)
    w.blob(sel_u32_bytes([bad_idx])[:])
    w.index_field(92, 1UL)
    w.vector(Integer, [Signed(1L)])
    expect_vector_malformed(
      Bytes::from_array(w.bytes),
      Integer,
      1,
      "dictionary selection index out of range",
    )
  }

  // dict_count > max_cells -> Limit.
  let dict_too_many : Writer = { bytes: [], }
  dict_too_many.index_field(90, 3UL)
  dict_too_many.index_field(91, 0UL)
  dict_too_many.index_field(92, (max_cells + 1).to_uint64())
  expect_vector_limit(
    Bytes::from_array(dict_too_many.bytes),
    Integer,
    0,
    max_cells,
  )

  // Inline dict payload must not wrap another field 90 encoding header.
  let nested_90 : Writer = { bytes: [], }
  nested_90.index_field(90, 3UL)
  nested_90.field(91)
  nested_90.blob(sel_u32_bytes([0, 0, 0, 0])[:])
  nested_90.index_field(92, 1UL)
  nested_90.index_field(90, 0UL)
  write_flat_vector(nested_90, Integer, [Signed(1L)])
  expect_vector_malformed(
    Bytes::from_array(nested_90.bytes),
    Integer,
    4,
    "expected property 100",
  )

  // Nested DICTIONARY_VECTOR inside STRUCT and SEQUENCE_VECTOR inside LIST + DICTIONARY_VECTOR inside CONSTANT_VECTOR.
  let nested_dict_seq : Writer = { bytes: [], }
  // Outer DICTIONARY_VECTOR (rows=4, dict_count=2, sel=[0, 1, 0, 1]) over STRUCT(a INTEGER, b VARCHAR)
  nested_dict_seq.index_field(90, 3UL)
  nested_dict_seq.field(91)
  nested_dict_seq.blob(sel_u32_bytes([0, 1, 0, 1])[:])
  nested_dict_seq.index_field(92, 2UL)
  write_validity(nested_dict_seq, [true, true])
  nested_dict_seq.index_field(103, 2UL)
  // Field a: SEQUENCE_VECTOR (start=10, inc=5)
  for b in write_seq_bytes(10L, 5L) {
    nested_dict_seq.bytes.push(b)
  }
  // Field b: nested DICTIONARY_VECTOR (rows=2, dict_count=1, sel=[0, 0]) -> ["ok"]
  nested_dict_seq.index_field(90, 3UL)
  nested_dict_seq.field(91)
  nested_dict_seq.blob(sel_u32_bytes([0, 0])[:])
  nested_dict_seq.index_field(92, 1UL)
  write_flat_vector(nested_dict_seq, Varchar, [Text("ok")])
  nested_dict_seq.field(end_object)
  let r_nds : Reader = {
    bytes: Bytes::from_array(nested_dict_seq.bytes),
    position: 0,
  }
  @debug.assert_eq(r_nds.vector(Struct([("a", Integer), ("b", Varchar)]), 4), [
    Struct([Signed(10L), Text("ok")]),
    Struct([Signed(15L), Text("ok")]),
    Struct([Signed(10L), Text("ok")]),
    Struct([Signed(15L), Text("ok")]),
  ])
}

///|
test "DICTIONARY_VECTOR exact weighted cell-budget accounting (DoS bombs, dead slots, high cardinality)" {
  // 1. Dictionary-of-List DoS bomb: rows=2048, dict_count=1, list len=2000 -> 4,096,000 > max_cells -> Limit.
  let dict_list_bomb = {
    let w : Writer = { bytes: [], }
    w.index_field(90, 3UL)
    w.field(91)
    w.blob(sel_u32_bytes(Array::make(2048, 0))[:])
    w.index_field(92, 1UL)
    write_list_header(w, [true], 2000UL, [(0UL, 2000UL)])
    write_flat_vector(w, Integer, Array::make(2000, Value::Signed(1L)))
    w.field(end_object)
    Bytes::from_array(w.bytes)
  }
  expect_vector_limit(dict_list_bomb, List(Integer), 2048, max_cells)

  // 2. Dictionary-of-Map DoS bomb: rows=2048, dict_count=1, map len=2000 -> Limit.
  let dict_map_bomb = {
    let w : Writer = { bytes: [], }
    w.index_field(90, 3UL)
    w.field(91)
    w.blob(sel_u32_bytes(Array::make(2048, 0))[:])
    w.index_field(92, 1UL)
    write_list_header(w, [true], 2000UL, [(0UL, 2000UL)])
    write_flat_vector(
      w,
      Struct([("key", Integer), ("value", Integer)]),
      Array::make(2000, Value::Struct([Signed(1L), Signed(2L)])),
    )
    w.field(end_object)
    Bytes::from_array(w.bytes)
  }
  expect_vector_limit(dict_map_bomb, Map(Integer, Integer), 2048, max_cells)

  // 3. Dictionary-of-Struct weighted budget: rows=4, dict_count=1, 2 fields -> 4 + 4 + 4 = 12.
  let dict_struct_small = {
    let w : Writer = { bytes: [], }
    w.index_field(90, 3UL)
    w.field(91)
    w.blob(sel_u32_bytes([0, 0, 0, 0])[:])
    w.index_field(92, 1UL)
    write_flat_vector(w, Struct([("a", Integer), ("b", Integer)]), [
      Struct([Signed(1L), Signed(2L)]),
    ])
    Bytes::from_array(w.bytes)
  }
  let r_ds_ok : Reader = { bytes: dict_struct_small, position: 0, }
  assert_eq(
    r_ds_ok
    .vector(Struct([("a", Integer), ("b", Integer)]), 4, budget=Ref(12))
    .length(),
    4,
  )
  expect_vector_limit(
    dict_struct_small,
    Struct([("a", Integer), ("b", Integer)]),
    4,
    11,
  )

  // 4. High-cardinality Dictionary-of-List MUST PASS (no false rejection):
  // rows=2048, dict_count=1000: slot 0 (list len 1) referenced 1049x, slots 1..999 (list len 1) referenced 1x each.
  // Total materialized cells = 2048 + 2048 = 4096 <= max_cells.
  let hi_card_sel = Array::makei(2048, i => if i < 1049 { 0 } else { i - 1048 })
  let hi_card_entries = Array::makei(1000, j => (j.to_uint64(), 1UL))
  let hi_card_bytes = {
    let w : Writer = { bytes: [], }
    w.index_field(90, 3UL)
    w.field(91)
    w.blob(sel_u32_bytes(hi_card_sel)[:])
    w.index_field(92, 1000UL)
    write_list_header(w, Array::make(1000, true), 1000UL, hi_card_entries)
    write_flat_vector(
      w,
      Integer,
      Array::makei(1000, j => Value::Signed(j.to_int64())),
    )
    w.field(end_object)
    Bytes::from_array(w.bytes)
  }
  let r_hc : Reader = { bytes: hi_card_bytes, position: 0, }
  let hc_vals = r_hc.vector(List(Integer), 2048, budget=Ref(4096))
  assert_eq(hc_vals.length(), 2048)
  @debug.assert_eq(hc_vals[0], List([Signed(0L)]))
  @debug.assert_eq(hc_vals[2047], List([Signed(999L)]))
  expect_vector_limit(hi_card_bytes, List(Integer), 2048, 4095)

  // 5. Unreferenced dead dict slots budget bypass prevented:
  // Scalar: rows=1, dict_count=10, sel=[0] -> 1 + 9 unref = 10 cells.
  let dead_scalar = {
    let w : Writer = { bytes: [], }
    w.index_field(90, 3UL)
    w.field(91)
    w.blob(sel_u32_bytes([0])[:])
    w.index_field(92, 10UL)
    write_flat_vector(w, Integer, Array::make(10, Value::Signed(7L)))
    Bytes::from_array(w.bytes)
  }
  let r_ds : Reader = { bytes: dead_scalar, position: 0, }
  @debug.assert_eq(r_ds.vector(Integer, 1, budget=Ref(10)), [Signed(7L)])
  expect_vector_limit(dead_scalar, Integer, 1, 9)

  // List with unreferenced dead dict slot carrying 100 child elements: 1 + 1 unref + 100 list_size = 102 cells.
  let dead_list = {
    let w : Writer = { bytes: [], }
    w.index_field(90, 3UL)
    w.field(91)
    w.blob(sel_u32_bytes([0])[:])
    w.index_field(92, 2UL)
    write_list_header(w, [true, true], 100UL, [(0UL, 0UL), (0UL, 100UL)])
    write_flat_vector(w, Integer, Array::make(100, Value::Signed(1L)))
    w.field(end_object)
    Bytes::from_array(w.bytes)
  }
  let r_dl : Reader = { bytes: dead_list, position: 0, }
  @debug.assert_eq(r_dl.vector(List(Integer), 1, budget=Ref(102)), [List([])])
  expect_vector_limit(dead_list, List(Integer), 1, 101)

  // 6. Nested CONSTANT_VECTOR (2048) -> STRUCT -> DICTIONARY_VECTOR (dict=1) -> LIST (len 500) -> Limit!
  let const_struct_dict_bomb = {
    let w : Writer = { bytes: [], }
    w.index_field(90, 2UL)
    write_validity(w, [true])
    w.index_field(103, 1UL)
    w.index_field(90, 3UL)
    w.field(91)
    w.blob(sel_u32_bytes([0])[:])
    w.index_field(92, 1UL)
    write_list_header(w, [true], 500UL, [(0UL, 500UL)])
    write_flat_vector(w, Integer, Array::make(500, Value::Signed(1L)))
    w.field(end_object)
    w.field(end_object)
    Bytes::from_array(w.bytes)
  }
  expect_vector_limit(
    const_struct_dict_bomb,
    Struct([("xs", List(Integer))]),
    2048,
    max_cells,
  )
}

///|
test "Writer sequence/dictionary compression selection, -0.0 preservation, and budget enforcement" {
  // Sequence compression selected for TinyInt/SmallInt/Integer/BigInt when length >= 4 and nonzero step.
  for
    item in [
      (
        Type::TinyInt,
        [Value::Signed(-10L), Signed(-5L), Signed(0L), Signed(5L)],
      ),
      (SmallInt, [Signed(100L), Signed(90L), Signed(80L), Signed(70L)]),
      (Integer, [Signed(-2L), Signed(0L), Signed(2L), Signed(4L)]),
      (
        BigInt,
        [
          Signed(-9223372036854775808L),
          Signed(-4611686018427387904L),
          Signed(0L),
          Signed(4611686018427387904L),
        ],
      ),
    ] {
    let w : Writer = { bytes: [], }
    w.vector(item.0, item.1)
    assert_eq(w.bytes[0], b'\x5a')
    assert_eq(w.bytes[1], b'\x00')
    assert_eq(w.bytes[2], b'\x04')
    round_trip_message(single_column_message(item.0, item.1))
  }

  // Sequence compression skipped on length < 4, unsigned types, zero step (uses dict), or NULL present (uses dict).
  let short_w : Writer = { bytes: [], }
  short_w.vector(Integer, [Signed(1L), Signed(2L), Signed(3L)])
  assert_eq(short_w.bytes[0], b'\x64') // flat field 100

  let uint_seq_w : Writer = { bytes: [], }
  uint_seq_w.vector(UInteger, [
    Unsigned(1UL),
    Unsigned(2UL),
    Unsigned(3UL),
    Unsigned(4UL),
  ])
  assert_eq(uint_seq_w.bytes[0], b'\x64') // 4 distinct values -> flat

  let zero_step_w : Writer = { bytes: [], }
  zero_step_w.vector(Integer, [Signed(5L), Signed(5L), Signed(5L), Signed(5L)])
  assert_eq(zero_step_w.bytes[0], b'\x5a')
  assert_eq(zero_step_w.bytes[2], b'\x03') // dictionary!

  let seq_with_null_w : Writer = { bytes: [], }
  seq_with_null_w.vector(Integer, [
    Signed(1L),
    Null,
    Signed(1L),
    Null,
    Signed(1L),
  ])
  assert_eq(seq_with_null_w.bytes[0], b'\x5a')
  assert_eq(seq_with_null_w.bytes[2], b'\x03')

  // Dictionary compression selected for low cardinality, skipped for Float/Double/SqlNull and dict*2 >= len.
  for
    item in [
      (
        Type::Varchar,
        [
          Value::Text("a"),
          Null,
          Text("a"),
          Null,
          Text("b"),
          Text("a"),
          Text("a"),
        ],
      ),
      (
        Decimal(4, 2),
        [
          Decimal(0L, 1234UL),
          Decimal(0L, 1234UL),
          Decimal(0L, 1234UL),
          Decimal(0L, 1234UL),
        ],
      ),
      (
        List(Integer),
        [
          List([Signed(1L), Signed(2L)]),
          Null,
          List([Signed(1L), Signed(2L)]),
          Null,
          List([Signed(1L), Signed(2L)]),
        ],
      ),
      (
        Struct([("k", Varchar), ("v", Integer)]),
        [
          Struct([Text("x"), Signed(1L)]),
          Struct([Text("x"), Signed(1L)]),
          Struct([Text("x"), Signed(1L)]),
          Struct([Text("x"), Signed(1L)]),
        ],
      ),
    ] {
    let w : Writer = { bytes: [], }
    w.vector(item.0, item.1)
    assert_eq(w.bytes[0], b'\x5a')
    assert_eq(w.bytes[2], b'\x03')
    round_trip_message(single_column_message(item.0, item.1))
  }

  for
    flat_item in [
      (Type::Float, [Value::Float(1.0), Float(1.0), Float(1.0), Float(1.0)]),
      (Double, [Double(1.0), Double(1.0), Double(1.0), Double(1.0)]),
      (SqlNull, [Null, Null, Null, Null]),
      (Integer, [Signed(1L), Signed(2L), Signed(1L), Signed(2L)]), // 2 * 2 >= 4 -> flat
      (Varchar, [Value::Text("a"), Null, Text("a"), Null, Text("b"), Text("a")]), // 3 * 2 >= 6 -> flat
    ] {
    let w : Writer = { bytes: [], }
    w.vector(flat_item.0, flat_item.1)
    assert_eq(w.bytes[0], b'\x64')
    round_trip_message(single_column_message(flat_item.0, flat_item.1))
  }

  // -0.0 vs +0.0 sign bit preserved inside dictionary-compressed Struct and List!
  let f_neg0 : Float = -0.0
  let f_pos0 : Float = 0.0
  let d_neg0 : Double = -0.0
  let d_pos0 : Double = 0.0
  let neg0_struct_msg = single_column_message(
    Struct([("f", Float), ("d", Double)]),
    [
      Struct([Float(f_neg0), Double(d_neg0)]),
      Struct([Float(f_pos0), Double(d_pos0)]),
      Struct([Float(f_neg0), Double(d_neg0)]),
      Struct([Float(f_pos0), Double(d_pos0)]),
      Struct([Float(f_neg0), Double(d_neg0)]),
    ],
  )
  let decoded_neg0 = decode(encode(neg0_struct_msg))
  guard decoded_neg0.body
    is Prepared(
      {
        chunks: [
          {
            columns: [
              [
                Struct([Float(f0), Double(d0)]),
                Struct([Float(f1), Double(d1)]),
                ..,
              ],
            ],
            ..
          },
        ],
        ..
      },
      _,
    ) else {
    fail("unexpected decoded neg0 shape")
  }
  assert_eq(f0.reinterpret_as_uint(), 0x80000000U)
  assert_eq(d0.reinterpret_as_uint64(), 0x8000000000000000UL)
  assert_eq(f1.reinterpret_as_uint(), 0U)
  assert_eq(d1.reinterpret_as_uint64(), 0UL)

  // Writer budget enforces materialized weighted cells even when dictionary-compressed!
  let giant_repeated_list = Value::List(Array::make(200000, Value::Signed(1L)))
  let over_budget_encode = Ok(
    encode(
      single_column_message(List(Integer), [
        giant_repeated_list, giant_repeated_list, giant_repeated_list, giant_repeated_list,
      ]),
    ),
  ) catch {
    e => Err(e)
  }
  assert_true(over_budget_encode is Err(Limit(_)))
}

///|
test "SEND_DATA (9) and SEND_DATA_RESPONSE (14) wire round-trip and exact DuckDB v2.0.1 framing" {
  // Exact DuckDB v2.0.1 SEND_DATA_RESPONSE (14) with unset accept_budget
  let expected_resp = b"\x01\x00\x0e\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff"
  let resp_msg : Message = {
    connection: "",
    query: None,
    body: SendDataResponse(None),
  }
  let encoded_resp = encode(resp_msg)
  assert_eq(encoded_resp, expected_resp)
  assert_eq(decode(encoded_resp), resp_msg)

  // SEND_DATA_RESPONSE with explicit accept_budget
  let resp_budget : Message = {
    connection: "",
    query: None,
    body: SendDataResponse(Some(4096UL)),
  }
  assert_eq(decode(encode(resp_budget)), resp_budget)

  // SEND_DATA data batch with chunks
  let data_msg : Message = {
    connection: "conn-1",
    query: Some(9UL),
    body: SendData({
      stream_id: "stream-abc",
      types: [Integer, Varchar],
      chunks: [
        {
          rows: 2,
          columns: [
            [Signed(100L), Signed(200L)],
            [Text("hundred"), Text("two_hundred")],
          ],
        },
      ],
      total_batches: None,
      batch_index: Some(1UL),
    }),
  }
  assert_eq(decode(encode(data_msg)), data_msg)

  // SEND_DATA terminal batch (0 chunks, total_batches = Some(1UL), batch_index = None)
  let eof_msg : Message = {
    connection: "conn-1",
    query: Some(9UL),
    body: SendData({
      stream_id: "stream-abc",
      types: [],
      chunks: [],
      total_batches: Some(1UL),
      batch_index: None,
    }),
  }
  assert_eq(decode(encode(eof_msg)), eof_msg)

  // Missing chunk schema when chunks non-empty is Malformed
  let bad_send : Message = {
    connection: "conn-1",
    query: None,
    body: SendData({
      stream_id: "stream-abc",
      types: [],
      chunks: [{ rows: 1, columns: [[Signed(1L)]], }],
      total_batches: None,
      batch_index: Some(1UL),
    }),
  }
  let bad_res = Ok(encode(bad_send)) catch { e => Err(e) }
  assert_true(bad_res is Err(Malformed(_)))
}
