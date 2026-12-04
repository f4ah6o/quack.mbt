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
  // Real DuckDB v2.0.1 wire bytes for ENUM, LIST, STRUCT, and VARCHAR COLLATE NOCASE.
  let enum_msg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x68\x65\x00\x01\x64\x00\x06\xc8\x00\x02\xc9\x00\x02\x03\x73\x61\x64\x05\x68\x61\x70\x70\x79\xff\xff\xff\xff\x02\x00\x01\x13\x43\x41\x53\x54\x28\x27\x73\x61\x64\x27\x20\x41\x53\x20\x6d\x6f\x6f\x64\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x68\x65\x00\x01\x64\x00\x06\xc8\x00\x02\xc9\x00\x02\x03\x73\x61\x64\x05\x68\x61\x70\x70\x79\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x66\x00\x01\x00\xff\xff\xff\xff\xff\xff\x05\x00\x00\x13\xff\xff"
  let list_msg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\x02\x00\x01\x10\x6c\x69\x73\x74\x5f\x76\x61\x6c\x75\x65\x28\x31\x2c\x20\x32\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x65\x65\x00\x01\x64\x00\x04\xc8\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x68\x00\x02\x69\x00\x01\x64\x00\x00\x65\x00\x02\xff\xff\x6a\x00\x64\x00\x00\x66\x00\x08\x01\x00\x00\x00\x02\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x14\xff\xff"
  let struct_msg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x01\x00\x00\x01\x61\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\x02\x00\x01\x13\x73\x74\x72\x75\x63\x74\x5f\x70\x61\x63\x6b\x28\x61\x20\x3a\x3d\x20\x31\x29\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x64\x65\x00\x01\x64\x00\x05\xc8\x00\x01\x00\x00\x01\x61\x01\x00\x64\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x67\x00\x01\x64\x00\x00\x66\x00\x04\x01\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff\x05\x00\x00\x15\xff\xff"
  let collate_msg = b"\x01\x00\x04\x03\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\xff\xff\x01\x00\x01\x64\x00\x19\x65\x00\x01\x64\x00\x03\xc8\x00\x06\x4e\x4f\x43\x41\x53\x45\xff\xff\xff\xff\x02\x00\x01\x23\x43\x41\x53\x54\x28\x27\x61\x27\x20\x41\x53\x20\x56\x41\x52\x43\x48\x41\x52\x29\x20\x43\x4f\x4c\x4c\x41\x54\x45\x20\x4e\x4f\x43\x41\x53\x45\x04\x00\x01\x01\x2c\x01\x64\x00\x01\x65\x00\x01\x64\x00\x19\x65\x00\x01\x64\x00\x03\xc8\x00\x06\x4e\x4f\x43\x41\x53\x45\xff\xff\xff\xff\x66\x00\x01\x64\x00\x00\x6b\x00\x01\x6c\x00\x04\x01\x00\x00\x00\x6d\x00\x01\x61\xff\xff\xff\xff\xff\xff\x05\x00\x00\x16\xff\xff"
  let duckdb_unsupported : Array[(Bytes, String)] = [
    (enum_msg, "ENUM_TYPE_INFO"),
    (list_msg, "LIST_TYPE_INFO"),
    (struct_msg, "STRUCT_TYPE_INFO"),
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
    (4UL, "LIST_TYPE_INFO"),
    (5UL, "STRUCT_TYPE_INFO"),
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
