///|
test "typed SQL results, state, and disconnect over Quack bytes" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))
  assert_true(c.connected())
  let answer = @transport.exchange_memory(
    c,
    s,
    c.query("SELECT 42 AS answer"),
    1L,
  ).unwrap()
  @debug.assert_eq(answer.names, ["answer"])
  @debug.assert_eq(answer.types, [@codec.Integer])
  @debug.assert_eq(answer.chunks[0].columns, [[@codec.Signed(42L)]])
  let created = @transport.exchange_memory(
    c,
    s,
    c.query("CREATE TABLE items(id INTEGER, name VARCHAR)"),
    2L,
  )
  assert_true(created is Some(_))
  ignore(
    @transport.exchange_memory(
      c,
      s,
      c.query("INSERT INTO items VALUES (1, 'duck'), (2, NULL)"),
      3L,
    ),
  )
  let result = @transport.exchange_memory(
    c,
    s,
    c.query("SELECT * FROM items ORDER BY id"),
    4L,
  ).unwrap()
  @debug.assert_eq(result.types, [@codec.Integer, @codec.Varchar])
  @debug.assert_eq(result.chunks[0].columns, [
    [@codec.Signed(1L), @codec.Signed(2L)],
    [@codec.Text("duck"), @codec.Null],
  ])
  ignore(@transport.exchange_memory(c, s, c.disconnect(), 5L))
  assert_false(c.connected())
  assert_eq(s.session_count(), 0)
}

///|
test "failed auth and expired session" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  let rejected = Ok(@transport.exchange_memory(c, s, c.connect("wrong"), 0L)) catch {
    e => Err(e)
  }
  assert_true(rejected is Err(@client.Remote(_)))
  assert_eq(s.session_count(), 0)
  ignore(
    @transport.exchange_memory(c, s, c.connect("secret", heartbeat=1UL), 0L),
  )
  let expired = Ok(
    @transport.exchange_memory(c, s, c.query("SELECT 42"), 1000L),
  ) catch {
    e => Err(e)
  }
  assert_true(expired is Err(@client.Remote(_)))
  assert_eq(s.session_count(), 0)
}

///|
test "fetch a deferred result, retry a batch, then consume the terminal count" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))
  let first = @transport.exchange_memory(
    c,
    s,
    c.query("SELECT i FROM range(4100) AS t(i)", inline_rows=Some(0UL)),
    1L,
  ).unwrap()
  assert_true(first.more)
  assert_true(first.chunks.is_empty())
  let request = c.fetch()
  let one = s.exchange(request, 2L)
  assert_eq(s.exchange(request, 3L), one)
  let mut result = c.receive(one).unwrap()
  let mut expected = 0L
  while true {
    for chunk in result.chunks {
      for value in chunk.columns[0] {
        @debug.assert_eq(value, @codec.Signed(expected))
        expected += 1L
      }
    }
    if !result.more {
      break
    }
    result = @transport.exchange_memory(c, s, c.fetch(), 4L).unwrap()
  }
  assert_eq(expected, 4100L)
  ignore(@transport.exchange_memory(c, s, c.disconnect(), 5L))
  assert_eq(s.session_count(), 0)
}

///|
test "cancel releases a deferred result and keeps the connection usable" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))
  ignore(
    @transport.exchange_memory(
      c,
      s,
      c.query("SELECT 42", inline_rows=Some(0UL)),
      1L,
    ),
  )
  ignore(@transport.exchange_memory(c, s, c.cancel(), 2L))
  let result = @transport.exchange_memory(c, s, c.query("SELECT 43"), 3L).unwrap()
  @debug.assert_eq(result.chunks[0].columns, [[@codec.Signed(43L)]])
}

///|
fn raw_exchange(
  server : @server.Server,
  connection : String,
  body : @codec.Body,
  now_ms : Int64,
  query~ : UInt64? = None,
) -> @codec.Body raise {
  let req = @codec.encode({ connection, query, body, })
  @codec.decode(server.exchange(req, now_ms)).body
}

///|
fn assert_int_range(
  chunks : Array[@codec.Chunk],
  start : Int64,
  end : Int64,
) -> Unit raise {
  let mut expected = start
  for chunk in chunks {
    for value in chunk.columns[0] {
      @debug.assert_eq(value, @codec.Signed(expected))
      expected += 1L
    }
  }
  assert_eq(expected, end)
}

///|
test "pipelined out-of-order fetch, stale ack, huge ack, and past-end terminal" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))
  let initial = @transport.exchange_memory(
    c,
    s,
    c.query("SELECT i FROM range(6500) AS t(i)", inline_rows=Some(0UL)),
    1L,
  ).unwrap()
  assert_true(initial.more)
  assert_true(initial.chunks.is_empty())
  // Pipelined out-of-order: batch 2 before batch 1.
  let b2 = @transport.exchange_memory(c, s, c.fetch_batch(2UL, 0UL), 2L).unwrap()
  assert_int_range(b2.chunks, 2048L, 4096L)
  let b1 = @transport.exchange_memory(c, s, c.fetch_batch(1UL, 0UL), 3L).unwrap()
  assert_int_range(b1.chunks, 0L, 2048L)
  // Batch 3 acknowledges 1..2; batch 4 arrives with stale ack=0.
  let b3 = @transport.exchange_memory(c, s, c.fetch_batch(3UL, 2UL), 4L).unwrap()
  assert_int_range(b3.chunks, 4096L, 6144L)
  let b4 = @transport.exchange_memory(c, s, c.fetch_batch(4UL, 0UL), 5L).unwrap()
  assert_int_range(b4.chunks, 6144L, 6500L)
  // Past-end total+1 and total+2 both return terminal total=4.
  let qid : @codec.QueryId = { upper: 0L, lower: 1UL, }
  @debug.assert_eq(
    raw_exchange(s, "local-session", Fetch(qid, 5UL, 0UL), 6L),
    @codec.Fetched({ types: [], chunks: [], index: None, total: Some(4UL), }),
  )
  @debug.assert_eq(
    raw_exchange(s, "local-session", Fetch(qid, 6UL, 0UL), 7L),
    @codec.Fetched({ types: [], chunks: [], index: None, total: Some(4UL), }),
  )
  // Batch index 0 is rejected.
  let zero_index = raw_exchange(s, "local-session", Fetch(qid, 0UL, 0UL), 8L)
  assert_true(
    zero_index
    is @codec.Error(
      {
        kind: "Invalid Input",
        message: "FETCH_REQUEST is missing its batch index",
        ..
      },
    ),
  )
  // Client accepts terminal on total+2 after receiving all batches.
  let terminal = @transport.exchange_memory(c, s, c.fetch_batch(6UL, 4UL), 9L).unwrap()
  assert_false(terminal.more)
  assert_true(terminal.chunks.is_empty())
  // Huge ack and huge index never overflow Int32.
  @debug.assert_eq(
    raw_exchange(
      s,
      "local-session",
      Fetch(qid, 0xffffffffffffffffUL, 0xffffffffffffffffUL),
      10L,
    ),
    @codec.Fetched({ types: [], chunks: [], index: None, total: Some(4UL), }),
  )
}

///|
test "pre-ACK retry succeeds and post-ACK retry returns error" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))
  ignore(
    @transport.exchange_memory(
      c,
      s,
      c.query("SELECT i FROM range(4100) AS t(i)", inline_rows=Some(0UL)),
      1L,
    ),
  )
  let first = @transport.exchange_memory(c, s, c.fetch_batch(1UL, 0UL), 2L).unwrap()
  let retry = @transport.exchange_memory(c, s, c.fetch_batch(1UL, 0UL), 3L).unwrap()
  @debug.assert_eq(first.chunks, retry.chunks)
  // Acknowledge batch 1 while fetching batch 2.
  let second = @transport.exchange_memory(c, s, c.fetch_batch(2UL, 1UL), 4L).unwrap()
  assert_int_range(second.chunks, 2048L, 4096L)
  // Retrying acknowledged batch 1 must fail.
  let post_ack = Ok(
    @transport.exchange_memory(c, s, c.fetch_batch(1UL, 0UL), 5L),
  ) catch {
    e => Err(e)
  }
  guard post_ack is Err(@client.Remote(err)) else {
    fail("expected remote error for post-ACK retry")
  }
  assert_eq(err.kind, "Invalid Input")
  assert_eq(err.message, "Result batch has already been acknowledged")
}

///|
test "cancel exact, wildcard, idempotent, mismatch, post-cancel interrupt, and reuse" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))
  let wildcard : @codec.QueryId = { upper: 0L, lower: 0UL, }
  let wrong_id : @codec.QueryId = { upper: 0L, lower: 999UL, }
  // Wildcard on idle connection succeeds; wrong UUID fails.
  @debug.assert_eq(
    raw_exchange(s, "local-session", Cancel(wildcard), 1L),
    @codec.Success,
  )
  let idle_wrong = raw_exchange(s, "local-session", Cancel(wrong_id), 2L)
  assert_true(
    idle_wrong
    is @codec.Error(
      {
        kind: "Invalid Input",
        message: "Attempted to cancel a different query",
        ..
      },
    ),
  )
  // Start a multi-chunk query (sequence=1).
  let q1 = @transport.exchange_memory(
    c,
    s,
    c.query("SELECT i FROM range(5000) AS t(i)", inline_rows=Some(1UL)),
    3L,
  ).unwrap()
  assert_true(q1.more)
  assert_int_range(q1.chunks, 0L, 2048L)
  // Wrong UUID cancel is rejected and leaves active stream intact.
  let wrong_cancel = raw_exchange(s, "local-session", Cancel(wrong_id), 4L)
  assert_true(
    wrong_cancel
    is @codec.Error(
      {
        kind: "Invalid Input",
        message: "Attempted to cancel a different query",
        ..
      },
    ),
  )
  let b1 = @transport.exchange_memory(c, s, c.fetch(), 5L).unwrap()
  assert_int_range(b1.chunks, 2048L, 4096L)
  // Exact UUID cancel succeeds and clears client cursor.
  ignore(@transport.exchange_memory(c, s, c.cancel(), 6L))
  let local_after = Ok(c.fetch()) catch { e => Err(e) }
  assert_true(local_after is Err(@client.State(_)))
  // Idempotent repeat cancel of the same UUID succeeds.
  let q1_id : @codec.QueryId = { upper: 0L, lower: 1UL, }
  @debug.assert_eq(
    raw_exchange(s, "local-session", Cancel(q1_id), 7L),
    @codec.Success,
  )
  // Post-cancel Fetch returns Interrupt error.
  let after_cancel_fetch = raw_exchange(
    s,
    "local-session",
    Fetch(q1_id, 2UL, 1UL),
    8L,
  )
  assert_true(
    after_cancel_fetch
    is @codec.Error(
      { kind: "INTERRUPT", message: "Interrupted: query was cancelled", .. },
    ),
  )
  // Reuse same connection, cancel via wildcard, verify Client::fetch sees INTERRUPT.
  ignore(
    @transport.exchange_memory(
      c,
      s,
      c.query("SELECT i FROM range(4100) AS t(i)", inline_rows=Some(0UL)),
      9L,
    ),
  )
  @debug.assert_eq(
    raw_exchange(s, "local-session", Cancel(wildcard), 10L),
    @codec.Success,
  )
  let client_interrupt = Ok(@transport.exchange_memory(c, s, c.fetch(), 11L)) catch {
    e => Err(e)
  }
  guard client_interrupt is Err(@client.Remote(err)) else {
    fail("expected INTERRUPT error on post-cancel fetch")
  }
  assert_eq(err.kind, "INTERRUPT")
  // Connection remains reusable after cancelled fetch.
  let followup = @transport.exchange_memory(c, s, c.query("SELECT 43"), 12L).unwrap()
  @debug.assert_eq(followup.chunks[0].columns, [[@codec.Signed(43L)]])
}

///|
test "repeated client_query_id on Prepare, inline_rows boundary overshoot, and Ack" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))
  // Repeated client_query_id (query=Some(1UL)) is allowed across Prepares.
  let p1 = raw_exchange(
    s,
    "local-session",
    Prepare("SELECT 1", { upper: 0L, lower: 10UL, }, None),
    1L,
    query=Some(1UL),
  )
  let p2 = raw_exchange(
    s,
    "local-session",
    Prepare("SELECT 2", { upper: 0L, lower: 11UL, }, None),
    2L,
    query=Some(1UL),
  )
  assert_true(p1 is @codec.Prepared(_, _))
  assert_true(p2 is @codec.Prepared(_, _))
  // inline_rows=Some(2500UL) drains 2 chunks (4096 rows) before stopping.
  let initial = @transport.exchange_memory(
    c,
    s,
    c.query("SELECT i FROM range(5000) AS t(i)", inline_rows=Some(2500UL)),
    3L,
  ).unwrap()
  assert_eq(initial.chunks.length(), 2)
  assert_true(initial.more)
  assert_int_range(initial.chunks, 0L, 4096L)
  let rest = @transport.exchange_memory(c, s, c.fetch(), 4L).unwrap()
  assert_int_range(rest.chunks, 4096L, 5000L)
  let terminal = @transport.exchange_memory(c, s, c.fetch(), 5L).unwrap()
  assert_false(terminal.more)
  // Explicit Ack returns Success for both nonzero and zero QueryId.
  assert_true(
    @transport.exchange_memory(c, s, c.ack({ upper: 0L, lower: 1UL, }), 6L)
    is None,
  )
  assert_true(
    @transport.exchange_memory(c, s, c.ack({ upper: 0L, lower: 0UL, }), 7L)
    is None,
  )
}

///|
test "out-of-order fetch_batch preserves contiguous ack frontier and rejects skipped terminal completion" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))
  // 4100 rows with inline_rows=0 produces 3 batches (2048 + 2048 + 4).
  ignore(
    @transport.exchange_memory(
      c,
      s,
      c.query("SELECT i FROM range(4100) AS t(i)", inline_rows=Some(0UL)),
      1L,
    ),
  )
  // Fetch batch 2 first (skipping batch 1).
  let b2 = @transport.exchange_memory(c, s, c.fetch_batch(2UL, 0UL), 2L).unwrap()
  assert_int_range(b2.chunks, 2048L, 4096L)
  // Sequential fetch() must ask for missing batch 1 with ack=0 (not ack batch 1 away).
  let b1 = @transport.exchange_memory(c, s, c.fetch(), 3L).unwrap()
  assert_int_range(b1.chunks, 0L, 2048L)
  // Now sequential fetch() skips already-received batch 2 and asks for batch 3 with ack=2.
  let b3 = @transport.exchange_memory(c, s, c.fetch(), 4L).unwrap()
  assert_int_range(b3.chunks, 4096L, 4100L)
  let terminal = @transport.exchange_memory(c, s, c.fetch(), 5L).unwrap()
  assert_false(terminal.more)

  // Now verify terminal completion fails if batch 1 was genuinely skipped.
  ignore(
    @transport.exchange_memory(
      c,
      s,
      c.query("SELECT i FROM range(4000) AS t(i)", inline_rows=Some(0UL)),
      6L,
    ),
  )
  let skip_b2 = @transport.exchange_memory(c, s, c.fetch_batch(2UL, 0UL), 7L).unwrap()
  assert_int_range(skip_b2.chunks, 2048L, 4000L)
  let premature = Ok(
    @transport.exchange_memory(c, s, c.fetch_batch(3UL, 0UL), 8L),
  ) catch {
    e => Err(e)
  }
  assert_true(premature is Err(@client.State("invalid terminal batch count")))
}

///|
test "DECIMAL(16/32/64/128), INTERVAL, and SQLNULL SQL execution over Quack bytes" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))
  let sqlnull = @transport.exchange_memory(
    c,
    s,
    c.query("SELECT NULL AS n"),
    1L,
  ).unwrap()
  @debug.assert_eq(sqlnull.types, [@codec.SqlNull])
  @debug.assert_eq(sqlnull.chunks[0].columns, [[@codec.Null]])
  let sqlnull_multi = @transport.exchange_memory(
    c,
    s,
    c.query("SELECT x FROM (VALUES (NULL), (NULL), (NULL)) t(x)"),
    2L,
  ).unwrap()
  @debug.assert_eq(sqlnull_multi.types, [@codec.SqlNull])
  @debug.assert_eq(sqlnull_multi.chunks[0].columns, [
    [@codec.Null, @codec.Null, @codec.Null],
  ])
  let scalars = @transport.exchange_memory(
    c,
    s,
    c.query(
      "SELECT '12.34'::DECIMAL(4, 2) AS d16, '12345.6789'::DECIMAL(9, 4) AS d32, '123456789012.345678'::DECIMAL(18, 6) AS d64, '12345678901234567890123456789012345678'::DECIMAL(38, 0) AS d128, '-12345678901234567890.123456789012345678'::DECIMAL(38, 18) AS d128_neg, INTERVAL '1 year 2 months 3 days 04:05:06.789012' AS iv_pos, INTERVAL '-1 year -2 days -00:00:00.5' AS iv_neg, INTERVAL '0 seconds' AS iv_zero",
    ),
    3L,
  ).unwrap()
  @debug.assert_eq(scalars.types, [
    @codec.Decimal(4, 2),
    @codec.Decimal(9, 4),
    @codec.Decimal(18, 6),
    @codec.Decimal(38, 0),
    @codec.Decimal(38, 18),
    @codec.Interval,
    @codec.Interval,
    @codec.Interval,
  ])
  @debug.assert_eq(scalars.chunks[0].columns, [
    [@codec.Decimal(0L, 1234UL)],
    [@codec.Decimal(0L, 123456789UL)],
    [@codec.Decimal(0L, 123456789012345678UL)],
    [@codec.Decimal(669260594276348691L, 14143994781733811022UL)],
    [@codec.Decimal(-669260594276348692L, 4302749291975740594UL)],
    [@codec.Interval(14, 3, 14706789012L)],
    [@codec.Interval(-12, -2, -500000L)],
    [@codec.Interval(0, 0, 0L)],
  ])
  ignore(
    @transport.exchange_memory(
      c,
      s,
      c.query(
        "CREATE TABLE scalar_rows(id INTEGER, amount DECIMAL(4, 2), span INTERVAL)",
      ),
      4L,
    ),
  )
  ignore(
    @transport.exchange_memory(
      c,
      s,
      c.query(
        "INSERT INTO scalar_rows VALUES (1, '12.34', INTERVAL '1 day'), (2, NULL, NULL), (3, '-4.56', INTERVAL '-2 hours')",
      ),
      5L,
    ),
  )
  let rows = @transport.exchange_memory(
    c,
    s,
    c.query("SELECT amount, span FROM scalar_rows ORDER BY id"),
    6L,
  ).unwrap()
  @debug.assert_eq(rows.types, [@codec.Decimal(4, 2), @codec.Interval])
  @debug.assert_eq(rows.chunks[0].columns, [
    [
      @codec.Decimal(0L, 1234UL),
      @codec.Null,
      @codec.Decimal(-1L, (-456L).reinterpret_as_uint64()),
    ],
    [
      @codec.Interval(0, 1, 0L),
      @codec.Null,
      @codec.Interval(0, 0, -7200000000L),
    ],
  ])
  let empty = @transport.exchange_memory(
    c,
    s,
    c.query("SELECT amount, span, NULL AS n FROM scalar_rows WHERE false"),
    7L,
  ).unwrap()
  @debug.assert_eq(empty.types, [
    @codec.Decimal(4, 2),
    @codec.Interval,
    @codec.SqlNull,
  ])
  assert_true(empty.chunks.is_empty())
  // Deferred FETCH over DECIMAL, INTERVAL, and SQLNULL.
  let deferred = @transport.exchange_memory(
    c,
    s,
    c.query(
      "SELECT i::DECIMAL(9, 2) AS d, INTERVAL '1 day' AS iv, NULL AS n FROM range(2050) AS t(i)",
      inline_rows=Some(0UL),
    ),
    8L,
  ).unwrap()
  assert_true(deferred.more)
  let b1 = @transport.exchange_memory(c, s, c.fetch(), 9L).unwrap()
  assert_eq(b1.chunks[0].rows, 2048)
  let b2 = @transport.exchange_memory(c, s, c.fetch(), 10L).unwrap()
  assert_eq(b2.chunks[0].rows, 2)
  @debug.assert_eq(b2.chunks[0].columns[0], [
    @codec.Decimal(0L, 204800UL),
    @codec.Decimal(0L, 204900UL),
  ])
  @debug.assert_eq(b2.chunks[0].columns[1], [
    @codec.Interval(0, 1, 0L),
    @codec.Interval(0, 1, 0L),
  ])
  @debug.assert_eq(b2.chunks[0].columns[2], [@codec.Null, @codec.Null])
  let term = @transport.exchange_memory(c, s, c.fetch(), 11L).unwrap()
  assert_false(term.more)
  ignore(@transport.exchange_memory(c, s, c.disconnect(), 12L))
}

///|
test "LIST, STRUCT, and MAP SQL execution, DDL, deferred FETCH, and refusals over Quack bytes" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))
  let nested = @transport.exchange_memory(
    c,
    s,
    c.query(
      "SELECT [1, NULL, 2] AS lst, [] AS empty_lst, {'a': 1, 'b': NULL::VARCHAR} AS st, MAP(['a'], [1]) AS mp1, MAP([], []) AS empty_mp, [{'a': MAP(['k'], [INTERVAL '1 day']), 'd': 12.34::DECIMAL(4, 2)}] AS deep",
    ),
    1L,
  ).unwrap()
  @debug.assert_eq(nested.types, [
    @codec.List(@codec.Integer),
    @codec.List(@codec.SqlNull),
    @codec.Struct([("a", @codec.Integer), ("b", @codec.Varchar)]),
    @codec.Map(@codec.Varchar, @codec.Integer),
    @codec.Map(@codec.SqlNull, @codec.SqlNull),
    @codec.List(
      @codec.Struct([
        ("a", @codec.Map(@codec.Varchar, @codec.Interval)),
        ("d", @codec.Decimal(4, 2)),
      ]),
    ),
  ])
  @debug.assert_eq(nested.chunks[0].columns, [
    [@codec.List([@codec.Signed(1L), @codec.Null, @codec.Signed(2L)])],
    [@codec.List([])],
    [@codec.Struct([@codec.Signed(1L), @codec.Null])],
    [@codec.Map([(@codec.Text("a"), @codec.Signed(1L))])],
    [@codec.Map([])],
    [
      @codec.List([
        @codec.Struct([
          @codec.Map([(@codec.Text("k"), @codec.Interval(0, 1, 0L))]),
          @codec.Decimal(0L, 1234UL),
        ]),
      ]),
    ],
  ])
  let values = @transport.exchange_memory(
    c,
    s,
    c.query(
      "SELECT lst, st, mp FROM (VALUES ([1, 2], {'a': 1, 'b': 'x'}, MAP(['a'], [1])), (NULL::INTEGER[], NULL::STRUCT(a INTEGER, b VARCHAR), NULL::MAP(VARCHAR, INTEGER)), ([], {'a': NULL, 'b': 'y'}, MAP([], [])), ([NULL, 3], {'a': 4, 'b': NULL}, MAP(['b', 'c'], [NULL, 2]))) AS t(lst, st, mp)",
    ),
    2L,
  ).unwrap()
  @debug.assert_eq(values.chunks[0].columns, [
    [
      @codec.List([@codec.Signed(1L), @codec.Signed(2L)]),
      @codec.Null,
      @codec.List([]),
      @codec.List([@codec.Null, @codec.Signed(3L)]),
    ],
    [
      @codec.Struct([@codec.Signed(1L), @codec.Text("x")]),
      @codec.Null,
      @codec.Struct([@codec.Null, @codec.Text("y")]),
      @codec.Struct([@codec.Signed(4L), @codec.Null]),
    ],
    [
      @codec.Map([(@codec.Text("a"), @codec.Signed(1L))]),
      @codec.Null,
      @codec.Map([]),
      @codec.Map([
        (@codec.Text("b"), @codec.Null),
        (@codec.Text("c"), @codec.Signed(2L)),
      ]),
    ],
  ])
  ignore(
    @transport.exchange_memory(
      c,
      s,
      c.query(
        "CREATE TABLE nested_rows(id INTEGER, lst INTEGER[], st STRUCT(x INTEGER, y VARCHAR), mp MAP(VARCHAR, INTEGER))",
      ),
      3L,
    ),
  )
  ignore(
    @transport.exchange_memory(
      c,
      s,
      c.query(
        "INSERT INTO nested_rows VALUES (1, [10, NULL], {'x': 2, 'y': 'hi'}, MAP(['a'], [1])), (2, [], NULL, MAP([], []))",
      ),
      4L,
    ),
  )
  let stored = @transport.exchange_memory(
    c,
    s,
    c.query("SELECT lst, st, mp FROM nested_rows ORDER BY id"),
    5L,
  ).unwrap()
  @debug.assert_eq(stored.chunks[0].columns, [
    [@codec.List([@codec.Signed(10L), @codec.Null]), @codec.List([])],
    [@codec.Struct([@codec.Signed(2L), @codec.Text("hi")]), @codec.Null],
    [@codec.Map([(@codec.Text("a"), @codec.Signed(1L))]), @codec.Map([])],
  ])
  let empty = @transport.exchange_memory(
    c,
    s,
    c.query("SELECT lst, st, mp FROM nested_rows WHERE false"),
    6L,
  ).unwrap()
  @debug.assert_eq(empty.types, [
    @codec.List(@codec.Integer),
    @codec.Struct([("x", @codec.Integer), ("y", @codec.Varchar)]),
    @codec.Map(@codec.Varchar, @codec.Integer),
  ])
  assert_true(empty.chunks.is_empty())
  // Deferred FETCH over LIST, STRUCT, and MAP.
  let deferred = @transport.exchange_memory(
    c,
    s,
    c.query(
      "SELECT [i::INTEGER, (i + 1)::INTEGER] AS lst, {'k': i::INTEGER} AS st, MAP([i::INTEGER], [i::VARCHAR]) AS mp FROM range(2050) AS t(i)",
      inline_rows=Some(0UL),
    ),
    7L,
  ).unwrap()
  assert_true(deferred.more)
  let b1 = @transport.exchange_memory(c, s, c.fetch(), 8L).unwrap()
  assert_eq(b1.chunks[0].rows, 2048)
  let b2 = @transport.exchange_memory(c, s, c.fetch(), 9L).unwrap()
  assert_eq(b2.chunks[0].rows, 2)
  @debug.assert_eq(b2.chunks[0].columns[0], [
    @codec.List([@codec.Signed(2048L), @codec.Signed(2049L)]),
    @codec.List([@codec.Signed(2049L), @codec.Signed(2050L)]),
  ])
  @debug.assert_eq(b2.chunks[0].columns[1], [
    @codec.Struct([@codec.Signed(2048L)]),
    @codec.Struct([@codec.Signed(2049L)]),
  ])
  @debug.assert_eq(b2.chunks[0].columns[2], [
    @codec.Map([(@codec.Signed(2048L), @codec.Text("2048"))]),
    @codec.Map([(@codec.Signed(2049L), @codec.Text("2049"))]),
  ])
  let term = @transport.exchange_memory(c, s, c.fetch(), 10L).unwrap()
  assert_false(term.more)
  // Unsupported / invalid nested SQL queries return Remote error and keep connection usable.
  for
    bad_sql in [
      "SELECT ROW(1, 2)", "SELECT [1, 2]::INTEGER[2]", "SELECT struct_pack()", "SELECT MAP(['a', NULL], [1, 2])",
    ] {
    let err = Ok(@transport.exchange_memory(c, s, c.query(bad_sql), 11L)) catch {
      e => Err(e)
    }
    assert_true(err is Err(@client.Remote(_)))
  }
  let ok_after = @transport.exchange_memory(c, s, c.query("SELECT 42"), 12L).unwrap()
  @debug.assert_eq(ok_after.chunks[0].columns, [[@codec.Signed(42L)]])
  ignore(@transport.exchange_memory(c, s, c.disconnect(), 13L))
}

///|
test "SEQUENCE_VECTOR and DICTIONARY_VECTOR SQL execution and deferred FETCH over Quack bytes" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))

  // Inline SQL queries exercising signed integer sequences and low-cardinality dictionaries (scalar + nested).
  let seq_res = @transport.exchange_memory(
    c,
    s,
    c.query(
      "SELECT (i - 5)::TINYINT AS t, (100 - i * 3)::SMALLINT AS s, (i * 10)::INTEGER AS n, i::BIGINT AS b FROM range(10) AS r(i)",
    ),
    1L,
  ).unwrap()
  @debug.assert_eq(seq_res.types, [
    @codec.TinyInt,
    @codec.SmallInt,
    @codec.Integer,
    @codec.BigInt,
  ])
  assert_eq(seq_res.chunks[0].rows, 10)
  @debug.assert_eq(seq_res.chunks[0].columns[0][0], @codec.Signed(-5L))
  @debug.assert_eq(seq_res.chunks[0].columns[0][9], @codec.Signed(4L))
  @debug.assert_eq(seq_res.chunks[0].columns[1][0], @codec.Signed(100L))
  @debug.assert_eq(seq_res.chunks[0].columns[1][9], @codec.Signed(73L))
  @debug.assert_eq(seq_res.chunks[0].columns[2][0], @codec.Signed(0L))
  @debug.assert_eq(seq_res.chunks[0].columns[2][9], @codec.Signed(90L))
  @debug.assert_eq(seq_res.chunks[0].columns[3][0], @codec.Signed(0L))
  @debug.assert_eq(seq_res.chunks[0].columns[3][9], @codec.Signed(9L))

  let dict_res = @transport.exchange_memory(
    c,
    s,
    c.query(
      "SELECT CASE WHEN i % 3 = 0 THEN NULL WHEN i % 3 = 1 THEN 'alpha' ELSE 'beta' END AS txt, CASE WHEN i % 2 = 0 THEN 12.34::DECIMAL(4, 2) ELSE (-5.67)::DECIMAL(4, 2) END AS dec, CASE WHEN i % 2 = 0 THEN [1, 2] ELSE [3] END AS lst, CASE WHEN i % 2 = 0 THEN {'k': 'v'} ELSE NULL::STRUCT(k VARCHAR) END AS st, CASE WHEN i % 2 = 0 THEN MAP(['k'], [1]) ELSE NULL::MAP(VARCHAR, INTEGER) END AS mp FROM range(12) AS r(i)",
    ),
    2L,
  ).unwrap()
  assert_eq(dict_res.chunks[0].rows, 12)
  @debug.assert_eq(dict_res.chunks[0].columns[0][0], @codec.Null)
  @debug.assert_eq(dict_res.chunks[0].columns[0][1], @codec.Text("alpha"))
  @debug.assert_eq(dict_res.chunks[0].columns[0][2], @codec.Text("beta"))
  @debug.assert_eq(
    dict_res.chunks[0].columns[1][11],
    @codec.Decimal(-1L, (-567L).reinterpret_as_uint64()),
  )
  @debug.assert_eq(
    dict_res.chunks[0].columns[2][10],
    @codec.List([@codec.Signed(1L), @codec.Signed(2L)]),
  )
  @debug.assert_eq(
    dict_res.chunks[0].columns[2][11],
    @codec.List([@codec.Signed(3L)]),
  )
  @debug.assert_eq(
    dict_res.chunks[0].columns[3][10],
    @codec.Struct([@codec.Text("v")]),
  )
  @debug.assert_eq(dict_res.chunks[0].columns[3][11], @codec.Null)
  @debug.assert_eq(
    dict_res.chunks[0].columns[4][10],
    @codec.Map([(@codec.Text("k"), @codec.Signed(1L))]),
  )
  @debug.assert_eq(dict_res.chunks[0].columns[4][11], @codec.Null)

  // Deferred FETCH across 2050 rows with sequence + dictionary columns.
  let deferred = @transport.exchange_memory(
    c,
    s,
    c.query(
      "SELECT i AS seq_col, CASE WHEN i % 2 = 0 THEN 'even' ELSE 'odd' END AS dict_col, CASE WHEN i % 2 = 0 THEN [10, 20] ELSE [30] END AS dict_lst FROM range(2050) AS r(i)",
      inline_rows=Some(0UL),
    ),
    3L,
  ).unwrap()
  assert_true(deferred.more)
  let b1 = @transport.exchange_memory(c, s, c.fetch(), 4L).unwrap()
  assert_eq(b1.chunks[0].rows, 2048)
  @debug.assert_eq(b1.chunks[0].columns[0][2047], @codec.Signed(2047L))
  @debug.assert_eq(b1.chunks[0].columns[1][2047], @codec.Text("odd"))
  @debug.assert_eq(
    b1.chunks[0].columns[2][2047],
    @codec.List([@codec.Signed(30L)]),
  )
  let b2 = @transport.exchange_memory(c, s, c.fetch(), 5L).unwrap()
  assert_eq(b2.chunks[0].rows, 2)
  @debug.assert_eq(b2.chunks[0].columns[0], [
    @codec.Signed(2048L),
    @codec.Signed(2049L),
  ])
  @debug.assert_eq(b2.chunks[0].columns[1], [
    @codec.Text("even"),
    @codec.Text("odd"),
  ])
  @debug.assert_eq(b2.chunks[0].columns[2], [
    @codec.List([@codec.Signed(10L), @codec.Signed(20L)]),
    @codec.List([@codec.Signed(30L)]),
  ])
  let term = @transport.exchange_memory(c, s, c.fetch(), 6L).unwrap()
  assert_false(term.more)
  ignore(@transport.exchange_memory(c, s, c.disconnect(), 7L))
}

///|
test "steppable PREPARE interrupted mid-execution by matching and wildcard CANCEL" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))

  let req1 = c.query(
    "SELECT i FROM range(20000) AS t(i)",
    inline_rows=Some(10000UL),
  )
  let job1 = s.start_exchange(req1, 1L)
  assert_true(job1.step(2L) is @server.Yield)
  assert_false(job1.is_cancelled())

  // Wrong-UUID CANCEL leaves the active steppable PREPARE untouched.
  let wrong_cancel = raw_exchange(
    s,
    "local-session",
    Cancel({ upper: 0L, lower: 999UL, }),
    3L,
  )
  assert_true(
    wrong_cancel
    is @codec.Error(
      {
        kind: "Invalid Input",
        message: "Attempted to cancel a different query",
        ..
      },
    ),
  )
  assert_false(job1.is_cancelled())
  assert_eq(s.stats().cancelled_queries, 0L)
  assert_true(job1.step(4L) is @server.Yield)

  // Out-of-band matching CANCEL interrupts the in-flight PREPARE without mutating client.pending.
  let cancel_bytes = c.encode_cancel_active()
  @debug.assert_eq(
    @codec.decode(s.exchange(cancel_bytes, 5L)).body,
    @codec.Success,
  )
  assert_true(job1.is_cancelled())
  assert_eq(s.stats().cancelled_queries, 1L)

  guard job1.step(6L) is @server.Done(err_bytes) else {
    fail("expected Done(INTERRUPT) after matching CANCEL")
  }
  // Subsequent step() calls are idempotent.
  guard job1.step(7L) is @server.Done(err_bytes_repeat) else {
    fail("expected idempotent Done after cancellation")
  }
  assert_eq(err_bytes_repeat, err_bytes)

  let res1 = Ok(c.receive(err_bytes)) catch { e => Err(e) }
  guard res1 is Err(@client.Remote(err1)) else {
    fail("expected Remote(INTERRUPT) for cancelled PREPARE")
  }
  assert_eq(err1.kind, "INTERRUPT")
  assert_true(c.connected())
  assert_eq(s.stats().buffered_bytes, 0)
  assert_eq(s.stats().active_streams, 0)

  let ok1 = @transport.exchange_memory(c, s, c.query("SELECT 43"), 8L).unwrap()
  @debug.assert_eq(ok1.chunks[0].columns, [[@codec.Signed(43L)]])

  // Wildcard CANCEL({0,0}) also interrupts steppable PREPARE mid-execution.
  let req2 = c.query(
    "SELECT i FROM range(20000) AS t(i)",
    inline_rows=Some(10000UL),
  )
  let job2 = s.start_exchange(req2, 10L)
  assert_true(job2.step(11L) is @server.Yield)
  @debug.assert_eq(
    raw_exchange(s, "local-session", Cancel({ upper: 0L, lower: 0UL, }), 12L),
    @codec.Success,
  )
  assert_true(job2.is_cancelled())
  assert_eq(s.stats().cancelled_queries, 2L)
  guard job2.step(13L) is @server.Done(err2_bytes) else {
    fail("expected Done(INTERRUPT) after wildcard CANCEL")
  }
  let res2 = Ok(c.receive(err2_bytes)) catch { e => Err(e) }
  guard res2 is Err(@client.Remote(err2)) else {
    fail("expected Remote(INTERRUPT) after wildcard CANCEL")
  }
  assert_eq(err2.kind, "INTERRUPT")
  assert_eq(s.stats().buffered_bytes, 0)

  let ok2 = @transport.exchange_memory(c, s, c.query("SELECT 44"), 14L).unwrap()
  @debug.assert_eq(ok2.chunks[0].columns, [[@codec.Signed(44L)]])
}

///|
test "bounded large stream drains range(150000) with peak_retained_batches <= 2" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))

  let initial = @transport.exchange_memory(
    c,
    s,
    c.query("SELECT i FROM range(150000) AS t(i)", inline_rows=Some(0UL)),
    1L,
  ).unwrap()
  assert_true(initial.more)
  assert_true(initial.chunks.is_empty())

  let mut next_expected = 0L
  let mut batches = 0
  let mut more = initial.more
  let mut now = 2L
  while more {
    let batch = @transport.exchange_memory(c, s, c.fetch(), now).unwrap()
    now += 1L
    if !batch.chunks.is_empty() {
      batches += 1
      for chunk in batch.chunks {
        for value in chunk.columns[0] {
          @debug.assert_eq(value, @codec.Signed(next_expected))
          next_expected += 1L
        }
      }
    }
    more = batch.more
  }
  assert_eq(batches, 74)
  assert_eq(next_expected, 150000L)
  assert_true(s.stats().peak_retained_batches <= 2)
  assert_eq(s.stats().retained_batches, 0)
  assert_eq(s.stats().buffered_bytes, 0)

  ignore(
    @transport.exchange_memory(c, s, c.ack({ upper: 0L, lower: 1UL, }), now),
  )
  assert_eq(s.stats().active_streams, 0)
  assert_eq(s.stats().buffered_bytes, 0)
}

///|
test "backpressure limits and recovery across batch, stream byte, and server byte limits" {
  // 1. max_retained_batches = 3 backpressure and recovery with ack=3.
  let limits_batches : @server.ServerLimits = {
    ..@server.ServerLimits::default(),
    max_retained_batches: 3,
  }
  let c = @client.Client::new()
  let s = @server.Server::new(
    "secret",
    () => "local-session",
    limits=limits_batches,
  )
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))
  let init = @transport.exchange_memory(
    c,
    s,
    c.query("SELECT i FROM range(10000) AS t(i)", inline_rows=Some(0UL)),
    1L,
  ).unwrap()
  assert_true(init.more)

  let b1 = @transport.exchange_memory(c, s, c.fetch_batch(1UL, 0UL), 2L).unwrap()
  assert_int_range(b1.chunks, 0L, 2048L)
  let b2 = @transport.exchange_memory(c, s, c.fetch_batch(2UL, 0UL), 3L).unwrap()
  assert_int_range(b2.chunks, 2048L, 4096L)
  let b3 = @transport.exchange_memory(c, s, c.fetch_batch(3UL, 0UL), 4L).unwrap()
  assert_int_range(b3.chunks, 4096L, 6144L)
  assert_eq(s.stats().retained_batches, 3)

  let bp = Ok(@transport.exchange_memory(c, s, c.fetch_batch(4UL, 0UL), 5L)) catch {
    e => Err(e)
  }
  guard bp is Err(@client.Remote(bp_err)) else {
    fail("expected Out of Memory backpressure error on batch 4")
  }
  assert_eq(bp_err.kind, "Out of Memory")
  assert_eq(s.stats().backpressure_rejections, 1L)
  assert_eq(s.stats().active_streams, 1)

  // Acknowledge 1..3 while fetching batch 4 and drain to completion.
  let b4 = @transport.exchange_memory(c, s, c.fetch_batch(4UL, 3UL), 6L).unwrap()
  assert_int_range(b4.chunks, 6144L, 8192L)
  let b5 = @transport.exchange_memory(c, s, c.fetch(), 7L).unwrap()
  assert_int_range(b5.chunks, 8192L, 10000L)
  let term = @transport.exchange_memory(c, s, c.fetch(), 8L).unwrap()
  assert_false(term.more)
  assert_eq(s.stats().buffered_bytes, 0)
  assert_eq(s.stats().retained_batches, 0)

  // 2. max_stream_buffered_bytes backpressure and recovery.
  let limits_stream_bytes : @server.ServerLimits = {
    ..@server.ServerLimits::default(),
    max_stream_buffered_bytes: 1024,
  }
  let cs = @client.Client::new()
  let ss = @server.Server::new(
    "secret",
    () => "local-session",
    limits=limits_stream_bytes,
  )
  ignore(@transport.exchange_memory(cs, ss, cs.connect("secret"), 0L))
  ignore(
    @transport.exchange_memory(
      cs,
      ss,
      cs.query("SELECT i FROM range(4100) AS t(i)", inline_rows=Some(0UL)),
      1L,
    ),
  )
  ignore(
    @transport.exchange_memory(cs, ss, cs.fetch_batch(1UL, 0UL), 2L).unwrap(),
  )
  let sbp = Ok(@transport.exchange_memory(cs, ss, cs.fetch_batch(2UL, 0UL), 3L)) catch {
    e => Err(e)
  }
  guard sbp is Err(@client.Remote(sbp_err)) else {
    fail("expected stream byte limit backpressure error")
  }
  assert_eq(sbp_err.kind, "Out of Memory")
  assert_eq(ss.stats().backpressure_rejections, 1L)
  let sb2 = @transport.exchange_memory(cs, ss, cs.fetch_batch(2UL, 1UL), 4L).unwrap()
  assert_int_range(sb2.chunks, 2048L, 4096L)

  // 3. max_server_buffered_bytes across two concurrent sessions.
  let next_id = Ref(0)
  let limits_server_bytes : @server.ServerLimits = {
    ..@server.ServerLimits::default(),
    max_server_buffered_bytes: 20000,
  }
  let sm = @server.Server::new(
    "secret",
    () => {
      next_id.val += 1
      "conn-\{next_id.val}"
    },
    limits=limits_server_bytes,
  )
  let c1 = @client.Client::new()
  let c2 = @client.Client::new()
  ignore(@transport.exchange_memory(c1, sm, c1.connect("secret"), 0L))
  ignore(@transport.exchange_memory(c2, sm, c2.connect("secret"), 1L))
  ignore(
    @transport.exchange_memory(
      c1,
      sm,
      c1.query("SELECT i FROM range(4100) AS t(i)", inline_rows=Some(0UL)),
      2L,
    ),
  )
  ignore(
    @transport.exchange_memory(
      c2,
      sm,
      c2.query("SELECT i FROM range(4100) AS t(i)", inline_rows=Some(0UL)),
      3L,
    ),
  )
  let mbp = Ok(@transport.exchange_memory(c2, sm, c2.fetch_batch(2UL, 0UL), 4L)) catch {
    e => Err(e)
  }
  guard mbp is Err(@client.Remote(mbp_err)) else {
    fail("expected server byte limit backpressure error")
  }
  assert_eq(mbp_err.kind, "Out of Memory")
  assert_eq(sm.stats().backpressure_rejections, 1L)
  // Free c1's retained batch and recover c2.
  ignore(
    @transport.exchange_memory(c1, sm, c1.ack({ upper: 0L, lower: 1UL, }), 5L),
  )
  let c2_b2 = @transport.exchange_memory(c2, sm, c2.fetch_batch(2UL, 1UL), 6L).unwrap()
  assert_int_range(c2_b2.chunks, 2048L, 4096L)
}

///|
test "ACK(15) frees retained batches and rejects mismatched QueryId" {
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session")
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 0L))
  ignore(
    @transport.exchange_memory(
      c,
      s,
      c.query("SELECT i FROM range(4100) AS t(i)", inline_rows=Some(0UL)),
      1L,
    ),
  )
  assert_eq(s.stats().active_streams, 1)
  assert_eq(s.stats().retained_batches, 1)
  assert_true(s.stats().buffered_bytes > 0)

  let mismatch = Ok(
    @transport.exchange_memory(c, s, c.ack({ upper: 0L, lower: 999UL, }), 2L),
  ) catch {
    e => Err(e)
  }
  guard mismatch is Err(@client.Remote(err)) else {
    fail("expected Invalid Input on mismatched ACK")
  }
  assert_eq(err.kind, "Invalid Input")
  assert_eq(s.stats().active_streams, 1)
  assert_eq(s.stats().retained_batches, 1)
  assert_true(s.stats().buffered_bytes > 0)

  assert_true(
    @transport.exchange_memory(c, s, c.ack({ upper: 0L, lower: 1UL, }), 3L)
    is None,
  )
  assert_eq(s.stats().active_streams, 0)
  assert_eq(s.stats().retained_batches, 0)
  assert_eq(s.stats().buffered_bytes, 0)

  let closed = Ok(@transport.exchange_memory(c, s, c.fetch(), 4L)) catch {
    e => Err(e)
  }
  guard closed is Err(@client.Remote(closed_err)) else {
    fail("expected Remote error after ACK freed stream")
  }
  assert_eq(closed_err.kind, "Invalid Input")
  assert_eq(closed_err.message, "Result has been closed")
}

///|
test "idle stream TTL expiry returns INTERRUPT on FETCH and frees buffered_bytes" {
  let limits : @server.ServerLimits = {
    ..@server.ServerLimits::default(),
    result_ttl_ms: 500L,
  }
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => "local-session", limits~)
  ignore(
    @transport.exchange_memory(c, s, c.connect("secret", heartbeat=60UL), 0L),
  )
  ignore(
    @transport.exchange_memory(
      c,
      s,
      c.query("SELECT i FROM range(4100) AS t(i)", inline_rows=Some(0UL)),
      10L,
    ),
  )
  assert_eq(s.stats().active_streams, 1)
  assert_true(s.stats().buffered_bytes > 0)

  // Heartbeat extends the session lease without extending the idle stream TTL.
  ignore(@transport.exchange_memory(c, s, c.heartbeat(), 400L))
  assert_eq(s.stats().active_streams, 1)

  let expired_fetch = Ok(@transport.exchange_memory(c, s, c.fetch(), 510L)) catch {
    e => Err(e)
  }
  guard expired_fetch is Err(@client.Remote(err)) else {
    fail("expected INTERRUPT when fetching an expired idle stream")
  }
  assert_eq(err.kind, "INTERRUPT")
  assert_eq(s.stats().expired_streams, 1L)
  assert_eq(s.stats().active_streams, 0)
  assert_eq(s.stats().retained_batches, 0)
  assert_eq(s.stats().buffered_bytes, 0)

  let ok = @transport.exchange_memory(c, s, c.query("SELECT 7"), 511L).unwrap()
  @debug.assert_eq(ok.chunks[0].columns, [[@codec.Signed(7L)]])
}

///|
test "session lease expiry, stale rejection, reconnect, DISCONNECT mid-PREPARE, and Server::close" {
  let next_id = Ref(0)
  let c = @client.Client::new()
  let s = @server.Server::new("secret", () => {
    next_id.val += 1
    "sess-\{next_id.val}"
  })
  ignore(
    @transport.exchange_memory(c, s, c.connect("secret", heartbeat=1UL), 0L),
  )
  ignore(
    @transport.exchange_memory(
      c,
      s,
      c.query("SELECT i FROM range(4100) AS t(i)", inline_rows=Some(0UL)),
      10L,
    ),
  )
  assert_eq(s.stats().active_sessions, 1)
  assert_eq(s.stats().active_streams, 1)
  assert_true(s.stats().buffered_bytes > 0)

  s.expire(1010L)
  assert_eq(s.stats().expired_sessions, 1L)
  assert_eq(s.stats().active_sessions, 0)
  assert_eq(s.stats().active_streams, 0)
  assert_eq(s.stats().buffered_bytes, 0)

  let stale = Ok(@transport.exchange_memory(c, s, c.fetch(), 1011L)) catch {
    e => Err(e)
  }
  guard stale is Err(@client.Remote(stale_err)) else {
    fail("expected Remote error for expired session")
  }
  assert_eq(stale_err.kind, "Invalid Input")
  assert_eq(stale_err.message, "Invalid connection id")

  // Reconnect and disconnect mid-steppable PREPARE.
  c.reset()
  ignore(
    @transport.exchange_memory(c, s, c.connect("secret", heartbeat=60UL), 2000L),
  )
  assert_eq(s.stats().active_sessions, 1)

  let req = c.query(
    "SELECT i FROM range(20000) AS t(i)",
    inline_rows=Some(10000UL),
  )
  let job = s.start_exchange(req, 2001L)
  assert_true(job.step(2002L) is @server.Yield)
  assert_false(job.is_cancelled())

  @debug.assert_eq(raw_exchange(s, "sess-2", Disconnect, 2003L), @codec.Success)
  assert_eq(s.session_count(), 0)
  assert_true(job.is_cancelled())

  guard job.step(2004L) is @server.Done(err_bytes) else {
    fail("expected Done(INTERRUPT) when disconnected mid-PREPARE")
  }
  assert_true(
    @codec.decode(err_bytes).body is @codec.Error({ kind: "INTERRUPT", .. }),
  )
  assert_eq(s.stats().buffered_bytes, 0)
  assert_eq(s.stats().active_streams, 0)

  // Server::close() cleans up active sessions and buffered_bytes.
  c.reset()
  ignore(@transport.exchange_memory(c, s, c.connect("secret"), 3000L))
  ignore(
    @transport.exchange_memory(
      c,
      s,
      c.query("SELECT i FROM range(4100) AS t(i)", inline_rows=Some(0UL)),
      3001L,
    ),
  )
  assert_true(s.stats().buffered_bytes > 0)
  s.close()
  assert_eq(s.stats().active_sessions, 0)
  assert_eq(s.stats().active_streams, 0)
  assert_eq(s.stats().retained_batches, 0)
  assert_eq(s.stats().buffered_bytes, 0)
}

///|
test "quack_active_connections() visibility during steppable PREPARE and cross-connection cancel" {
  let next_id = Ref(0)
  let s = @server.Server::new("secret", () => {
    next_id.val += 1
    "conn-\{next_id.val}"
  })
  let c1 = @client.Client::new()
  let c2 = @client.Client::new()
  ignore(@transport.exchange_memory(c1, s, c1.connect("secret"), 0L))
  ignore(@transport.exchange_memory(c2, s, c2.connect("secret"), 1L))

  let slow_sql = "SELECT i FROM range(20000) AS t(i) WHERE i >= 0"
  let req1 = c1.query(slow_sql, inline_rows=Some(10000UL))
  let job1 = s.start_exchange(req1, 100L)
  assert_true(job1.step(101L) is @server.Yield)

  let poll_sql = "SELECT connection_id, query, state, cached_rows FROM quack_active_connections() WHERE state = 'active' AND query LIKE '%range(20000)%' AND query NOT LIKE '%quack_active_connections%'"
  let observed = @transport.exchange_memory(c2, s, c2.query(poll_sql), 102L).unwrap()
  @debug.assert_eq(observed.names, [
    "connection_id", "query", "state", "cached_rows",
  ])
  @debug.assert_eq(observed.chunks[0].columns, [
    [@codec.Text("conn-1")],
    [@codec.Text(slow_sql)],
    [@codec.Text("active")],
    [@codec.Signed(0L)],
  ])

  // Case-insensitive table function spelling also works.
  let upper = @transport.exchange_memory(
    c2,
    s,
    c2.query(
      "SELECT COUNT(*) AS cnt FROM QUACK_ACTIVE_CONNECTIONS() WHERE state = 'active' AND query NOT LIKE '%QUACK_ACTIVE_CONNECTIONS%'",
    ),
    103L,
  ).unwrap()
  @debug.assert_eq(upper.chunks[0].columns, [[@codec.Signed(1L)]])

  // c2 cancels c1's active query targeting observed connection_id.
  @debug.assert_eq(
    raw_exchange(s, "conn-1", Cancel({ upper: 0L, lower: 1UL, }), 104L),
    @codec.Success,
  )
  assert_true(job1.is_cancelled())
  guard job1.step(105L) is @server.Done(err_bytes) else {
    fail("expected Done(INTERRUPT) after cross-connection CANCEL")
  }
  let res1 = Ok(c1.receive(err_bytes)) catch { e => Err(e) }
  guard res1 is Err(@client.Remote(err1)) else {
    fail("expected Remote(INTERRUPT) on cancelled c1")
  }
  assert_eq(err1.kind, "INTERRUPT")

  // Follow-up query on c1 succeeds and state flips to finished.
  let followup = @transport.exchange_memory(c1, s, c1.query("SELECT 55"), 106L).unwrap()
  @debug.assert_eq(followup.chunks[0].columns, [[@codec.Signed(55L)]])
  let after = @transport.exchange_memory(
    c2,
    s,
    c2.query(
      "SELECT state FROM quack_active_connections() WHERE connection_id = 'conn-1'",
    ),
    107L,
  ).unwrap()
  @debug.assert_eq(after.chunks[0].columns, [[@codec.Text("finished")]])
}

///|
test "large string buffer accounting never underflows, attach_stream enforces server limit, dollar quotes stay intact, and ExchangeJob::close cleans up" {
  // 1. Reproduce Int32 overflow / underflow with multi-GiB estimated chunks across two sessions.
  let next_id = Ref(0)
  let big_limits : @server.ServerLimits = {
    ..@server.ServerLimits::default(),
    max_server_buffered_bytes: 2147483647,
  }
  let s_big = @server.Server::new(
    "secret",
    () => {
      next_id.val += 1
      "big-\{next_id.val}"
    },
    limits=big_limits,
  )
  let b1 = @client.Client::new()
  let b2 = @client.Client::new()
  ignore(@transport.exchange_memory(b1, s_big, b1.connect("secret"), 0L))
  ignore(@transport.exchange_memory(b2, s_big, b2.connect("secret"), 1L))
  let big_sql = "WITH c AS (SELECT repeat('a', 600000) AS s) SELECT c.s, t.i FROM c, range(2048) AS t(i)"
  let r1 = @transport.exchange_memory(
    b1,
    s_big,
    b1.query(big_sql, inline_rows=Some(0UL)),
    2L,
  ).unwrap()
  assert_true(r1.more)
  assert_true(s_big.stats().buffered_bytes > 0)
  let r2 = Ok(
    @transport.exchange_memory(
      b2,
      s_big,
      b2.query(big_sql, inline_rows=Some(0UL)),
      3L,
    ),
  ) catch {
    e => Err(e)
  }
  guard r2 is Err(@client.Remote(r2_err)) else {
    fail(
      "expected second huge stream to be refused once server buffer >= limit",
    )
  }
  assert_eq(r2_err.kind, "Out of Memory")
  assert_eq(s_big.stats().backpressure_rejections, 1L)
  assert_true(s_big.stats().buffered_bytes > 0)
  ignore(@transport.exchange_memory(b1, s_big, b1.disconnect(), 4L))
  ignore(@transport.exchange_memory(b2, s_big, b2.disconnect(), 5L))
  assert_eq(s_big.stats().active_sessions, 0)
  assert_eq(s_big.stats().active_streams, 0)
  assert_eq(s_big.stats().retained_batches, 0)
  assert_eq(s_big.stats().buffered_bytes, 0)

  // 2. Normal-limit server rejects new stream attachment on PREPARE(inline_rows=0) once >= limit.
  let cap_id = Ref(0)
  let cap_server = @server.Server::new(
    "secret",
    () => {
      cap_id.val += 1
      "cap-\{cap_id.val}"
    },
    limits={
      ..@server.ServerLimits::default(),
      max_server_buffered_bytes: 16000,
    },
  )
  let p1 = @client.Client::new()
  let p2 = @client.Client::new()
  ignore(@transport.exchange_memory(p1, cap_server, p1.connect("secret"), 0L))
  ignore(@transport.exchange_memory(p2, cap_server, p2.connect("secret"), 1L))
  ignore(
    @transport.exchange_memory(
      p1,
      cap_server,
      p1.query("SELECT i FROM range(4100) AS t(i)", inline_rows=Some(0UL)),
      2L,
    ),
  )
  let p2_res = Ok(
    @transport.exchange_memory(
      p2,
      cap_server,
      p2.query("SELECT i FROM range(4100) AS t(i)", inline_rows=Some(0UL)),
      3L,
    ),
  ) catch {
    e => Err(e)
  }
  guard p2_res is Err(@client.Remote(p2_err)) else {
    fail("expected PREPARE attach backpressure refusal on saturated server")
  }
  assert_eq(p2_err.kind, "Out of Memory")

  // 3. Dollar-quoted string containing quack_active_connections() is returned verbatim.
  let dq = @transport.exchange_memory(
    p2,
    cap_server,
    p2.query(
      "SELECT $tag$quack_active_connections()$tag$ AS lit, $$quack_active_connections()$$ AS lit2",
    ),
    4L,
  ).unwrap()
  @debug.assert_eq(dq.chunks[0].columns, [
    [@codec.Text("quack_active_connections()")],
    [@codec.Text("quack_active_connections()")],
  ])

  // 4. ExchangeJob::close() aborts an in-flight stepped PREPARE and updates session state.
  let req = p2.query(
    "SELECT i FROM range(20000) AS t(i)",
    inline_rows=Some(10000UL),
  )
  let job = cap_server.start_exchange(req, 5L)
  assert_true(job.step(6L) is @server.Yield)
  job.close()
  assert_true(job.is_cancelled())
  ignore(@transport.exchange_memory(p1, cap_server, p1.cancel(), 7L))
  let st = @transport.exchange_memory(
    p1,
    cap_server,
    p1.query(
      "SELECT state FROM quack_active_connections() WHERE connection_id = 'cap-2'",
    ),
    8L,
  ).unwrap()
  @debug.assert_eq(st.chunks[0].columns, [[@codec.Text("cancelled")]])
}
