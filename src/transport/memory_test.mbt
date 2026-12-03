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
