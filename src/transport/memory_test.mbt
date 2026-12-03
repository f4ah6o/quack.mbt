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
