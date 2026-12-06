///|
fn make_memory_server(token : String) -> (@server.Server, () -> Bytes) {
  let seq = Ref(0)
  let srv = @server.Server::new(token, () => {
    seq.val += 1
    "conn-" + seq.val.to_string()
  })
  let noop = () => b""
  (srv, noop)
}

///|
fn connect_memory_session(
  srv : @server.Server,
  token : String,
  clock : Ref[Int64],
) -> @remote.RemoteSession raise {
  @remote.RemoteSession::connect(token, req => {
    clock.val += 1L
    srv.exchange(req, clock.val)
  })
}

///|
fn flatten_output(output : @engine.QueryOutput) -> Array[Array[String]] {
  let rows : Array[Array[String]] = []
  for chunk in output.chunks {
    for r in 0..<chunk.row_count {
      let row : Array[String] = []
      for c in 0..<chunk.columns.length() {
        row.push(chunk.columns[c].value_at(r).to_canonical_string())
      }
      rows.push(row)
    }
  }
  rows
}

///|
fn assert_differential(
  local_conn : @engine.Connection,
  remote_conn : @engine.Connection,
  local_sql : String,
  remote_sql : String,
) -> Unit raise {
  let expected = match local_conn.execute(local_sql) {
    Ok(out) => out
    Err(err) => fail("local query failed (\{local_sql}): \{err.message()}")
  }
  let actual = match remote_conn.execute(remote_sql) {
    Ok(out) => out
    Err(err) => fail("remote query failed (\{remote_sql}): \{err.message()}")
  }
  assert_eq(actual.names, expected.names)
  assert_eq(actual.types, expected.types)
  assert_eq(flatten_output(actual), flatten_output(expected))
}

///|
test "remote ExternalCatalog differential queries, pushdown, SEND_DATA insert, and transactions" {
  let (srv, _) = make_memory_server("secret")
  defer srv.close()
  let clock : Ref[Int64] = Ref(1000L)

  // Seed remote server via a setup session.
  let setup = connect_memory_session(srv, "secret", clock)
  ignore(
    setup.query(
      "CREATE TABLE items(id INTEGER, name VARCHAR, price DOUBLE, tag VARCHAR)",
    ),
  )
  ignore(
    setup.query(
      "INSERT INTO items VALUES (1, 'apple', 1.5, 'fruit'), (2, 'banana', 2.5, 'fruit'), (3, 'carrot', 3.0, NULL), (4, 'date', 4.5, 'dried')",
    ),
  )
  setup.close()

  // Build matching local reference database.
  let ref_db = @engine.Database::new()
  let ref_conn = ref_db.connect()
  defer ref_conn.close()
  ignore(
    ref_conn
    .execute(
      "CREATE TABLE items(id INTEGER, name VARCHAR, price DOUBLE, tag VARCHAR)",
    )
    .unwrap(),
  )
  ignore(
    ref_conn
    .execute(
      "INSERT INTO items VALUES (1, 'apple', 1.5, 'fruit'), (2, 'banana', 2.5, 'fruit'), (3, 'carrot', 3.0, NULL), (4, 'date', 4.5, 'dried')",
    )
    .unwrap(),
  )
  ignore(
    ref_conn
    .execute("CREATE TABLE local_orders(item_id INTEGER, qty INTEGER)")
    .unwrap(),
  )
  ignore(
    ref_conn
    .execute("INSERT INTO local_orders VALUES (1, 10), (3, 5), (4, 2)")
    .unwrap(),
  )

  // Build client database with remote catalog attached as `rem`.
  let client_db = @engine.Database::new()
  let session = connect_memory_session(srv, "secret", clock)
  defer session.close()
  @remote.attach_remote(client_db, "rem", session)
  let client_conn = client_db.connect()
  defer client_conn.close()
  ignore(
    client_conn
    .execute("CREATE TABLE local_orders(item_id INTEGER, qty INTEGER)")
    .unwrap(),
  )
  ignore(
    client_conn
    .execute("INSERT INTO local_orders VALUES (1, 10), (3, 5), (4, 2)")
    .unwrap(),
  )

  // 1. Catalog introspection includes attached remote table.
  let tables_out = client_conn
    .execute(
      "SELECT database_name, schema_name, table_name FROM duckdb_tables() WHERE database_name = 'rem'",
    )
    .unwrap()
  assert_eq(flatten_output(tables_out), [["rem", "main", "items"]])

  // 2. Projection pushdown check: selecting only `name` should not scan `price` or `tag`.
  session.clear_recorded_queries()
  assert_differential(
    ref_conn, client_conn, "SELECT name FROM items ORDER BY name", "SELECT name FROM rem.items ORDER BY name",
  )
  let mut saw_proj = false
  for q in session.recorded_queries() {
    if q == "SELECT \"name\" FROM \"main\".\"items\"" {
      saw_proj = true
    }
  }
  assert_true(saw_proj)

  // 3. Predicate + limit pushdown check.
  session.clear_recorded_queries()
  assert_differential(
    ref_conn, client_conn, "SELECT id, name FROM items WHERE id >= 2 AND tag IS NOT NULL ORDER BY id LIMIT 2",
    "SELECT id, name FROM rem.items WHERE id >= 2 AND tag IS NOT NULL ORDER BY id LIMIT 2",
  )
  let mut saw_pred = false
  for q in session.recorded_queries() {
    if q.contains("WHERE") &&
      q.contains("\"id\" >= 2") &&
      q.contains("IS NOT NULL") {
      saw_pred = true
    }
  }
  assert_true(saw_pred)

  // 4. More differential queries: IS NULL, IN, OR, aggregates, local-remote JOIN.
  assert_differential(
    ref_conn, client_conn, "SELECT id FROM items WHERE tag IS NULL", "SELECT id FROM rem.items WHERE tag IS NULL",
  )
  assert_differential(
    ref_conn, client_conn, "SELECT id, name FROM items WHERE id IN (1, 4) ORDER BY id",
    "SELECT id, name FROM rem.items WHERE id IN (1, 4) ORDER BY id",
  )
  assert_differential(
    ref_conn, client_conn, "SELECT o.item_id, i.name, o.qty FROM local_orders o JOIN items i ON o.item_id = i.id ORDER BY o.item_id",
    "SELECT o.item_id, i.name, o.qty FROM local_orders o JOIN rem.items i ON o.item_id = i.id ORDER BY o.item_id",
  )

  // 5. Remote write via INSERT INTO rem.items (uses SEND_DATA 9 -> SEND_DATA_RESPONSE 14).
  let before_send = session.send_data_count()
  ignore(
    ref_conn
    .execute("INSERT INTO items VALUES (5, 'elderberry', 5.5, 'berry')")
    .unwrap(),
  )
  ignore(
    client_conn
    .execute("INSERT INTO rem.items VALUES (5, 'elderberry', 5.5, 'berry')")
    .unwrap(),
  )
  assert_true(session.send_data_count() > before_send)
  assert_differential(
    ref_conn, client_conn, "SELECT id, name, price FROM items ORDER BY id", "SELECT id, name, price FROM rem.items ORDER BY id",
  )

  // 6. Transaction rollback and commit on attached remote catalog.
  ignore(client_conn.execute("BEGIN TRANSACTION").unwrap())
  ignore(
    client_conn
    .execute("INSERT INTO rem.items VALUES (6, 'fig', 6.5, 'rolled_back')")
    .unwrap(),
  )
  ignore(client_conn.execute("ROLLBACK").unwrap())
  assert_differential(
    ref_conn, client_conn, "SELECT id, name FROM items ORDER BY id", "SELECT id, name FROM rem.items ORDER BY id",
  )
  ignore(
    ref_conn
    .execute("INSERT INTO items VALUES (7, 'grape', 7.5, 'ok')")
    .unwrap(),
  )
  ignore(client_conn.execute("BEGIN TRANSACTION").unwrap())
  ignore(
    client_conn
    .execute("INSERT INTO rem.items VALUES (7, 'grape', 7.5, 'ok')")
    .unwrap(),
  )
  ignore(client_conn.execute("COMMIT").unwrap())
  assert_differential(
    ref_conn, client_conn, "SELECT id, name FROM items ORDER BY id", "SELECT id, name FROM rem.items ORDER BY id",
  )
}

///|
test "per-session transaction snapshot isolation and TEMP table isolation" {
  let (srv, _) = make_memory_server("secret")
  defer srv.close()
  let clock : Ref[Int64] = Ref(2000L)
  let s1 = connect_memory_session(srv, "secret", clock)
  let s2 = connect_memory_session(srv, "secret", clock)
  defer s1.close()
  defer s2.close()

  ignore(s1.query("CREATE TABLE accounts(id INTEGER, bal INTEGER)"))
  ignore(s1.query("INSERT INTO accounts VALUES (1, 100)"))

  // Session 1 starts a transaction and inserts a row.
  ignore(s1.query("BEGIN TRANSACTION"))
  ignore(s1.query("INSERT INTO accounts VALUES (2, 200)"))

  // Session 1 sees 2 rows; Session 2 still sees only 1 row (snapshot isolation).
  let r1 = s1.query("SELECT count(*) FROM accounts")
  let r2 = s2.query("SELECT count(*) FROM accounts")
  assert_eq(r1.chunks[0].columns[0], [@codec.Value::Signed(2L)])
  assert_eq(r2.chunks[0].columns[0], [@codec.Value::Signed(1L)])

  // After Session 1 commits, Session 2 sees 2 rows.
  ignore(s1.query("COMMIT"))
  let r2_after = s2.query("SELECT count(*) FROM accounts")
  assert_eq(r2_after.chunks[0].columns[0], [@codec.Value::Signed(2L)])

  // Per-session TEMP table isolation: s1's TEMP table is invisible to s2.
  ignore(s1.query("CREATE TEMP TABLE scratch(x INTEGER)"))
  ignore(s1.query("INSERT INTO scratch VALUES (42)"))
  let t1 = s1.query("SELECT x FROM scratch")
  assert_eq(t1.chunks[0].columns[0], [@codec.Value::Signed(42L)])
  let t2_err = Ok(s2.query("SELECT x FROM scratch")) catch { e => Err(e) }
  assert_true(t2_err is Err(_))
}

///|
test "SEND_DATA error cases and idempotent retry" {
  let (srv, _) = make_memory_server("secret")
  defer srv.close()
  let client = @client.Client::new()
  let mut now = 3000L
  let ex = fn(req : Bytes) -> Bytes raise {
    now += 1L
    srv.exchange(req, now)
  }
  ignore(client.receive(ex(client.connect("secret"))))
  ignore(client.receive(ex(client.query("CREATE TABLE dst(k INTEGER)"))))

  // Unknown stream_id fails explicitly.
  let bad = Ok(
    client.receive(
      ex(
        client.send_data({
          stream_id: "no-such-stream",
          types: [],
          chunks: [],
          total_batches: Some(0UL),
          batch_index: None,
        }),
      ),
    ),
  ) catch {
    e => Err(e)
  }
  assert_true(bad is Err(@client.ClientError::Remote(_)))

  // Start a valid scan_data_from_quack_client PREPARE, send batch 1 twice (idempotent retry), then EOF.
  let prep = client
    .receive(
      ex(
        client.query(
          "INSERT INTO main.dst SELECT * FROM scan_data_from_quack_client('s-retry', NULL::STRUCT(col0 INTEGER), ordered := true)",
          inline_rows=Some(0UL),
        ),
      ),
    )
    .unwrap()
  assert_true(prep.more)
  let batch1 : @codec.SendData = {
    stream_id: "s-retry",
    types: [Integer],
    chunks: [{ rows: 2, columns: [[Signed(10L), Signed(20L)]], }],
    total_batches: None,
    batch_index: Some(1UL),
  }
  ignore(client.receive(ex(client.send_data(batch1))))
  // Retry same batch_index=1: must be idempotent (not duplicate rows!).
  ignore(client.receive(ex(client.send_data(batch1))))
  ignore(
    client.receive(
      ex(
        client.send_data({
          stream_id: "s-retry",
          types: [],
          chunks: [],
          total_batches: Some(1UL),
          batch_index: None,
        }),
      ),
    ),
  )
  // Drain FETCH to finish INSERT.
  let mut more = true
  while more {
    let b = client.receive(ex(client.fetch())).unwrap()
    more = b.more
  }
  let check = client
    .receive(ex(client.query("SELECT k FROM dst ORDER BY k")))
    .unwrap()
  assert_eq(check.chunks[0].columns[0], [Signed(10L), Signed(20L)])
  ignore(client.receive(ex(client.disconnect())))
}
