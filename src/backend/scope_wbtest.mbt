///|
test "shared database refuses temporary macros" {
  let db = new_database()
  let result = Ok(execute(db, "CREATE TEMP MACRO session_only() AS 1")) catch {
    e => Err(e)
  }
  guard result
    is Err(Unsupported("temporary objects require per-connection engine state")) else {
    fail("expected the shared database to refuse CREATE TEMP MACRO")
  }
}
