///|
fn set_input_bytes(bytes : Bytes) -> Unit {
  input_size(bytes.length())
  for i in 0..<bytes.length() {
    input_byte(i, bytes[i].to_int())
  }
}

///|
fn set_input_text(text : String) -> Unit {
  set_input_bytes(@utf8.encode(text))
}

///|
fn get_output_bytes() -> Bytes {
  let len = output_size()
  let arr = FixedArray::make(len, b'\x00')
  for i in 0..<len {
    arr[i] = output_byte(i).to_byte()
  }
  Bytes::from_array(arr)
}

///|
fn start_yielding_prepare_job(
  prefix : String,
) -> (String, @server.ExchangeJob) raise {
  client_reset()
  set_input_text(prefix)
  assert_eq(operation(5, 1.0), 0)

  set_input_text("")
  assert_eq(operation(0, 2.0), 0)
  let conn_req = get_output_bytes()
  set_input_bytes(conn_req)
  assert_eq(operation(6, 3.0), 0)
  let conn_resp = get_output_bytes()
  set_input_bytes(conn_resp)
  assert_eq(operation(4, 4.0), 0)

  set_input_text("SELECT CAST(i AS INTEGER) AS v FROM range(20000) AS t(i)")
  assert_eq(operation(1, 5.0), 0)
  let prep_req = get_output_bytes()
  set_input_bytes(prep_req)
  assert_eq(operation(11, 6.0), 0)
  let job_id_text = @utf8.decode(get_output_bytes()[:])
  let job_id = parse_job_id(job_id_text)

  set_input_text(job_id_text)
  assert_eq(operation(12, 7.0), 2)

  set_input_text(job_id_text)
  assert_eq(operation(16, 8.0), 0)
  assert_eq(get_output_bytes(), b"\x00")

  guard jobs.get(job_id) is Some(job) else {
    fail("expected yielding PrepareJob in jobs map")
  }
  assert_false(job.is_cancelled())
  (job_id_text, job)
}

///|
test "op 5 server reinit closes yielding PrepareJob stream before clearing jobs" {
  let (job_id_text, job) = start_yielding_prepare_job("reinit-close")
  defer {
    ignore(operation(8, 20.0))
    client_reset()
  }

  set_input_text("reinit-next")
  assert_eq(operation(5, 10.0), 0)
  assert_true(jobs.is_empty())
  assert_true(job.is_cancelled())
  // ExchangeJob::close() closes the underlying ResultStream and caches Done(b"").
  // Without job.close(), step() would encode a non-empty INTERRUPT error instead.
  assert_eq(job.step(11L), @server.Done(b""))

  set_input_text(job_id_text)
  assert_eq(operation(16, 12.0), 0)
  assert_eq(get_output_bytes(), b"\x01")
}

///|
test "op 8 server close closes yielding PrepareJob stream before clearing jobs" {
  let (job_id_text, job) = start_yielding_prepare_job("close-leak")
  defer client_reset()

  set_input_text("")
  assert_eq(operation(8, 10.0), 0)
  assert_true(jobs.is_empty())
  assert_true(job.is_cancelled())
  // ExchangeJob::close() closes the underlying ResultStream and caches Done(b"").
  assert_eq(job.step(11L), @server.Done(b""))

  set_input_text(job_id_text)
  assert_eq(operation(16, 12.0), 0)
  assert_eq(get_output_bytes(), b"\x01")
}
