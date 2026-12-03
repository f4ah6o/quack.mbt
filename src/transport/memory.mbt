///|
pub fn exchange_memory(
  client : @client.Client,
  server : @server.Server,
  request : Bytes,
  now_ms : Int64,
) -> @codec.QueryResult? raise {
  client.receive(server.exchange(request, now_ms))
}
