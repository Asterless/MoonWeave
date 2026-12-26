///|
async test "relay forwards both directions and closes the peer on EOF" {
  let left_server = @socket.TcpServer(
    @socket.Addr::parse("127.0.0.1:0"),
    reuse_addr=true,
  )
  let right_server = @socket.TcpServer(
    @socket.Addr::parse("127.0.0.1:0"),
    reuse_addr=true,
  )
  defer left_server.close()
  defer right_server.close()
  let left_client = @socket.Tcp::connect(left_server.addr)
  defer left_client.close()
  let (left_internal, _) = left_server.accept()
  let right_client = @socket.Tcp::connect(right_server.addr)
  let (right_internal, _) = right_server.accept()
  defer right_internal.close()
  @async_runtime.with_task_group <| group => {
    group.spawn_bg() <| () => { relay_job_socket(left_internal, right_client) }
    left_client.write("hello")
    assert_eq(right_internal.read_exactly(5), b"hello")
    right_internal.write("world")
    assert_eq(left_client.read_exactly(5), b"world")
    left_client.close()
    let closed = @io.Reader::read_some(right_internal, max_len=1) catch {
      _ => None
    }
    assert_true(closed is None)
  }
}

///|
async test "relay keeps large bidirectional transfers intact" {
  let left_server = @socket.TcpServer(
    @socket.Addr::parse("127.0.0.1:0"),
    reuse_addr=true,
  )
  let right_server = @socket.TcpServer(
    @socket.Addr::parse("127.0.0.1:0"),
    reuse_addr=true,
  )
  defer left_server.close()
  defer right_server.close()
  let left_client = @socket.Tcp::connect(left_server.addr)
  defer left_client.close()
  let (left_internal, _) = left_server.accept()
  let right_client = @socket.Tcp::connect(right_server.addr)
  let (right_internal, _) = right_server.accept()
  defer right_internal.close()
  let left_payload = Bytes::makei(200000, i => (i % 251).to_byte())
  let right_payload = Bytes::makei(200000, i => ((i * 7 + 3) % 251).to_byte())
  @async_runtime.with_task_group <| group => {
    group.spawn_bg() <| () => { relay_job_socket(left_internal, right_client) }
    group.spawn_bg() <| () => { left_client.write(left_payload) }
    group.spawn_bg() <| () => { right_internal.write(right_payload) }
    let received_left = right_internal.read_exactly(left_payload.length())
    let received_right = left_client.read_exactly(right_payload.length())
    assert_eq(received_left, left_payload)
    assert_eq(received_right, right_payload)
    left_client.close()
  }
}
