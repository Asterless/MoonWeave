///|
async fn forward_driver_frames(
  client : @socket.Tcp,
  upstream : @socket.Tcp,
  drop_reply_index : Int32,
) -> Unit {
  defer {
    client.close()
    upstream.close()
  }
  let mut frame_index = 0
  for ;; {
    let incoming : @protocol.Frame? = @runtime.read_optional_frame(client) catch {
      _ => None
    }
    guard incoming is Some(frame) else { return }
    if frame_index == drop_reply_index {
      @runtime.write_frame(upstream, frame) catch {
        _ => return
      }
      ignore(@runtime.read_optional_frame(upstream) catch { _ => None })
      return
    }
    @runtime.write_frame(upstream, frame) catch {
      _ => return
    }
    let reply : @protocol.Frame? = @runtime.read_optional_frame(upstream) catch {
      _ => None
    }
    guard reply is Some(reply_frame) else { return }
    @runtime.write_frame(client, reply_frame) catch {
      _ => return
    }
    frame_index += 1
  }
}

///|
async test "DriverClient update recovers after the committed reply is lost" {
  let root = @fs.tmpdir(prefix="moonweave-driver-update-reconnect")
  defer @async_runtime.protect_from_cancel(() => @fs.rmdir(root, recursive=true))
  @async_runtime.with_timeout(30000, () => {
    let old_job = JobDefinition::new("proxy-update", OperatorRef::keyed_sum())
      .with_workers(["worker"])
      .with_state_limit(64)
      .with_sink(SinkSpec::durable("totals"))
      .compile()
    let new_job = JobDefinition::new("proxy-update", OperatorRef::keyed_sum())
      .with_workers(["worker"])
      .with_state_limit(128)
      .with_sink(SinkSpec::durable("totals"))
      .compile()
    let submission = old_job.submission_with_id("proxy-update-submit")
    let updated = new_job.submission_with_id("proxy-update-submit")
    let store = DriverStore::open(root + "/driver.wal")
    let coordinator = DriverCoordinator::bind(
      CoordinatorNodeConfig::new(
        "proxy-update",
        "coordinator",
        NodeEndpoint::new("127.0.0.1", 0),
        root + "/coordinator",
        [WorkerSlot::new("worker", "boot-worker")],
      ),
      DriverControlConfig::new(
        "proxy-update",
        "coordinator",
        NodeEndpoint::new("127.0.0.1", 0),
      ),
      store,
    )
    let coordinator_endpoint = coordinator.control_endpoint()
    let proxy = @socket.TcpServer(
      @socket.Addr::parse("127.0.0.1:0"),
      reuse_addr=true,
    )
    defer proxy.close()
    let proxy_endpoint = NodeEndpoint::new("127.0.0.1", proxy.addr.port())
    @async_runtime.with_task_group <| group => {
      let runner = group.spawn(allow_failure=true) <| () => {
        try coordinator.run() catch {
          error => Err(@debug.to_string(error))
        } noraise {
          value => Ok(value)
        }
      }
      let forwarder = group.spawn(allow_failure=true) <| () => {
        try {
          for connection_index in 0..<3 {
            let (client, _) = proxy.accept()
            let upstream = @socket.Tcp::connect_to_host(
              coordinator_endpoint.host(),
              port=coordinator_endpoint.port(),
            )
            let drop_index = if connection_index == 0 { 2 } else { -1 }
            forward_driver_frames(client, upstream, drop_index)
          }
        } catch {
          _ => ()
        }
      }
      let client = DriverClient::connect(
        DriverConfig::new(
          "proxy-update", "coordinator", "proxy-driver", proxy_endpoint,
        ),
      )
      defer client.close()
      ignore(client.submit(submission))
      assert_true(client.pause().is_paused())
      let changed = client.update(updated)
      assert_eq(changed.plan_digest(), new_job.plan_digest())
      assert_eq(client.status().plan_digest(), new_job.plan_digest())
      client.close()
      ignore(forwarder.wait())
      coordinator.close()
      ignore(runner.wait())
    }
  })
}
