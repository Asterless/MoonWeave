///|
fn set_edge_event(
  origin : String,
  sequence : Int64,
  source : String,
  target : String,
) -> @protocol.EventRecord raise {
  @protocol.EventRecord::new(
    @causal.EventId::new(origin, sequence),
    [],
    "graph",
    Json::object({
      "source": Json::string(source),
      "target": Json::string(target),
    }),
  )
}

///|
test "task set routes multiple partitions and exposes deterministic progress" {
  let job = @plan.JobSpec::new("multi-task", "reachability", 3, ["worker-a"], [])
  let set = TaskSet::from_job(job, [
    @protocol.AssignmentSpec::new(2, 4, "boot-a"),
    @protocol.AssignmentSpec::new(0, 4, "boot-a"),
  ])
  assert_eq(set.length(), 2)
  assert_eq(set.partitions(), [0, 2])
  assert_eq(set.phase(), TaskSetPhase::Created)
  set.start()
  assert_eq(set.phase(), TaskSetPhase::Running)

  let root_0 = set_edge_event("partition-0", 0, "A", "B")
  let root_2 = set_edge_event("partition-2", 0, "X", "Y")
  let first = set.process_batch(@protocol.EventBatch::new(2, 4, 0L, [root_2]))
  let second = set.process_batch(@protocol.EventBatch::new(0, 4, 0L, [root_0]))
  assert_eq(first.partition(), 2)
  assert_eq(second.partition(), 0)
  assert_eq(first.task_id(), "multi-task/p2/e4")
  assert_eq(second.outputs(), [
    TaskOutput::Reachable(@reachability.Reachable::new("A", "B")),
  ])
  assert_eq(set.progress()[0].partition(), 0)
  assert_eq(set.progress()[1].partition(), 2)
}

///|
test "task set rejects duplicate ownership and unknown partitions" {
  let job = @plan.JobSpec::new("duplicate", "reachability", 2, ["worker-a"], [])
  try
    TaskSet::from_job(job, [
      @protocol.AssignmentSpec::new(0, 1, "boot-a"),
      @protocol.AssignmentSpec::new(0, 2, "boot-a"),
    ])
  catch {
    TaskSetError::DuplicatePartition(partition) => assert_eq(partition, 0)
    _ => fail("expected duplicate partition")
  } noraise {
    _ => fail("expected duplicate partition")
  }
  let set = TaskSet::from_job(job, [
    @protocol.AssignmentSpec::new(0, 1, "boot-a"),
  ])
  set.start()
  let event = set_edge_event("unknown", 0, "A", "B")
  try set.process_batch(@protocol.EventBatch::new(1, 1, 0L, [event])) catch {
    TaskSetError::UnknownPartition(partition) => assert_eq(partition, 1)
    _ => fail("expected unknown partition")
  } noraise {
    _ => fail("expected unknown partition")
  }
}

///|
test "task set transitions atomically and fails a task on processing error" {
  let job = @plan.JobSpec::new(
    "set-lifecycle",
    "security-chain",
    2,
    ["worker-a"],
    [],
  )
  let set = TaskSet::from_job(job, [
    @protocol.AssignmentSpec::new(0, 0, "boot-a"),
    @protocol.AssignmentSpec::new(1, 0, "boot-a"),
  ])
  set.start()
  let bad = @protocol.EventRecord::new(
    @causal.EventId::new("bad", 0),
    [],
    "user-1",
    Json::object({
      "user_id": Json::string("user-1"),
      "kind": Json::string("bulk_export"),
    }),
  )
  try set.process_batch(@protocol.EventBatch::new(1, 0, 0L, [bad])) catch {
    TaskSetError::Task(partition~, error~) => {
      assert_eq(partition, 1)
      match error {
        TaskError::Security(@security.SecurityError::InvalidTransition(_)) => ()
        _ => fail("expected security transition error")
      }
    }
    _ => fail("expected task processing error")
  } noraise {
    _ => fail("expected task processing error")
  }
  assert_eq(set.task(1).unwrap().phase(), TaskPhase::Failed)
  assert_eq(set.task(0).unwrap().phase(), TaskPhase::Running)
  try set.drain() catch {
    TaskSetError::Task(partition~, error~) => {
      assert_eq(partition, 1)
      match error {
        TaskError::WrongPhase(expected~, actual~) => {
          assert_eq(expected, TaskPhase::Running)
          assert_eq(actual, TaskPhase::Failed)
        }
        _ => fail("expected failed task lifecycle error")
      }
    }
    _ => fail("expected failed task lifecycle error")
  } noraise {
    _ => fail("expected failed task lifecycle error")
  }
}

///|
test "task set validates construction membership and empty operations" {
  try TaskSet::new("", "reachability") catch {
    TaskSetError::EmptyJobId => ()
    _ => fail("expected empty job id rejection")
  } noraise {
    _ => fail("empty job id was accepted")
  }
  try TaskSet::new("job", "") catch {
    TaskSetError::EmptyOperatorId => ()
    _ => fail("expected empty operator id rejection")
  } noraise {
    _ => fail("empty operator id was accepted")
  }
  let job = @plan.JobSpec::new("empty-set", "reachability", 1, ["worker-a"], [])
  try TaskSet::from_job(job, []) catch {
    TaskSetError::EmptyTaskSet => ()
    _ => fail("expected empty task set rejection")
  } noraise {
    _ => fail("empty task set was accepted")
  }
  let set = TaskSet::new("membership", "reachability")
  assert_eq(set.phase(), TaskSetPhase::Empty)
  try set.start() catch {
    TaskSetError::EmptyTaskSet => ()
    _ => fail("expected empty task set start rejection")
  } noraise {
    _ => fail("empty task set started")
  }
  let task_0 = Task::new(
    "membership/p0/e0",
    "reachability",
    OperatorKind::Reachability,
    0,
    0,
  )
  set.add(task_0)
  assert_eq(set.phase(), TaskSetPhase::Created)
  try
    set.add(
      Task::new(
        "membership/p0/e1",
        "reachability",
        OperatorKind::Reachability,
        0,
        1,
      ),
    )
  catch {
    TaskSetError::DuplicatePartition(partition) => assert_eq(partition, 0)
    _ => fail("expected duplicate partition rejection")
  } noraise {
    _ => fail("duplicate partition was accepted")
  }
  try
    set.add(
      Task::new(
        "membership/p0/e0",
        "reachability",
        OperatorKind::Reachability,
        1,
        0,
      ),
    )
  catch {
    TaskSetError::DuplicateTaskId(task_id) =>
      assert_eq(task_id, "membership/p0/e0")
    _ => fail("expected duplicate task id rejection")
  } noraise {
    _ => fail("duplicate task id was accepted")
  }
  try
    set.add(
      Task::new("membership/p1/e0", "keyed-sum", OperatorKind::KeyedSum, 1, 0),
    )
  catch {
    TaskSetError::OperatorMismatch(expected~, actual~) => {
      assert_eq(expected, "reachability")
      assert_eq(actual, "keyed-sum")
    }
    _ => fail("expected operator mismatch rejection")
  } noraise {
    _ => fail("operator mismatch was accepted")
  }
  let running = Task::new(
    "membership/p1/e0",
    "reachability",
    OperatorKind::Reachability,
    1,
    0,
  )
  running.start()
  try set.add(running) catch {
    TaskSetError::Task(partition~, error~) => {
      assert_eq(partition, 1)
      match error {
        TaskError::WrongPhase(expected~, actual~) => {
          assert_eq(expected, TaskPhase::Created)
          assert_eq(actual, TaskPhase::Running)
        }
        _ => fail("expected wrong task phase rejection")
      }
    }
    _ => fail("expected wrong task phase rejection")
  } noraise {
    _ => fail("already started task was added")
  }
}

///|
test "task set drains event-time windows per partition and rejects invalid watermarks" {
  let set = TaskSet::new("window-set", "keyed-sum")
  for partition in 0..<2 {
    let task = Task::new(
      "window-set/p" + partition.to_string() + "/e0",
      "keyed-sum",
      OperatorKind::KeyedSum,
      partition,
      0,
    ).with_event_time(TaskEventTimeConfig::new(window_size_ms=10L))
    set.add(task)
  }
  set.start()
  try set.advance_watermark(-1L) catch {
    TaskSetError::Task(partition~, error~) => {
      assert_eq(partition, 0)
      match error {
        TaskError::InvalidOffset(offset) => assert_eq(offset, -1L)
        _ => fail("expected invalid watermark rejection")
      }
    }
    _ => fail("expected invalid watermark rejection")
  } noraise {
    _ => fail("negative watermark was accepted")
  }
  let event_0 = @protocol.EventRecord::new(
    @causal.EventId::new("window-p0", 0L),
    [],
    "account",
    { "value": "2" },
    event_time=1L,
  )
  let event_1 = @protocol.EventRecord::new(
    @causal.EventId::new("window-p1", 0L),
    [],
    "account",
    { "value": "5" },
    event_time=1L,
  )
  assert_eq(
    set.process_batch(@protocol.EventBatch::new(0, 0, 0L, [event_0])).outputs(),
    [],
  )
  assert_eq(
    set.process_batch(@protocol.EventBatch::new(1, 0, 0L, [event_1])).outputs(),
    [],
  )
  let dispatches = set.drain_at(10L)
  assert_eq(dispatches.length(), 2)
  assert_eq(dispatches[0].partition(), 0)
  assert_eq(dispatches[1].partition(), 1)
  assert_eq(dispatches[0].outputs(), [
    TaskOutput::WindowedSum({
      key: "account",
      start_ms: 0L,
      end_ms: 10L,
      total: 2L,
    }),
  ])
  assert_eq(dispatches[1].outputs(), [
    TaskOutput::WindowedSum({
      key: "account",
      start_ms: 0L,
      end_ms: 10L,
      total: 5L,
    }),
  ])
  assert_eq(set.phase(), TaskSetPhase::Draining)
  try set.advance_watermark(20L) catch {
    TaskSetError::Task(partition~, error~) => {
      assert_eq(partition, 0)
      match error {
        TaskError::WrongPhase(expected~, actual~) => {
          assert_eq(expected, TaskPhase::Running)
          assert_eq(actual, TaskPhase::Draining)
        }
        _ => fail("expected draining phase rejection")
      }
    }
    _ => fail("expected draining phase rejection")
  } noraise {
    _ => fail("watermark advanced while draining")
  }
}

///|
test "task set stop rejects pending causal input and fail marks non-terminal tasks" {
  let job = @plan.JobSpec::new("set-pending", "reachability", 1, ["worker-a"], [])
  let set = TaskSet::from_job(job, [
    @protocol.AssignmentSpec::new(0, 0, "boot-a"),
  ])
  set.start()
  let parent = set_edge_event("pending-set", 0, "A", "B")
  let child = @protocol.EventRecord::new(
    @causal.EventId::new("pending-set", 1),
    [parent.id()],
    "graph",
    Json::object({ "source": Json::string("B"), "target": Json::string("C") }),
  )
  assert_eq(
    set.process_batch(@protocol.EventBatch::new(0, 0, 0L, [child])).outputs(),
    [],
  )
  assert_eq(set.task(0).unwrap().pending_count(), 1)
  set.drain()
  try set.stop() catch {
    TaskSetError::Task(partition~, error~) => {
      assert_eq(partition, 0)
      match error {
        TaskError::PendingEvents(count) => assert_eq(count, 1)
        _ => fail("expected pending event rejection")
      }
    }
    _ => fail("expected pending event rejection")
  } noraise {
    _ => fail("task set stopped with pending causal input")
  }
  assert_eq(set.phase(), TaskSetPhase::Draining)
  set.fail()
  assert_eq(set.phase(), TaskSetPhase::Failed)
}

///|
test "task set routes exchange deltas without consuming primary offsets" {
  let job = @plan.JobSpec::new("set-delta", "reachability", 2, ["worker-a"], [])
  let set = TaskSet::from_job(job, [
    @protocol.AssignmentSpec::new(0, 1, "boot-a"),
    @protocol.AssignmentSpec::new(1, 1, "boot-a"),
  ])
  set.start()
  let delta = @protocol.DeltaBatch::new("set-delta-1", 0, 1, 1, 1, [
    set_edge_event("set-delta", 0, "A", "B"),
  ])
  let dispatch = set.process_delta(delta)
  assert_eq(dispatch.task_id(), "set-delta/p1/e1")
  assert_eq(dispatch.partition(), 1)
  assert_eq(dispatch.outputs(), [
    TaskOutput::Reachable(@reachability.Reachable::new("A", "B")),
  ])
  assert_eq(set.task(1).unwrap().offset(), -1L)
  try
    set.process_delta(
      @protocol.DeltaBatch::new("set-delta-unknown", 0, 1, 2, 1, [
        set_edge_event("set-delta-unknown", 0, "A", "B"),
      ]),
    )
  catch {
    TaskSetError::UnknownPartition(partition) => assert_eq(partition, 2)
    _ => fail("expected unknown delta partition rejection")
  } noraise {
    _ => fail("delta for an unknown partition was accepted")
  }
  try
    set.process_delta(
      @protocol.DeltaBatch::new("set-delta-epoch", 0, 1, 0, 2, [
        set_edge_event("set-delta-epoch", 0, "A", "B"),
      ]),
    )
  catch {
    TaskSetError::Task(partition~, error~) => {
      assert_eq(partition, 0)
      match error {
        TaskError::Protocol(_) => ()
        _ => fail("expected stale epoch delta error")
      }
    }
    _ => fail("expected stale epoch delta error")
  } noraise {
    _ => fail("stale epoch delta was accepted")
  }
  assert_eq(set.task(0).unwrap().phase(), TaskPhase::Failed)
}
