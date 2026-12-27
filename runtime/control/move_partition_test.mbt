///|
test "move_partition leaves the live partition unchanged when reassignment fails" {
  let state = JobState::new(
    @plan.JobSpec::new(
      "move-atomic",
      "reachability",
      2,
      ["worker-a", "worker-b"],
      [],
    ),
  )
  ignore(state.assign(0, "worker-a", 0, 4L))
  ignore(state.assign(1, "worker-a", 0, 0L))
  state.start()
  let before = state.snapshot()
  try state.move_partition(0, "worker-a", 0, "ghost") catch {
    JobError::UnknownWorker(worker) => assert_eq(worker, "ghost")
    _ => fail("expected unknown replacement worker to be rejected")
  } noraise {
    _ => fail("expected unknown replacement worker to be rejected")
  }
  assert_eq(state.snapshot(), before)
  state.drain()
  assert_eq(state.phase(), JobPhase::Draining)
}

///|
test "move_partition reopens the partition at the next epoch and keeps its offset" {
  let state = JobState::new(
    @plan.JobSpec::new(
      "move-success",
      "reachability",
      2,
      ["worker-a", "worker-b"],
      [],
    ),
  )
  ignore(state.assign(0, "worker-a", 0, 4L))
  ignore(state.assign(1, "worker-a", 0, 0L))
  state.start()
  let moved = state.move_partition(0, "worker-a", 0, "worker-b")
  assert_eq(moved.partition(), 0)
  assert_eq(moved.worker_id(), "worker-b")
  assert_eq(moved.epoch(), 1)
  assert_eq(moved.start_offset(), 4L)
  assert_eq(moved.next_offset(), 4L)
  assert_eq(moved.phase(), JobPartitionPhase::Running)
  assert_eq(moved.failure_reason(), None)
  let untouched = state.partition(1).unwrap()
  assert_eq(untouched.worker_id(), "worker-a")
  assert_eq(untouched.epoch(), 0)
  assert_eq(state.phase(), JobPhase::Running)
}
