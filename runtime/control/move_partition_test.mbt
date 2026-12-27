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
