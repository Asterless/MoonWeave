///|
async test "graph initial parallelism does not exceed every stage capacity" {
  let workers = ["worker-a"]
  let first = JobDefinition::new("stage-a", OperatorRef::keyed_sum())
    .with_workers(workers)
    .with_partition_count(4)
  let second = JobDefinition::new("stage-b", OperatorRef::keyed_sum())
    .with_workers(workers)
    .with_partition_count(2)
  let job = JobDefinition::dataflow(
    "wide-graph",
    GraphDefinition::new(
      [GraphStage::new("a", first), GraphStage::new("b", second)],
      [GraphEdge::new("a", "b")],
    ),
  ).compile()
  assert_eq(job.maximum_parallelism(), 2)
  assert_eq(job.initial_parallelism(), 2)
  let root = @fs.tmpdir(prefix="moonweave-graph-parallelism")
  defer @async_runtime.protect_from_cancel(() => @fs.rmdir(root, recursive=true))
  let submission = job.submission_with_id("wide-graph-submit")
  let leader = DriverStore::open(root + "/leader.wal")
  ignore(leader.submit(submission))
  assert_eq(leader.status().parallelism(), 2)
  let snapshot = leader.authority_snapshot()
  leader.close()
  let restored = DriverStore::open(root + "/restored.wal")
  ignore(restored.submit(submission))
  restored.replace_authority_snapshot(snapshot)
  assert_eq(restored.status().parallelism(), 2)
  restored.close()
}
