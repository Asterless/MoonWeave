///|
async test "worker registry accepts graph stages sharing one custom operator" {
  let implementation = @task.CustomOperator::new(
    "expand",
    1,
    "expand:v1",
    "stateless:v1",
    "json:v1",
    "json:v1",
    "moonweave-task:v1",
    "builtin:v1",
    true,
    false,
    _ => (),
    input => [{ "key": input.event().key(), "value": "1" }],
  )
  let registry = OperatorRegistry::builtins()
  registry.register_custom(implementation)
  let workers = ["worker-a"]
  let source = JobDefinition::transform("source", [])
    .with_workers(workers)
    .with_partition_count(1)
  let expand = JobDefinition::new("expand", OperatorRef::new("expand", 1))
    .with_workers(workers)
    .with_partition_count(1)
  let job = JobDefinition::dataflow(
    "shared-custom",
    GraphDefinition::new(
      [
        GraphStage::new("source", source),
        GraphStage::new("expand-a", expand),
        GraphStage::new("expand-b", expand),
      ],
      [
        GraphEdge::new("source", "expand-a"),
        GraphEdge::new("source", "expand-b"),
      ],
    ),
  ).compile(registry~)
  let built = Ok(job.worker_registry()) catch { error => Err(error) }
  guard built is Ok(_) else {
    fail("worker registry rejected two stages sharing one custom operator")
  }
}
