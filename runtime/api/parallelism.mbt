///|
fn CompiledJob::initial_parallelism(self : CompiledJob) -> Int32 {
  match self.graph_stages.get(0) {
    None => self.definition.parallelism()
    Some(_) =>
      self.graph_stages
      .iter()
      .map(value => value.1.definition.parallelism())
      .fold(init=2147483647, Int32::min)
  }
}

///|
fn CompiledJob::maximum_parallelism(self : CompiledJob) -> Int32 {
  self.graph_stages
  .iter()
  .map(value => value.1.partition_count())
  .fold(init=2147483647, Int32::min)
  .min(if self.is_graph() { 2147483647 } else { self.partition_count() })
}
