///|
/// Errors raised while constructing a deterministic job topology.
#derive(Debug, Eq)
pub(all) suberror PlanError {
  EmptyJobId
  EmptyOperatorId
  EmptyWorkerId
  DuplicateWorker(String)
  InvalidPartitionCount(Int32)
  InvalidPartition(Int32)
  InvalidOffset(Int64)
  InvalidExchangeRoute(source~ : Int32, target~ : Int32)
  MissingExchangeRoute(source~ : Int32, target~ : Int32)
}

///|
/// A deterministic source partition lease before an assignment epoch is
/// installed by the Coordinator control plane.
#derive(Debug, Eq)
pub(all) struct PartitionPlan {
  partition : Int32
  worker_id : String
  start_offset : Int64
}

///|
pub fn PartitionPlan::partition(self : PartitionPlan) -> Int32 {
  self.partition
}

///|
/// Result of routing one input key through a JobSpec.
#derive(Debug, Eq)
pub(all) struct RouteTarget {
  partition : Int32
  worker_id : String
}

///|
pub fn RouteTarget::partition(self : RouteTarget) -> Int32 {
  self.partition
}

///|
pub fn RouteTarget::worker_id(self : RouteTarget) -> String {
  self.worker_id
}

///|
pub fn PartitionPlan::worker_id(self : PartitionPlan) -> String {
  self.worker_id
}

///|
pub fn PartitionPlan::start_offset(self : PartitionPlan) -> Int64 {
  self.start_offset
}

///|
/// One explicit cross-partition route. Routes are data, not implicit remote
/// state access, so a job can be audited before any Worker is started.
#derive(Debug, Eq, Compare, Hash, ToJson, FromJson)
pub(all) struct ExchangeRoute {
  source_partition : Int32
  target_partition : Int32
}

///|
pub fn ExchangeRoute::new(
  source_partition : Int32,
  target_partition : Int32,
) -> ExchangeRoute raise PlanError {
  if source_partition < 0 ||
    target_partition < 0 ||
    source_partition == target_partition {
    raise PlanError::InvalidExchangeRoute(
      source=source_partition,
      target=target_partition,
    )
  }
  { source_partition, target_partition, }
}

///|
pub fn ExchangeRoute::source_partition(self : ExchangeRoute) -> Int32 {
  self.source_partition
}

///|
pub fn ExchangeRoute::target_partition(self : ExchangeRoute) -> Int32 {
  self.target_partition
}

///|
/// The pure, deterministic part of a distributed job plan.
#derive(Debug, Eq)
pub(all) struct JobSpec {
  job_id : String
  operator_id : String
  partition_count : Int32
  parallelism : Int32
  workers : ReadOnlyArray[String]
  routes : ReadOnlyArray[ExchangeRoute]
}

///|
pub fn JobSpec::new(
  job_id : String,
  operator_id : String,
  partition_count : Int32,
  worker_ids : ArrayView[String],
  routes : ArrayView[ExchangeRoute],
  parallelism~ : Int32 = partition_count,
) -> JobSpec raise PlanError {
  if job_id.is_empty() {
    raise PlanError::EmptyJobId
  }
  if operator_id.is_empty() {
    raise PlanError::EmptyOperatorId
  }
  if partition_count <= 0 {
    raise PlanError::InvalidPartitionCount(partition_count)
  }
  if parallelism <= 0 || parallelism > partition_count {
    raise PlanError::InvalidPartitionCount(parallelism)
  }
  let unique : Set[String] = Set([])
  for worker_id in worker_ids {
    if worker_id.is_empty() {
      raise PlanError::EmptyWorkerId
    }
    if !unique.add_and_check(worker_id) {
      raise PlanError::DuplicateWorker(worker_id)
    }
  }
  if unique.is_empty() {
    raise PlanError::EmptyWorkerId
  }
  let sorted_workers = unique.to_array()
  sorted_workers.sort()
  let sorted_routes = routes.to_owned()
  sorted_routes.sort()
  let seen_routes : Set[ExchangeRoute] = Set([])
  for route in sorted_routes {
    if route.source_partition() >= partition_count ||
      route.target_partition() >= partition_count {
      raise PlanError::InvalidExchangeRoute(
        source=route.source_partition(),
        target=route.target_partition(),
      )
    }
    if !seen_routes.add_and_check(route) {
      raise PlanError::InvalidExchangeRoute(
        source=route.source_partition(),
        target=route.target_partition(),
      )
    }
  }
  {
    job_id,
    operator_id,
    partition_count,
    parallelism,
    workers: ReadOnlyArray::from_array(sorted_workers),
    routes: ReadOnlyArray::from_array(sorted_routes),
  }
}

///|
pub fn JobSpec::job_id(self : JobSpec) -> String {
  self.job_id
}

///|
pub fn JobSpec::operator_id(self : JobSpec) -> String {
  self.operator_id
}

///|
pub fn JobSpec::partition_count(self : JobSpec) -> Int32 {
  self.partition_count
}

///|
pub fn JobSpec::parallelism(self : JobSpec) -> Int32 {
  self.parallelism
}

///|
pub fn JobSpec::workers(self : JobSpec) -> ArrayView[String] {
  self.workers[:]
}

///|
pub fn JobSpec::routes(self : JobSpec) -> ArrayView[ExchangeRoute] {
  self.routes[:]
}

///|
pub fn JobSpec::owner(
  self : JobSpec,
  partition : Int32,
) -> String raise PlanError {
  if partition < 0 || partition >= self.partition_count {
    raise PlanError::InvalidPartition(partition)
  }
  self.workers[partition % self.parallelism % self.workers.length()]
}

///|
/// Stable FNV-1a routing. This is a placement function, not a security hash.
pub fn JobSpec::partition_for_key(self : JobSpec, key : String) -> Int32 {
  key_partition(key, self.partition_count)
}

///|
/// Stable key placement shared by the planner and graph stage admission.
/// `partition_count` must be positive, as validated by JobSpec/TaskGraphConfig.
pub fn key_partition(key : String, partition_count : Int32) -> Int32 {
  let mut hash : UInt32 = 2166136261U
  for byte in @utf8.encode(key) {
    hash = (hash ^ byte.to_int().reinterpret_as_uint()) * 16777619U
  }
  (hash % partition_count.reinterpret_as_uint()).reinterpret_as_int()
}

///|
pub fn JobSpec::route_key(self : JobSpec, key : String) -> RouteTarget {
  let partition = self.partition_for_key(key)
  {
    partition,
    worker_id: self.workers[partition % self.parallelism % self.workers.length()],
  }
}

///|
pub fn JobSpec::route_event(
  self : JobSpec,
  event : @protocol.EventRecord,
) -> RouteTarget {
  self.route_key(event.key())
}

///|
/// Return all explicitly declared targets for one source partition.
pub fn JobSpec::exchange_targets(
  self : JobSpec,
  source_partition : Int32,
) -> Array[RouteTarget] raise PlanError {
  if source_partition < 0 || source_partition >= self.partition_count {
    raise PlanError::InvalidPartition(source_partition)
  }
  let targets = self.routes
    .filter(route => route.source_partition() == source_partition)
    .map(route => {
      let target = route.target_partition()
      RouteTarget::{
        partition: target,
        worker_id: self.workers[target %
        self.parallelism %
        self.workers.length()],
      }
    })
    .exact_view()
    .to_owned()
  targets.sort_by((left, right) => left.partition.compare(right.partition))
  targets
}

///|
pub fn JobSpec::plan_partitions(
  self : JobSpec,
  start_offset~ : Int64 = 0L,
) -> Array[PartitionPlan] raise PlanError {
  if start_offset < 0L {
    raise PlanError::InvalidOffset(start_offset)
  }
  let result = []
  for partition in 0..<self.partition_count {
    result.push(PartitionPlan::{
      partition,
      worker_id: self.owner(partition),
      start_offset,
    })
  }
  result
}

///|
fn JobSpec::has_route(
  self : JobSpec,
  source_partition : Int32,
  target_partition : Int32,
) -> Bool {
  self.routes.any(route => {
    route.source_partition() == source_partition &&
    route.target_partition() == target_partition
  })
}

///|
fn stable_delta_id(
  job_id : String,
  operator_id : String,
  source_partition : Int32,
  source_epoch : Int32,
  target_partition : Int32,
  target_epoch : Int32,
  events : ArrayView[@protocol.EventRecord],
) -> String {
  let material = job_id +
    ":" +
    operator_id +
    ":" +
    source_partition.to_string() +
    ":" +
    source_epoch.to_string() +
    ":" +
    target_partition.to_string() +
    ":" +
    target_epoch.to_string() +
    ":" +
    events.map(event => @json.to_json(event).stringify()).join(",")
  let mut hash : UInt64 = 14695981039346656037UL
  for byte in @utf8.encode(material) {
    hash = (hash ^ byte.to_uint64()) * 1099511628211UL
  }
  "delta-" + hash.to_string(radix=16)
}

///|
/// Build an explicitly routed DeltaBatch with a stable identity. The route
/// must be declared in the job topology before data can cross partitions.
pub fn JobSpec::delta(
  self : JobSpec,
  source_partition : Int32,
  source_epoch : Int32,
  target_partition : Int32,
  target_epoch : Int32,
  events : ArrayView[@protocol.EventRecord],
) -> @protocol.DeltaBatch raise PlanError {
  if source_partition < 0 || source_partition >= self.partition_count {
    raise PlanError::InvalidPartition(source_partition)
  }
  if target_partition < 0 || target_partition >= self.partition_count {
    raise PlanError::InvalidPartition(target_partition)
  }
  if source_epoch < 0 || target_epoch < 0 {
    raise PlanError::InvalidOffset(
      if source_epoch < 0 {
        source_epoch.to_int64()
      } else {
        target_epoch.to_int64()
      },
    )
  }
  if events.is_empty() {
    raise PlanError::InvalidOffset(0L)
  }
  if !self.has_route(source_partition, target_partition) {
    raise PlanError::MissingExchangeRoute(
      source=source_partition,
      target=target_partition,
    )
  }
  @protocol.DeltaBatch::new(
    stable_delta_id(
      self.job_id,
      self.operator_id,
      source_partition,
      source_epoch,
      target_partition,
      target_epoch,
      events,
    ),
    source_partition,
    source_epoch,
    target_partition,
    target_epoch,
    events.to_owned(),
  ) catch {
    _ => raise PlanError::InvalidOffset(0L)
  }
}

///|
/// Expand one operator output batch to every explicitly declared target. The
/// returned order is deterministic by target partition.
pub fn JobSpec::route_batch(
  self : JobSpec,
  source_partition : Int32,
  source_epoch : Int32,
  target_epoch : Int32,
  events : ArrayView[@protocol.EventRecord],
) -> Array[@protocol.DeltaBatch] raise PlanError {
  let targets = self.exchange_targets(source_partition)
  let result = []
  for target in targets {
    result.push(
      self.delta(
        source_partition,
        source_epoch,
        target.partition(),
        target_epoch,
        events,
      ),
    )
  }
  result
}

///|
pub extend PlanError with Debug::{to_repr}

///|
pub extend PlanError with Eq::{not_equal, equal}

///|
pub extend PartitionPlan with Debug::{to_repr}

///|
pub extend PartitionPlan with Eq::{not_equal, equal}

///|
pub extend RouteTarget with Debug::{to_repr}

///|
pub extend RouteTarget with Eq::{not_equal, equal}

///|
pub extend ExchangeRoute with Debug::{to_repr}

///|
pub extend ExchangeRoute with Eq::{not_equal, equal}

///|
pub extend ExchangeRoute with Compare::{op_lt, op_le, op_ge, compare, op_gt}

///|
pub extend ExchangeRoute with Hash::{hash, hash_combine}

///|
pub extend ExchangeRoute with ToJson::{to_json}

///|
pub extend ExchangeRoute with FromJson::{from_json}

///|
pub extend JobSpec with Debug::{to_repr}

///|
pub extend JobSpec with Eq::{not_equal, equal}
