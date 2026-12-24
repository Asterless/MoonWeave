///|
/// Errors raised while reconciling the durable Job and Coordinator stores.
/// Reconciliation is deliberately fail-closed: an epoch, lease, or frozen
/// plan conflict is never repaired by guessing.
#derive(Debug, Eq)
pub(all) suberror ReconciliationError {
  EmptyPath
  PathConflict
  EmptyTransactionId
  EmptyJobId
  Malformed
  UnsupportedVersion(Int32)
  IdentityMismatch
  AssignmentMismatch(Int32)
  MissingAssignment(Int32)
  MissingPlan(Int32)
  CursorRegression(Int32)
  CursorConflict(Int32)
  EpochMismatch(Int32)
  PhaseConflict(Int32)
  StaleIntent(String)
  UnknownTransaction(String)
  TransactionConflict(String)
  JobStore(JobStoreError)
  CoordinatorStore(CoordinatorStoreError)
  Wal(WalError)
}

///|
/// One target state for a partition. The record contains only monotone
/// cursors and the fenced lease identity; it is safe to apply repeatedly.
#derive(Debug, Eq, ToJson, FromJson)
struct ReconciliationPartition {
  partition : Int32
  worker_id : String
  epoch : Int32
  start_offset : Int64
  next_offset : Int64
  persisted_offset : Int64
  applied_offset : Int64
}

///|
/// Durable intent for fencing one failed Worker and moving all of its leases.
#derive(Debug, Eq, ToJson, FromJson)
struct WorkerRecoveryIntent {
  cluster_id : String
  coordinator_id : String
  old_worker_id : String
  old_incarnation : String
  replacement_worker_id : String
  replacement_incarnation : String
}

///|
#derive(Debug, Eq, ToJson, FromJson)
struct ReconciliationPlan {
  job_id : String
  partitions : Array[ReconciliationPartition]
  recovery : WorkerRecoveryIntent?
}

///|
/// The sidecar WAL is a tiny write-ahead intent log for operations that touch
/// both stores. It does not pretend to make two files atomic; an uncommitted
/// plan is replayed idempotently on the next startup.
#derive(Debug, Eq, ToJson, FromJson)
struct ReconciliationEntry {
  version : Int32
  kind : String
  transaction_id : String
  plan : ReconciliationPlan?
}

///|
priv struct ReconciliationLog {
  wal : Wal
  pending : Map[String, ReconciliationPlan]
  mut committed : Set[String]
}

///|
#derive(Debug, Eq)
pub(all) struct ReconciliationSummary {
  repaired_transactions : Int32
  recovered_transactions : Int32
  repaired_partitions : Int32
}

///|
pub fn ReconciliationSummary::repaired_transactions(
  self : ReconciliationSummary,
) -> Int32 {
  self.repaired_transactions
}

///|
pub fn ReconciliationSummary::recovered_transactions(
  self : ReconciliationSummary,
) -> Int32 {
  self.recovered_transactions
}

///|
pub fn ReconciliationSummary::repaired_partitions(
  self : ReconciliationSummary,
) -> Int32 {
  self.repaired_partitions
}

///|
fn reconciliation_key(transaction_id : String) -> String {
  transaction_id.length().to_string() + ":" + transaction_id
}

///|
fn validate_reconciliation_partition(
  value : ReconciliationPartition,
) -> Unit raise ReconciliationError {
  if value.partition < 0 ||
    value.worker_id.is_empty() ||
    value.epoch < 0 ||
    value.start_offset < 0L ||
    value.next_offset < value.start_offset ||
    value.persisted_offset < value.start_offset - 1L ||
    value.applied_offset < value.start_offset - 1L ||
    value.applied_offset > value.persisted_offset ||
    value.persisted_offset >= value.next_offset ||
    value.applied_offset >= value.next_offset {
    raise ReconciliationError::CursorConflict(value.partition)
  }
}

///|
fn validate_reconciliation_plan(
  plan : ReconciliationPlan,
) -> ReconciliationPlan raise ReconciliationError {
  if plan.job_id.is_empty() {
    raise ReconciliationError::EmptyJobId
  }
  let seen : Set[Int32] = Set([])
  let partitions = plan.partitions.copy()
  partitions.sort_by((left, right) => left.partition.compare(right.partition))
  for partition in partitions {
    validate_reconciliation_partition(partition)
    if !seen.insert_and_check(partition.partition) {
      raise ReconciliationError::TransactionConflict(
        reconciliation_key(partition.partition.to_string()),
      )
    }
  }
  let validated = ReconciliationPlan::{ ..plan, partitions, }
  if plan.recovery is Some(_) {
    validate_worker_recovery_intent(validated)
  }
  validated
}

///|
fn validate_worker_recovery_intent(
  plan : ReconciliationPlan,
) -> Unit raise ReconciliationError {
  guard plan.recovery is Some(intent) else { return }
  if intent.cluster_id.is_empty() ||
    intent.coordinator_id.is_empty() ||
    intent.old_worker_id.is_empty() ||
    intent.old_incarnation.is_empty() ||
    intent.replacement_worker_id.is_empty() ||
    intent.replacement_incarnation.is_empty() ||
    intent.old_worker_id == intent.replacement_worker_id ||
    plan.partitions.is_empty() {
    raise ReconciliationError::Malformed
  }
  ignore(
    @protocol.Incarnation::new(intent.old_incarnation) catch {
      _ => raise ReconciliationError::Malformed
    },
  )
  for item in plan.partitions {
    if item.worker_id != intent.replacement_worker_id ||
      item.epoch <= 0 ||
      item.next_offset != item.start_offset ||
      item.persisted_offset != item.start_offset - 1L ||
      item.applied_offset != item.start_offset - 1L {
      raise ReconciliationError::CursorConflict(item.partition)
    }
  }
}

///|
fn reconciliation_entry_prepare(
  transaction_id : String,
  plan : ReconciliationPlan,
) -> ReconciliationEntry {
  { version: 1, kind: "prepare", transaction_id, plan: Some(plan), }
}

///|
fn reconciliation_entry_commit(transaction_id : String) -> ReconciliationEntry {
  { version: 1, kind: "commit", transaction_id, plan: None, }
}

///|
fn install_reconciliation_entry(
  pending : Map[String, ReconciliationPlan],
  committed : Set[String],
  entry : ReconciliationEntry,
) -> Unit raise ReconciliationError {
  if entry.version != 1 {
    raise ReconciliationError::UnsupportedVersion(entry.version)
  }
  if entry.transaction_id.is_empty() {
    raise ReconciliationError::EmptyTransactionId
  }
  let key = reconciliation_key(entry.transaction_id)
  match entry.kind {
    "prepare" => {
      guard entry.plan is Some(raw_plan) else {
        raise ReconciliationError::Malformed
      }
      let plan = validate_reconciliation_plan(raw_plan)
      if committed.contains(entry.transaction_id) {
        raise ReconciliationError::TransactionConflict(key)
      }
      match pending.get(entry.transaction_id) {
        Some(previous) if previous != plan =>
          raise ReconciliationError::TransactionConflict(key)
        _ => pending[entry.transaction_id] = plan
      }
    }
    "commit" => {
      if entry.plan is Some(_) {
        raise ReconciliationError::Malformed
      }
      if committed.contains(entry.transaction_id) {
        return
      }
      guard pending.contains(entry.transaction_id) else {
        raise ReconciliationError::UnknownTransaction(key)
      }
      pending.remove(entry.transaction_id)
      committed.insert(entry.transaction_id)
    }
    _ => raise ReconciliationError::Malformed
  }
}

///|
async fn ReconciliationLog::open(
  path : String,
  maximum_bytes? : Int64,
) -> ReconciliationLog raise ReconciliationError {
  if path.is_empty() {
    raise ReconciliationError::EmptyPath
  }
  let (wal, replay) = Wal::open(path, maximum_bytes?) catch {
    error => raise ReconciliationError::Wal(error)
  }
  errdefer wal.close()
  let pending : Map[String, ReconciliationPlan] = Map([])
  let committed : Set[String] = Set([])
  for encoded in replay.records() {
    let text = @utf8.decode(encoded) catch {
      _ => raise ReconciliationError::Malformed
    }
    let json = @json.parse(text) catch {
      _ => raise ReconciliationError::Malformed
    }
    let entry : ReconciliationEntry = @json.from_json(json) catch {
      _ => raise ReconciliationError::Malformed
    }
    install_reconciliation_entry(pending, committed, entry)
  }
  { wal, pending, committed, }
}

///|
fn ReconciliationLog::close(self : ReconciliationLog) -> Unit {
  self.wal.close()
}

///|
/// Remove completed transactions while retaining every prepared intent that
/// still needs replay. A completed transaction has already been applied to
/// both stores, so its commit marker carries no recovery value. The rewrite is
/// atomic under the sidecar WAL lock; in-memory committed state is cleared only
/// after the replacement is installed successfully.
async fn ReconciliationLog::compact(
  self : ReconciliationLog,
) -> Unit raise ReconciliationError {
  let entries : Array[Bytes] = []
  for transaction_id in self.pending_ids() {
    guard self.pending.get(transaction_id) is Some(plan) else {
      raise ReconciliationError::Malformed
    }
    entries.push(
      @utf8.encode(
        @json.to_json(reconciliation_entry_prepare(transaction_id, plan)).stringify(),
      ),
    )
  }
  self.wal.rewrite(entries[:]) catch {
    error => raise ReconciliationError::Wal(error)
  }
  self.committed = Set([])
}

///|
fn ReconciliationLog::pending_ids(self : ReconciliationLog) -> Array[String] {
  let ids = self.pending.keys().to_array()
  ids.sort()
  ids
}

///|
fn reconciliation_plan_id(plan : ReconciliationPlan) -> String {
  let material = @json.to_json(plan).stringify()
  let mut hash : UInt64 = 14695981039346656037UL
  for byte in @utf8.encode(material) {
    hash = (hash ^ byte.to_uint64()) * 1099511628211UL
  }
  "reconcile-" + hash.to_string(radix=16)
}

///|
/// Allocate a fresh transaction identity even when an identical repair plan
/// is needed again later. The WAL offset is monotone for this sidecar, while
/// the plan digest makes the intent auditable.
fn ReconciliationLog::transaction_id(
  self : ReconciliationLog,
  plan : ReconciliationPlan,
) -> String {
  reconciliation_plan_id(plan) + "-" + self.wal.write_offset().to_string()
}

///|
async fn ReconciliationLog::prepare(
  self : ReconciliationLog,
  transaction_id : String,
  plan : ReconciliationPlan,
) -> Unit raise ReconciliationError {
  let plan = validate_reconciliation_plan(plan)
  let entry = reconciliation_entry_prepare(transaction_id, plan)
  ignore(
    self.wal.append(@utf8.encode(@json.to_json(entry).stringify())) catch {
      error => raise ReconciliationError::Wal(error)
    },
  )
  install_reconciliation_entry(self.pending, self.committed, entry)
}

///|
async fn ReconciliationLog::commit(
  self : ReconciliationLog,
  transaction_id : String,
) -> Unit raise ReconciliationError {
  let entry = reconciliation_entry_commit(transaction_id)
  ignore(
    self.wal.append(@utf8.encode(@json.to_json(entry).stringify())) catch {
      error => raise ReconciliationError::Wal(error)
    },
  )
  install_reconciliation_entry(self.pending, self.committed, entry)
}

///|
pub extend ReconciliationError with Debug::{to_repr}

///|
pub extend ReconciliationError with Eq::{not_equal, equal}

///|
pub extend ReconciliationPartition with Debug::{to_repr}

///|
pub extend ReconciliationPartition with Eq::{not_equal, equal}

///|
pub extend ReconciliationPartition with ToJson::{to_json}

///|
pub extend ReconciliationPartition with FromJson::{from_json}

///|
pub extend WorkerRecoveryIntent with Debug::{to_repr}

///|
pub extend WorkerRecoveryIntent with Eq::{not_equal, equal}

///|
pub extend WorkerRecoveryIntent with ToJson::{to_json}

///|
pub extend WorkerRecoveryIntent with FromJson::{from_json}

///|
pub extend ReconciliationPlan with Debug::{to_repr}

///|
pub extend ReconciliationPlan with Eq::{not_equal, equal}

///|
pub extend ReconciliationPlan with ToJson::{to_json}

///|
pub extend ReconciliationPlan with FromJson::{from_json}

///|
pub extend ReconciliationEntry with Debug::{to_repr}

///|
pub extend ReconciliationEntry with Eq::{not_equal, equal}

///|
pub extend ReconciliationEntry with ToJson::{to_json}

///|
pub extend ReconciliationEntry with FromJson::{from_json}

///|
pub extend ReconciliationSummary with Debug::{to_repr}

///|
pub extend ReconciliationSummary with Eq::{not_equal, equal}
