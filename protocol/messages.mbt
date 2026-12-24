///|
/// Errors raised while decoding a typed payload carried by a valid frame.
#derive(Debug, Eq)
pub(all) suberror MessageError {
  Malformed
  WrongKind(expected~ : FrameKind, actual~ : FrameKind)
  Protocol(ProtocolError)
}

///|
/// A causal event record used on the first data-plane workload.
#derive(Debug, Eq, ToJson)
pub(all) struct EventRecord {
  id : @causal.EventId
  parents : Array[@causal.EventId]
  key : String
  payload : Json
  /// Event-time in milliseconds. `None` is retained for legacy operators;
  /// event-time operators reject records without a timestamp.
  event_time : Int64?
  /// Logical input identity used by multi-input operators. Ordinary records
  /// use `main`; join inputs use explicit identities such as `left`/`right`.
  input_id : String
}

///|
#derive(FromJson)
struct EventRecordJson {
  id : @causal.EventId
  parents : Array[@causal.EventId]
  key : String
  payload : Json
  event_time : Int64?
  input_id : String?
}

///|
/// JSON uses the same default logical input as the public constructor.
pub impl FromJson for EventRecord with fn from_json(json, path) {
  let value : EventRecordJson = @json.from_json(json, path~)
  EventRecord::new(
    value.id,
    value.parents,
    value.key,
    value.payload,
    event_time?=value.event_time,
    input_id=value.input_id.unwrap_or("main"),
  ) catch {
    error => raise @json.JsonDecodeError((path, @debug.to_string(error)))
  }
}

///|
pub fn EventRecord::new(
  id : @causal.EventId,
  parents : ArrayView[@causal.EventId],
  key : String,
  payload : Json,
  event_time? : Int64,
  input_id~ : String = "main",
) -> EventRecord raise ProtocolError {
  if input_id.is_empty() {
    raise ProtocolError::InvalidFrameField
  }
  match event_time {
    Some(value) if value < 0L => raise ProtocolError::InvalidOffset(value)
    _ => ()
  }
  let event = @causal.Event::new(id, parents, key, payload) catch {
    error => raise ProtocolError::Causal(error)
  }
  {
    id: event.id(),
    parents: event.parents().to_owned(),
    key: event.key(),
    payload: event.payload(),
    event_time,
    input_id,
  }
}

///|
#derive(Eq, ToJson, FromJson)
pub(all) struct DriverSubmit {
  submission_id : String
  job : Json
  auth_token : String?
}

///|
/// Keep shared credentials out of diagnostics while retaining useful submit
/// metadata for protocol debugging.
pub impl Debug for DriverSubmit with fn to_repr(self) {
  @debug.Repr::record(
    Map([
      ("submission_id", Repr(self.submission_id)),
      ("job", Repr(self.job)),
      ("auth_token", Repr(self.auth_token.map(_ => "<redacted>"))),
    ]),
  )
}

///|
pub fn DriverSubmit::new(
  submission_id : String,
  job : Json,
  auth_token? : String,
) -> DriverSubmit raise ProtocolError {
  if submission_id.is_empty() {
    raise ProtocolError::InvalidFrameField
  }
  match auth_token {
    Some(token) if token.is_empty() => raise ProtocolError::InvalidFrameField
    _ => ()
  }
  { submission_id, job, auth_token, }
}

///|
pub fn DriverSubmit::submission_id(self : DriverSubmit) -> String {
  self.submission_id
}

///|
pub fn DriverSubmit::job(self : DriverSubmit) -> Json {
  self.job
}

///|
/// Optional shared-secret credential used to authenticate the Driver control
/// connection before its session is admitted.
pub fn DriverSubmit::auth_token(self : DriverSubmit) -> String? {
  self.auth_token
}

///|
pub fn DriverSubmit::to_payload(self : DriverSubmit) -> String {
  encode_payload(self)
}

///|
pub fn DriverSubmit::from_payload(
  text : String,
) -> DriverSubmit raise MessageError {
  let value : DriverSubmit = decode_payload(text)
  DriverSubmit::new(
    value.submission_id,
    value.job,
    auth_token?=value.auth_token,
  ) catch {
    error => raise MessageError::Protocol(error)
  }
}

///|
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct DriverCommand {
  command : String
  payload : Json?
}

///|
pub fn DriverCommand::new(
  command : String,
  payload? : Json,
) -> DriverCommand raise ProtocolError {
  if command.is_empty() {
    raise ProtocolError::InvalidFrameField
  }
  { command, payload, }
}

///|
pub fn DriverCommand::command(self : DriverCommand) -> String {
  self.command
}

///|
pub fn DriverCommand::payload(self : DriverCommand) -> Json? {
  self.payload
}

///|
pub fn DriverCommand::to_payload(self : DriverCommand) -> String {
  encode_payload(self)
}

///|
pub fn DriverCommand::from_payload(
  text : String,
) -> DriverCommand raise MessageError {
  let value : DriverCommand = decode_payload(text)
  DriverCommand::new(value.command, payload?=value.payload) catch {
    error => raise MessageError::Protocol(error)
  }
}

///|
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct DriverStatus {
  submission_id : String
  job_id : String
  plan_digest : String
  phase : String
  accepted_events : Int64
  failure : String?
  paused : Bool
  parallelism : Int32
}

///|
pub fn DriverStatus::new(
  submission_id : String,
  job_id : String,
  plan_digest : String,
  phase : String,
  accepted_events : Int64,
  failure : String?,
  paused~ : Bool = false,
  parallelism~ : Int32 = 1,
) -> DriverStatus {
  {
    submission_id,
    job_id,
    plan_digest,
    phase,
    accepted_events,
    failure,
    paused,
    parallelism,
  }
}

///|
pub fn DriverStatus::is_paused(self : DriverStatus) -> Bool {
  self.paused
}

///|
pub fn DriverStatus::submission_id(self : DriverStatus) -> String {
  self.submission_id
}

///|
pub fn DriverStatus::job_id(self : DriverStatus) -> String {
  self.job_id
}

///|
pub fn DriverStatus::plan_digest(self : DriverStatus) -> String {
  self.plan_digest
}

///|
pub fn DriverStatus::phase(self : DriverStatus) -> String {
  self.phase
}

///|
pub fn DriverStatus::accepted_events(self : DriverStatus) -> Int64 {
  self.accepted_events
}

///|
pub fn DriverStatus::failure(self : DriverStatus) -> String? {
  self.failure
}

///|
pub fn DriverStatus::to_payload(self : DriverStatus) -> String {
  encode_payload(self)
}

///|
pub fn DriverStatus::from_payload(
  text : String,
) -> DriverStatus raise MessageError {
  let value : DriverStatus = decode_payload(text)
  if value.submission_id.is_empty() ||
    value.job_id.is_empty() ||
    value.plan_digest.is_empty() ||
    value.accepted_events < 0L {
    raise MessageError::Malformed
  }
  match value.phase {
    "Created" | "Running" | "Draining" | "Succeeded" | "Failed" | "Cancelled" =>
      ()
    _ => raise MessageError::Malformed
  }
  value
}

///|
/// Application rejection is separate from a terminal execution failure.
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct DriverReply {
  request_id : String
  result : Result[DriverStatus, String]
}

///|
pub fn DriverReply::to_payload(self : DriverReply) -> String {
  encode_payload(self)
}

///|
pub fn DriverReply::from_payload(
  text : String,
) -> DriverReply raise MessageError {
  let value : DriverReply = decode_payload(text)
  if value.request_id.is_empty() {
    raise MessageError::Malformed
  }
  match value.result {
    Ok(status) => ignore(DriverStatus::from_payload(status.to_payload()))
    Err("") => raise MessageError::Malformed
    Err(_) => ()
  }
  value
}

///|
pub fn EventRecord::id(self : EventRecord) -> @causal.EventId {
  self.id
}

///|
pub fn EventRecord::parents(self : EventRecord) -> ArrayView[@causal.EventId] {
  self.parents[:]
}

///|
pub fn EventRecord::key(self : EventRecord) -> String {
  self.key
}

///|
pub fn EventRecord::payload(self : EventRecord) -> Json {
  self.payload
}

///|
pub fn EventRecord::event_time(self : EventRecord) -> Int64? {
  self.event_time
}

///|
pub fn EventRecord::input_id(self : EventRecord) -> String {
  self.input_id
}

///|
pub fn EventRecord::to_event(
  self : EventRecord,
) -> @causal.Event[Json] raise ProtocolError {
  @causal.Event::new(self.id, self.parents[:], self.key, self.payload) catch {
    error => raise ProtocolError::Causal(error)
  }
}

///|
#derive(Eq, ToJson, FromJson)
pub(all) struct Hello {
  worker_id : String
  job_id : String?
  incarnation : String
  capabilities : Array[String]
  last_session_id : String?
  requested_partition : Int32?
  auth_token : String?
}

///|
/// Shared credentials are intentionally redacted from Hello diagnostics.
pub impl Debug for Hello with fn to_repr(self) {
  @debug.Repr::record(
    Map([
      ("worker_id", Repr(self.worker_id)),
      ("job_id", Repr(self.job_id)),
      ("incarnation", Repr(self.incarnation)),
      ("capabilities", Repr(self.capabilities)),
      ("last_session_id", Repr(self.last_session_id)),
      ("requested_partition", Repr(self.requested_partition)),
      ("auth_token", Repr(self.auth_token.map(_ => "<redacted>"))),
    ]),
  )
}

///|
pub fn Hello::new(
  worker_id : String,
  incarnation : String,
  capabilities : Array[String],
  last_session_id? : String,
  requested_partition? : Int32,
  auth_token? : String,
  job_id? : String,
) -> Hello raise ProtocolError {
  if worker_id.is_empty() {
    raise ProtocolError::EmptyWorkerId
  }
  if incarnation.is_empty() {
    raise ProtocolError::EmptyIncarnation
  }
  if job_id == Some("") {
    raise ProtocolError::InvalidFrameField
  }
  match requested_partition {
    Some(partition) if partition < 0 => raise ProtocolError::UnknownAssignment
    _ => ()
  }
  match auth_token {
    Some(token) if token.is_empty() => raise ProtocolError::InvalidFrameField
    _ => ()
  }
  {
    worker_id,
    job_id,
    incarnation,
    capabilities,
    last_session_id,
    requested_partition,
    auth_token,
  }
}

///|
pub fn Hello::worker_id(self : Hello) -> String {
  self.worker_id
}

///|
pub fn Hello::job_id(self : Hello) -> String? {
  self.job_id
}

///|
pub fn Hello::incarnation(self : Hello) -> String {
  self.incarnation
}

///|
pub fn Hello::capabilities(self : Hello) -> ArrayView[String] {
  self.capabilities[:]
}

///|
pub fn Hello::last_session_id(self : Hello) -> String? {
  self.last_session_id
}

///|
/// Optional partition hint used when one Worker process owns multiple
/// independent transport sessions. A missing hint preserves legacy routing.
pub fn Hello::requested_partition(self : Hello) -> Int32? {
  self.requested_partition
}

///|
/// Optional shared-secret credential for deployments that enable connection
/// authentication. TLS should still be used when the network is untrusted.
pub fn Hello::auth_token(self : Hello) -> String? {
  self.auth_token
}

///|
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct AssignmentSpec {
  partition : Int32
  epoch : Int32
  incarnation : String
  start_offset : Int64
}

///|
pub fn AssignmentSpec::new(
  partition : Int32,
  epoch : Int32,
  incarnation : String,
  start_offset~ : Int64 = 0L,
) -> AssignmentSpec raise ProtocolError {
  if partition < 0 {
    raise ProtocolError::UnknownAssignment
  }
  if epoch < 0 {
    raise ProtocolError::InvalidEpoch(epoch)
  }
  if incarnation.is_empty() {
    raise ProtocolError::EmptyIncarnation
  }
  if start_offset < 0L {
    raise ProtocolError::InvalidOffset(start_offset)
  }
  { partition, epoch, incarnation, start_offset, }
}

///|
pub fn AssignmentSpec::partition(self : AssignmentSpec) -> Int32 {
  self.partition
}

///|
pub fn AssignmentSpec::epoch(self : AssignmentSpec) -> Int32 {
  self.epoch
}

///|
pub fn AssignmentSpec::incarnation(self : AssignmentSpec) -> String {
  self.incarnation
}

///|
pub fn AssignmentSpec::start_offset(self : AssignmentSpec) -> Int64 {
  self.start_offset
}

///|
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct Welcome {
  session_id : String
  assignment : AssignmentSpec?
}

///|
pub fn Welcome::new(
  session_id : String,
  assignment? : AssignmentSpec,
) -> Welcome raise ProtocolError {
  if session_id.is_empty() {
    raise ProtocolError::InvalidFrameField
  }
  { session_id, assignment, }
}

///|
pub fn Welcome::session_id(self : Welcome) -> String {
  self.session_id
}

///|
pub fn Welcome::assignment(self : Welcome) -> AssignmentSpec? {
  self.assignment
}

///|
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct Resume {
  partition : Int32
  epoch : Int32
  persisted_offset : Int64
}

///|
pub fn Resume::new(
  partition : Int32,
  epoch : Int32,
  persisted_offset : Int64,
) -> Resume raise ProtocolError {
  if partition < 0 {
    raise ProtocolError::UnknownAssignment
  }
  if epoch < 0 {
    raise ProtocolError::InvalidEpoch(epoch)
  }
  if persisted_offset < -1L {
    raise ProtocolError::InvalidOffset(persisted_offset)
  }
  { partition, epoch, persisted_offset, }
}

///|
pub fn Resume::partition(self : Resume) -> Int32 {
  self.partition
}

///|
pub fn Resume::epoch(self : Resume) -> Int32 {
  self.epoch
}

///|
pub fn Resume::persisted_offset(self : Resume) -> Int64 {
  self.persisted_offset
}

///|
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct EventBatch {
  partition : Int32
  epoch : Int32
  first_offset : Int64
  events : Array[EventRecord]
}

///|
pub fn EventBatch::new(
  partition : Int32,
  epoch : Int32,
  first_offset : Int64,
  events : Array[EventRecord],
) -> EventBatch raise ProtocolError {
  if events.is_empty() {
    raise ProtocolError::EmptyBatch
  }
  if partition < 0 ||
    epoch < 0 ||
    first_offset < 0L ||
    events.length().to_int64() > 9223372036854775807L - first_offset {
    raise ProtocolError::InvalidBatchOffset
  }
  { partition, epoch, first_offset, events, }
}

///|
pub fn EventBatch::partition(self : EventBatch) -> Int32 {
  self.partition
}

///|
pub fn EventBatch::epoch(self : EventBatch) -> Int32 {
  self.epoch
}

///|
pub fn EventBatch::first_offset(self : EventBatch) -> Int64 {
  self.first_offset
}

///|
pub fn EventBatch::events(self : EventBatch) -> ArrayView[EventRecord] {
  self.events[:]
}

///|
pub fn EventBatch::end_offset(self : EventBatch) -> Int64 {
  self.first_offset + self.events.length().to_int64() - 1L
}

///|
/// A derived event transfer between different Worker assignments. It has its
/// own idempotence domain (the enclosing frame message ID), so it does not
/// consume the target assignment's source offset cursor.
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct DeltaBatch {
  delta_id : String
  source_partition : Int32
  source_epoch : Int32
  target_partition : Int32
  target_epoch : Int32
  events : Array[EventRecord]
}

///|
pub fn DeltaBatch::new(
  delta_id : String,
  source_partition : Int32,
  source_epoch : Int32,
  target_partition : Int32,
  target_epoch : Int32,
  events : Array[EventRecord],
) -> DeltaBatch raise ProtocolError {
  if delta_id.is_empty() {
    raise ProtocolError::InvalidDeltaId
  }
  if source_partition < 0 ||
    target_partition < 0 ||
    source_epoch < 0 ||
    target_epoch < 0 ||
    events.is_empty() {
    raise ProtocolError::InvalidBatchOffset
  }
  {
    delta_id,
    source_partition,
    source_epoch,
    target_partition,
    target_epoch,
    events,
  }
}

///|
pub fn DeltaBatch::delta_id(self : DeltaBatch) -> String {
  self.delta_id
}

///|
pub fn DeltaBatch::source_partition(self : DeltaBatch) -> Int32 {
  self.source_partition
}

///|
pub fn DeltaBatch::source_epoch(self : DeltaBatch) -> Int32 {
  self.source_epoch
}

///|
pub fn DeltaBatch::target_partition(self : DeltaBatch) -> Int32 {
  self.target_partition
}

///|
pub fn DeltaBatch::target_epoch(self : DeltaBatch) -> Int32 {
  self.target_epoch
}

///|
pub fn DeltaBatch::events(self : DeltaBatch) -> ArrayView[EventRecord] {
  self.events[:]
}

///|
/// A monotone event-time frontier for one assignment. Watermarks are control
/// records, not source offsets, and therefore do not consume the input offset
/// cursor. `Int64::MAX` is the end-of-input flush marker.
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct Watermark {
  partition : Int32
  epoch : Int32
  timestamp : Int64
}

///|
pub fn Watermark::new(
  partition : Int32,
  epoch : Int32,
  timestamp : Int64,
) -> Watermark raise ProtocolError {
  if partition < 0 || epoch < 0 || timestamp < 0L {
    raise ProtocolError::InvalidFrameField
  }
  { partition, epoch, timestamp, }
}

///|
pub fn Watermark::partition(self : Watermark) -> Int32 {
  self.partition
}

///|
pub fn Watermark::epoch(self : Watermark) -> Int32 {
  self.epoch
}

///|
pub fn Watermark::timestamp(self : Watermark) -> Int64 {
  self.timestamp
}

///|
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct Credit {
  partition : Int32
  epoch : Int32
  events : Int64
  bytes : Int64
}

///|
pub fn Credit::new(
  partition : Int32,
  epoch : Int32,
  events : Int64,
  bytes : Int64,
) -> Credit raise ProtocolError {
  if partition < 0 ||
    epoch < 0 ||
    events < 0L ||
    bytes < 0L ||
    (events == 0L && bytes == 0L) {
    raise ProtocolError::InvalidCredit
  }
  { partition, epoch, events, bytes, }
}

///|
pub fn Credit::partition(self : Credit) -> Int32 {
  self.partition
}

///|
pub fn Credit::epoch(self : Credit) -> Int32 {
  self.epoch
}

///|
pub fn Credit::events(self : Credit) -> Int64 {
  self.events
}

///|
pub fn Credit::bytes(self : Credit) -> Int64 {
  self.bytes
}

///|
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct AckPersisted {
  partition : Int32
  epoch : Int32
  offset : Int64
}

///|
pub fn AckPersisted::new(
  partition : Int32,
  epoch : Int32,
  offset : Int64,
) -> AckPersisted raise ProtocolError {
  if partition < 0 || epoch < 0 || offset < -1L {
    raise ProtocolError::InvalidOffset(offset)
  }
  { partition, epoch, offset, }
}

///|
pub fn AckPersisted::partition(self : AckPersisted) -> Int32 {
  self.partition
}

///|
pub fn AckPersisted::epoch(self : AckPersisted) -> Int32 {
  self.epoch
}

///|
pub fn AckPersisted::offset(self : AckPersisted) -> Int64 {
  self.offset
}

///|
/// Acknowledgement for one cross-Worker delta frame.
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct DeltaAck {
  delta_id : String
  target_partition : Int32
  target_epoch : Int32
}

///|
pub fn DeltaAck::new(
  delta_id : String,
  target_partition : Int32,
  target_epoch : Int32,
) -> DeltaAck raise ProtocolError {
  if delta_id.is_empty() {
    raise ProtocolError::InvalidDeltaId
  }
  if target_partition < 0 {
    raise ProtocolError::UnknownAssignment
  }
  if target_epoch < 0 {
    raise ProtocolError::InvalidEpoch(target_epoch)
  }
  { delta_id, target_partition, target_epoch, }
}

///|
pub fn DeltaAck::delta_id(self : DeltaAck) -> String {
  self.delta_id
}

///|
pub fn DeltaAck::target_partition(self : DeltaAck) -> Int32 {
  self.target_partition
}

///|
pub fn DeltaAck::target_epoch(self : DeltaAck) -> Int32 {
  self.target_epoch
}

///|
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct Heartbeat {
  partition : Int32
  epoch : Int32
  queue_depth : Int32
  persisted_offset : Int64
}

///|
pub fn Heartbeat::new(
  partition : Int32,
  epoch : Int32,
  queue_depth : Int32,
  persisted_offset : Int64,
) -> Heartbeat raise ProtocolError {
  if partition < 0 || epoch < 0 || queue_depth < 0 || persisted_offset < -1L {
    raise ProtocolError::InvalidFrameField
  }
  { partition, epoch, queue_depth, persisted_offset, }
}

///|
pub fn Heartbeat::partition(self : Heartbeat) -> Int32 {
  self.partition
}

///|
pub fn Heartbeat::epoch(self : Heartbeat) -> Int32 {
  self.epoch
}

///|
pub fn Heartbeat::queue_depth(self : Heartbeat) -> Int32 {
  self.queue_depth
}

///|
pub fn Heartbeat::persisted_offset(self : Heartbeat) -> Int64 {
  self.persisted_offset
}

///|
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct Progress {
  partition : Int32
  epoch : Int32
  persisted_offset : Int64
  applied_offset : Int64
  frontier_digest : String
  watermark : Int64?
}

///|
pub fn Progress::new(
  partition : Int32,
  epoch : Int32,
  persisted_offset : Int64,
  applied_offset : Int64,
  frontier_digest : String,
  watermark? : Int64,
) -> Progress raise ProtocolError {
  if partition < 0 ||
    epoch < 0 ||
    persisted_offset < -1L ||
    applied_offset < -1L ||
    applied_offset > persisted_offset ||
    frontier_digest.is_empty() ||
    watermark.unwrap_or(-1L) < -1L {
    raise ProtocolError::InvalidFrameField
  }
  {
    partition,
    epoch,
    persisted_offset,
    applied_offset,
    frontier_digest,
    watermark,
  }
}

///|
pub fn Progress::partition(self : Progress) -> Int32 {
  self.partition
}

///|
pub fn Progress::epoch(self : Progress) -> Int32 {
  self.epoch
}

///|
pub fn Progress::persisted_offset(self : Progress) -> Int64 {
  self.persisted_offset
}

///|
pub fn Progress::applied_offset(self : Progress) -> Int64 {
  self.applied_offset
}

///|
pub fn Progress::frontier_digest(self : Progress) -> String {
  self.frontier_digest
}

///|
/// Ask one worker to prove progress for a query obligation.
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct Probe {
  query_id : String
  partition : Int32
  epoch : Int32
  target_offset : Int64
}

///|
pub fn Probe::new(
  query_id : String,
  partition : Int32,
  epoch : Int32,
  target_offset : Int64,
) -> Probe raise ProtocolError {
  if query_id.is_empty() {
    raise ProtocolError::InvalidQueryId
  }
  if partition < 0 {
    raise ProtocolError::UnknownAssignment
  }
  if epoch < 0 {
    raise ProtocolError::InvalidEpoch(epoch)
  }
  if target_offset < -1L {
    raise ProtocolError::InvalidOffset(target_offset)
  }
  { query_id, partition, epoch, target_offset, }
}

///|
pub fn Probe::query_id(self : Probe) -> String {
  self.query_id
}

///|
pub fn Probe::partition(self : Probe) -> Int32 {
  self.partition
}

///|
pub fn Probe::epoch(self : Probe) -> Int32 {
  self.epoch
}

///|
pub fn Probe::target_offset(self : Probe) -> Int64 {
  self.target_offset
}

///|
/// Evidence returned by a worker for one probe.
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct ProbeReply {
  query_id : String
  partition : Int32
  epoch : Int32
  reached_offset : Int64
  frontier_digest : String
}

///|
pub fn ProbeReply::new(
  query_id : String,
  partition : Int32,
  epoch : Int32,
  reached_offset : Int64,
  frontier_digest : String,
) -> ProbeReply raise ProtocolError {
  if query_id.is_empty() {
    raise ProtocolError::InvalidQueryId
  }
  if partition < 0 {
    raise ProtocolError::UnknownAssignment
  }
  if epoch < 0 {
    raise ProtocolError::InvalidEpoch(epoch)
  }
  if reached_offset < -1L {
    raise ProtocolError::InvalidOffset(reached_offset)
  }
  if frontier_digest.is_empty() {
    raise ProtocolError::InvalidDigest
  }
  { query_id, partition, epoch, reached_offset, frontier_digest, }
}

///|
pub fn ProbeReply::query_id(self : ProbeReply) -> String {
  self.query_id
}

///|
pub fn ProbeReply::partition(self : ProbeReply) -> Int32 {
  self.partition
}

///|
pub fn ProbeReply::epoch(self : ProbeReply) -> Int32 {
  self.epoch
}

///|
pub fn ProbeReply::reached_offset(self : ProbeReply) -> Int64 {
  self.reached_offset
}

///|
pub fn ProbeReply::frontier_digest(self : ProbeReply) -> String {
  self.frontier_digest
}

///|
/// Confirm that a query obligation is closed at a verified frontier.
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct Seal {
  query_id : String
  partition : Int32
  epoch : Int32
  sealed_offset : Int64
  frontier_digest : String
}

///|
pub fn Seal::new(
  query_id : String,
  partition : Int32,
  epoch : Int32,
  sealed_offset : Int64,
  frontier_digest : String,
) -> Seal raise ProtocolError {
  if query_id.is_empty() {
    raise ProtocolError::InvalidQueryId
  }
  if partition < 0 {
    raise ProtocolError::UnknownAssignment
  }
  if epoch < 0 {
    raise ProtocolError::InvalidEpoch(epoch)
  }
  if sealed_offset < -1L {
    raise ProtocolError::InvalidOffset(sealed_offset)
  }
  if frontier_digest.is_empty() {
    raise ProtocolError::InvalidDigest
  }
  { query_id, partition, epoch, sealed_offset, frontier_digest, }
}

///|
pub fn Seal::query_id(self : Seal) -> String {
  self.query_id
}

///|
pub fn Seal::partition(self : Seal) -> Int32 {
  self.partition
}

///|
pub fn Seal::epoch(self : Seal) -> Int32 {
  self.epoch
}

///|
pub fn Seal::sealed_offset(self : Seal) -> Int64 {
  self.sealed_offset
}

///|
pub fn Seal::frontier_digest(self : Seal) -> String {
  self.frontier_digest
}

///|
fn[T : ToJson] encode_payload(value : T) -> String {
  @json.to_json(value).stringify()
}

///|
fn[T : FromJson] decode_payload(text : String) -> T raise MessageError {
  let json = @json.parse(text) catch { _ => raise MessageError::Malformed }
  @json.from_json(json) catch {
    _ => raise MessageError::Malformed
  }
}

///|
fn protocol_error(error : ProtocolError) -> MessageError {
  MessageError::Protocol(error)
}

///|
fn validate_event_record(value : EventRecord) -> EventRecord raise MessageError {
  EventRecord::new(
    value.id,
    value.parents[:],
    value.key,
    value.payload,
    event_time?=value.event_time,
    input_id=value.input_id,
  ) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn Hello::to_payload(self : Hello) -> String {
  encode_payload(self)
}

///|
pub fn Hello::from_payload(text : String) -> Hello raise MessageError {
  let value : Hello = decode_payload(text)
  Hello::new(
    value.worker_id,
    value.incarnation,
    value.capabilities,
    last_session_id?=value.last_session_id,
    requested_partition?=value.requested_partition,
    auth_token?=value.auth_token,
    job_id?=value.job_id,
  ) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn Welcome::to_payload(self : Welcome) -> String {
  encode_payload(self)
}

///|
pub fn Welcome::from_payload(text : String) -> Welcome raise MessageError {
  let value : Welcome = decode_payload(text)
  let assignment = match value.assignment {
    None => None
    Some(spec) =>
      Some(
        AssignmentSpec::new(
          spec.partition,
          spec.epoch,
          spec.incarnation,
          start_offset=spec.start_offset,
        ) catch {
          error => raise protocol_error(error)
        },
      )
  }
  Welcome::new(value.session_id, assignment?) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn AssignmentSpec::to_payload(self : AssignmentSpec) -> String {
  encode_payload(self)
}

///|
pub fn AssignmentSpec::from_payload(
  text : String,
) -> AssignmentSpec raise MessageError {
  let value : AssignmentSpec = decode_payload(text)
  AssignmentSpec::new(
    value.partition,
    value.epoch,
    value.incarnation,
    start_offset=value.start_offset,
  ) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn Resume::to_payload(self : Resume) -> String {
  encode_payload(self)
}

///|
pub fn Resume::from_payload(text : String) -> Resume raise MessageError {
  let value : Resume = decode_payload(text)
  Resume::new(value.partition, value.epoch, value.persisted_offset) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn EventBatch::to_payload(self : EventBatch) -> String {
  encode_payload(self)
}

///|
pub fn EventBatch::from_payload(text : String) -> EventBatch raise MessageError {
  let value : EventBatch = decode_payload(text)
  let events = value.events.map(validate_event_record)
  EventBatch::new(value.partition, value.epoch, value.first_offset, events) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn DeltaBatch::to_payload(self : DeltaBatch) -> String {
  encode_payload(self)
}

///|
pub fn DeltaBatch::from_payload(text : String) -> DeltaBatch raise MessageError {
  let value : DeltaBatch = decode_payload(text)
  let events = value.events.map(validate_event_record)
  DeltaBatch::new(
    value.delta_id,
    value.source_partition,
    value.source_epoch,
    value.target_partition,
    value.target_epoch,
    events,
  ) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn Watermark::to_payload(self : Watermark) -> String {
  encode_payload(self)
}

///|
pub fn Watermark::from_payload(text : String) -> Watermark raise MessageError {
  let value : Watermark = decode_payload(text)
  Watermark::new(value.partition, value.epoch, value.timestamp) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn Credit::to_payload(self : Credit) -> String {
  encode_payload(self)
}

///|
pub fn Credit::from_payload(text : String) -> Credit raise MessageError {
  let value : Credit = decode_payload(text)
  Credit::new(value.partition, value.epoch, value.events, value.bytes) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn AckPersisted::to_payload(self : AckPersisted) -> String {
  encode_payload(self)
}

///|
pub fn AckPersisted::from_payload(
  text : String,
) -> AckPersisted raise MessageError {
  let value : AckPersisted = decode_payload(text)
  AckPersisted::new(value.partition, value.epoch, value.offset) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn DeltaAck::to_payload(self : DeltaAck) -> String {
  encode_payload(self)
}

///|
pub fn DeltaAck::from_payload(text : String) -> DeltaAck raise MessageError {
  let value : DeltaAck = decode_payload(text)
  DeltaAck::new(value.delta_id, value.target_partition, value.target_epoch) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn Heartbeat::to_payload(self : Heartbeat) -> String {
  encode_payload(self)
}

///|
pub fn Heartbeat::from_payload(text : String) -> Heartbeat raise MessageError {
  let value : Heartbeat = decode_payload(text)
  Heartbeat::new(
    value.partition,
    value.epoch,
    value.queue_depth,
    value.persisted_offset,
  ) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn Progress::to_payload(self : Progress) -> String {
  encode_payload(self)
}

///|
pub fn Progress::from_payload(text : String) -> Progress raise MessageError {
  let value : Progress = decode_payload(text)
  Progress::new(
    value.partition,
    value.epoch,
    value.persisted_offset,
    value.applied_offset,
    value.frontier_digest,
    watermark?=value.watermark,
  ) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn Probe::to_payload(self : Probe) -> String {
  encode_payload(self)
}

///|
pub fn Probe::from_payload(text : String) -> Probe raise MessageError {
  let value : Probe = decode_payload(text)
  Probe::new(value.query_id, value.partition, value.epoch, value.target_offset) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn ProbeReply::to_payload(self : ProbeReply) -> String {
  encode_payload(self)
}

///|
pub fn ProbeReply::from_payload(text : String) -> ProbeReply raise MessageError {
  let value : ProbeReply = decode_payload(text)
  ProbeReply::new(
    value.query_id,
    value.partition,
    value.epoch,
    value.reached_offset,
    value.frontier_digest,
  ) catch {
    error => raise protocol_error(error)
  }
}

///|
pub fn Seal::to_payload(self : Seal) -> String {
  encode_payload(self)
}

///|
pub fn Seal::from_payload(text : String) -> Seal raise MessageError {
  let value : Seal = decode_payload(text)
  Seal::new(
    value.query_id,
    value.partition,
    value.epoch,
    value.sealed_offset,
    value.frontier_digest,
  ) catch {
    error => raise protocol_error(error)
  }
}

///|
pub extend MessageError with Debug::{to_repr}

///|
pub extend MessageError with Eq::{not_equal, equal}

///|
pub extend EventRecord with Debug::{to_repr}

///|
pub extend EventRecord with Eq::{not_equal, equal}

///|
pub extend EventRecord with ToJson::{to_json}

///|
pub extend EventRecordJson with FromJson::{from_json}

///|
pub extend EventRecord with FromJson::{from_json}

///|
pub extend DriverSubmit with Eq::{not_equal, equal}

///|
pub extend DriverSubmit with ToJson::{to_json}

///|
pub extend DriverSubmit with FromJson::{from_json}

///|
pub extend DriverSubmit with Debug::{to_repr}

///|
pub extend DriverCommand with Debug::{to_repr}

///|
pub extend DriverCommand with Eq::{not_equal, equal}

///|
pub extend DriverCommand with ToJson::{to_json}

///|
pub extend DriverCommand with FromJson::{from_json}

///|
pub extend DriverStatus with Debug::{to_repr}

///|
pub extend DriverStatus with Eq::{not_equal, equal}

///|
pub extend DriverStatus with ToJson::{to_json}

///|
pub extend DriverStatus with FromJson::{from_json}

///|
pub extend DriverReply with Debug::{to_repr}

///|
pub extend DriverReply with Eq::{not_equal, equal}

///|
pub extend DriverReply with ToJson::{to_json}

///|
pub extend DriverReply with FromJson::{from_json}

///|
pub extend Hello with Eq::{not_equal, equal}

///|
pub extend Hello with ToJson::{to_json}

///|
pub extend Hello with FromJson::{from_json}

///|
pub extend Hello with Debug::{to_repr}

///|
pub extend AssignmentSpec with Debug::{to_repr}

///|
pub extend AssignmentSpec with Eq::{not_equal, equal}

///|
pub extend AssignmentSpec with ToJson::{to_json}

///|
pub extend AssignmentSpec with FromJson::{from_json}

///|
pub extend Welcome with Debug::{to_repr}

///|
pub extend Welcome with Eq::{not_equal, equal}

///|
pub extend Welcome with ToJson::{to_json}

///|
pub extend Welcome with FromJson::{from_json}

///|
pub extend Resume with Debug::{to_repr}

///|
pub extend Resume with Eq::{not_equal, equal}

///|
pub extend Resume with ToJson::{to_json}

///|
pub extend Resume with FromJson::{from_json}

///|
pub extend EventBatch with Debug::{to_repr}

///|
pub extend EventBatch with Eq::{not_equal, equal}

///|
pub extend EventBatch with ToJson::{to_json}

///|
pub extend EventBatch with FromJson::{from_json}

///|
pub extend DeltaBatch with Debug::{to_repr}

///|
pub extend DeltaBatch with Eq::{not_equal, equal}

///|
pub extend DeltaBatch with ToJson::{to_json}

///|
pub extend DeltaBatch with FromJson::{from_json}

///|
pub extend Watermark with Debug::{to_repr}

///|
pub extend Watermark with Eq::{not_equal, equal}

///|
pub extend Watermark with ToJson::{to_json}

///|
pub extend Watermark with FromJson::{from_json}

///|
pub extend Credit with Debug::{to_repr}

///|
pub extend Credit with Eq::{not_equal, equal}

///|
pub extend Credit with ToJson::{to_json}

///|
pub extend Credit with FromJson::{from_json}

///|
pub extend AckPersisted with Debug::{to_repr}

///|
pub extend AckPersisted with Eq::{not_equal, equal}

///|
pub extend AckPersisted with ToJson::{to_json}

///|
pub extend AckPersisted with FromJson::{from_json}

///|
pub extend DeltaAck with Debug::{to_repr}

///|
pub extend DeltaAck with Eq::{not_equal, equal}

///|
pub extend DeltaAck with ToJson::{to_json}

///|
pub extend DeltaAck with FromJson::{from_json}

///|
pub extend Heartbeat with Debug::{to_repr}

///|
pub extend Heartbeat with Eq::{not_equal, equal}

///|
pub extend Heartbeat with ToJson::{to_json}

///|
pub extend Heartbeat with FromJson::{from_json}

///|
pub extend Progress with Debug::{to_repr}

///|
pub extend Progress with Eq::{not_equal, equal}

///|
pub extend Progress with ToJson::{to_json}

///|
pub extend Progress with FromJson::{from_json}

///|
pub extend Probe with Debug::{to_repr}

///|
pub extend Probe with Eq::{not_equal, equal}

///|
pub extend Probe with ToJson::{to_json}

///|
pub extend Probe with FromJson::{from_json}

///|
pub extend ProbeReply with Debug::{to_repr}

///|
pub extend ProbeReply with Eq::{not_equal, equal}

///|
pub extend ProbeReply with ToJson::{to_json}

///|
pub extend ProbeReply with FromJson::{from_json}

///|
pub extend Seal with Debug::{to_repr}

///|
pub extend Seal with Eq::{not_equal, equal}

///|
pub extend Seal with ToJson::{to_json}

///|
pub extend Seal with FromJson::{from_json}
