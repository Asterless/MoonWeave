///|
/// Kinds of messages exchanged by the coordinator and workers.
#derive(Debug, Eq, ToJson, FromJson)
pub(all) enum FrameKind {
  Hello
  DriverSubmit
  DriverCommand
  DriverStatus
  Welcome
  WorkerAssignments
  WorkerMigrationResult
  Assign
  Revoke
  Drain
  DrainRequest
  DrainAck
  Resume
  EventBatch
  DeltaBatch
  Watermark
  Retire
  RetireAck
  DeltaAck
  Credit
  AckReceived
  AckPersisted
  Progress
  Heartbeat
  Probe
  ProbeReply
  Seal
  Error
}

///|
/// A transport-neutral protocol frame. The payload is an opaque UTF-8 string
/// owned by the message handler; the frame layer never parses it.
#derive(Eq, ToJson, FromJson)
pub struct Frame {
  version : Int32
  cluster_id : String
  session_id : String
  message_id : String
  sender_id : String
  worker_incarnation : String
  message_sequence : Int64
  assignment_epoch : Int32
  kind : FrameKind
  payload : String
}

///|
/// Hide credentials carried inside the opaque JSON payload of authentication
/// frames when a transport frame is rendered for diagnostics.
pub impl Debug for Frame with fn to_repr(self) {
  let payload = match self.kind {
    FrameKind::Hello | FrameKind::DriverSubmit => "<redacted>"
    _ => self.payload
  }
  @debug.Repr::record(
    Map([
      ("version", Repr(self.version)),
      ("cluster_id", Repr(self.cluster_id)),
      ("session_id", Repr(self.session_id)),
      ("message_id", Repr(self.message_id)),
      ("sender_id", Repr(self.sender_id)),
      ("worker_incarnation", Repr(self.worker_incarnation)),
      ("message_sequence", Repr(self.message_sequence)),
      ("assignment_epoch", Repr(self.assignment_epoch)),
      ("kind", Repr(self.kind)),
      ("payload", Repr(payload)),
    ]),
  )
}

///|
/// Create a validated frame before it enters an I/O adapter.
pub fn Frame::new(
  version : Int32,
  cluster_id : String,
  session_id : String,
  message_id : String,
  sender_id : String,
  worker_incarnation : String,
  message_sequence : Int64,
  assignment_epoch : Int32,
  kind : FrameKind,
  payload : String,
) -> Frame raise ProtocolError {
  if version != protocol_version() {
    raise ProtocolError::InvalidProtocolVersion(version)
  }
  if cluster_id.is_empty() ||
    session_id.is_empty() ||
    message_id.is_empty() ||
    sender_id.is_empty() ||
    worker_incarnation.is_empty() {
    raise ProtocolError::InvalidFrameField
  }
  if message_sequence < 0L || assignment_epoch < 0 {
    raise ProtocolError::InvalidFrameField
  }
  {
    version,
    cluster_id,
    session_id,
    message_id,
    sender_id,
    worker_incarnation,
    message_sequence,
    assignment_epoch,
    kind,
    payload,
  }
}

///|
pub fn Frame::version(self : Frame) -> Int32 {
  self.version
}

///|
pub fn Frame::cluster_id(self : Frame) -> String {
  self.cluster_id
}

///|
pub fn Frame::session_id(self : Frame) -> String {
  self.session_id
}

///|
pub fn Frame::message_id(self : Frame) -> String {
  self.message_id
}

///|
pub fn Frame::sender_id(self : Frame) -> String {
  self.sender_id
}

///|
pub fn Frame::worker_incarnation(self : Frame) -> String {
  self.worker_incarnation
}

///|
pub fn Frame::message_sequence(self : Frame) -> Int64 {
  self.message_sequence
}

///|
pub fn Frame::assignment_epoch(self : Frame) -> Int32 {
  self.assignment_epoch
}

///|
pub fn Frame::kind(self : Frame) -> FrameKind {
  self.kind
}

///|
pub fn Frame::payload(self : Frame) -> String {
  self.payload
}

///|
/// Encode the complete length-prefixed frame.
///
/// The length prefix is a 32-bit unsigned big-endian byte count for the JSON
/// payload that follows. `maximum_frame_bytes` bounds allocation at the wire
/// boundary and should be configured consistently on both peers.
pub fn Frame::encode(
  self : Frame,
  maximum_frame_bytes~ : Int32 = 4 * 1024 * 1024,
) -> Bytes raise ProtocolError {
  if maximum_frame_bytes <= 0 {
    raise ProtocolError::FrameTooLarge(actual=0, limit=maximum_frame_bytes)
  }
  let json = @json.to_json(self).stringify()
  let body = @utf8.encode(json)
  // `maximum_frame_bytes` is an Int and is already far below the 32-bit
  // length-prefix limit in every supported configuration. Avoid spelling the
  // unsigned 0xffffffff literal here: Int literals are signed 32-bit values.
  if body.length() > maximum_frame_bytes {
    raise ProtocolError::FrameTooLarge(
      actual=body.length(),
      limit=maximum_frame_bytes,
    )
  }
  let buffer = Buffer()
  buffer.write_uint_be(body.length().reinterpret_as_uint())
  buffer.write_bytesview(body[:])
  buffer.to_bytes()
}

///|
/// Decode the JSON body after a transport has read and validated its length.
pub fn Frame::decode_payload(
  body : Bytes,
  maximum_frame_bytes~ : Int32 = 4 * 1024 * 1024,
) -> Frame raise ProtocolError {
  if maximum_frame_bytes <= 0 || body.length() > maximum_frame_bytes {
    raise ProtocolError::FrameTooLarge(
      actual=body.length(),
      limit=maximum_frame_bytes,
    )
  }
  let text = @utf8.decode(body) catch {
    _ => raise ProtocolError::MalformedFrame
  }
  let json = @json.parse(text) catch {
    _ => raise ProtocolError::MalformedFrame
  }
  let frame : Frame = @json.from_json(json) catch {
    _ => raise ProtocolError::MalformedFrame
  }
  if frame.version() != protocol_version() {
    raise ProtocolError::InvalidProtocolVersion(frame.version())
  }
  if frame.cluster_id().is_empty() ||
    frame.session_id().is_empty() ||
    frame.message_id().is_empty() ||
    frame.sender_id().is_empty() ||
    frame.worker_incarnation().is_empty() ||
    frame.message_sequence() < 0L ||
    frame.assignment_epoch() < 0 {
    raise ProtocolError::MalformedFrame
  }
  frame
}

///|
pub extend FrameKind with Debug::{to_repr}

///|
pub extend FrameKind with Eq::{not_equal, equal}

///|
pub extend FrameKind with ToJson::{to_json}

///|
pub extend FrameKind with FromJson::{from_json}

///|
pub extend Frame with Eq::{not_equal, equal}

///|
pub extend Frame with ToJson::{to_json}

///|
pub extend Frame with FromJson::{from_json}

///|
pub extend Frame with Debug::{to_repr}
