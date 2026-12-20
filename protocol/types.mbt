///|
/// Errors raised by the pure worker protocol state machine.
#derive(Debug, Eq)
pub(all) suberror ProtocolError {
  EmptyWorkerId
  EmptyIncarnation
  InvalidEpoch(Int32)
  InvalidOffset(Int64)
  InvalidCredit
  StaleIncarnation
  StaleEpoch(expected~ : Int32, actual~ : Int32)
  AckRegression(expected_at_least~ : Int64, actual~ : Int64)
  CreditExceeded(remaining~ : Int64, requested~ : Int64)
  UnknownAssignment
  InvalidProtocolVersion(Int32)
  InvalidFrameField
  FrameTooLarge(actual~ : Int32, limit~ : Int32)
  MalformedFrame
  EmptyBatch
  InvalidBatchOffset
  InvalidQueryId
  InvalidDeltaId
  InvalidDigest
  Causal(@causal.CausalError)
}

///|
/// A monotonically increasing worker incarnation, changed on every process start.
#derive(Debug, Eq, Compare, Hash)
pub struct Incarnation {
  value : String
}

///|
pub fn Incarnation::new(value : String) -> Incarnation raise ProtocolError {
  if value.is_empty() {
    raise ProtocolError::EmptyIncarnation
  }
  { value, }
}

///|
pub fn Incarnation::value(self : Incarnation) -> String {
  self.value
}

///|
/// A worker's fenced assignment for one partition.
#derive(Debug)
pub struct Assignment {
  partition : Int32
  epoch : Int32
  incarnation : Incarnation
  mut next_offset : Int64
  mut acked_offset : Int64
  mut credit_events : Int64
  mut credit_bytes : Int64
}

///|
pub fn Assignment::new(
  partition : Int32,
  epoch : Int32,
  incarnation : Incarnation,
  start_offset~ : Int64 = 0L,
) -> Assignment raise ProtocolError {
  if partition < 0 {
    raise ProtocolError::UnknownAssignment
  }
  if epoch < 0 {
    raise ProtocolError::InvalidEpoch(epoch)
  }
  if start_offset < 0L {
    raise ProtocolError::InvalidOffset(start_offset)
  }
  {
    partition,
    epoch,
    incarnation,
    next_offset: start_offset,
    acked_offset: start_offset - 1L,
    credit_events: 0L,
    credit_bytes: 0L,
  }
}

///|
pub fn Assignment::partition(self : Assignment) -> Int32 {
  self.partition
}

///|
pub fn Assignment::epoch(self : Assignment) -> Int32 {
  self.epoch
}

///|
pub fn Assignment::incarnation(self : Assignment) -> Incarnation {
  self.incarnation
}

///|
pub fn Assignment::next_offset(self : Assignment) -> Int64 {
  self.next_offset
}

///|
pub fn Assignment::acked_offset(self : Assignment) -> Int64 {
  self.acked_offset
}

///|
pub fn Assignment::credit_events(self : Assignment) -> Int64 {
  self.credit_events
}

///|
pub fn Assignment::credit_bytes(self : Assignment) -> Int64 {
  self.credit_bytes
}

///|
pub extend ProtocolError with Debug::{to_repr}

///|
pub extend ProtocolError with Eq::{not_equal, equal}

///|
pub extend Incarnation with Debug::{to_repr}

///|
pub extend Incarnation with Eq::{not_equal, equal}

///|
pub extend Incarnation with Compare::{op_lt, op_le, op_ge, compare, op_gt}

///|
pub extend Incarnation with Hash::{hash, hash_combine}

///|
pub extend Assignment with Debug::{to_repr}
