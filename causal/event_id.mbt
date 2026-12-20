///|
/// Stable identity of an event within one origin's append-only sequence.
/// Sequences use Int64 throughout the engine. JSON encodes them as decimal
/// strings, preserving exact identities even above the 2^53 numeric boundary.
#derive(Debug, Eq, Compare, Hash, ToJson, FromJson)
pub struct EventId {
  origin : String
  sequence : Int64
}

///|
/// Construct a validated event identity.
///
/// ```mbt check
/// test {
///   let id = EventId::new("kafka/orders/0", 9007199254740993L)
///   assert_eq(id.sequence(), 9007199254740993L)
/// }
/// ```
pub fn EventId::new(
  origin : String,
  sequence : Int64,
) -> EventId raise CausalError {
  if origin.is_empty() {
    raise CausalError::EmptyOrigin
  }
  if sequence < 0L {
    raise CausalError::NegativeSequence(sequence)
  }
  { origin, sequence, }
}

///|
/// Return the origin which allocated this identity.
pub fn EventId::origin(self : EventId) -> String {
  self.origin
}

///|
/// Return the per-origin sequence number.
pub fn EventId::sequence(self : EventId) -> Int64 {
  self.sequence
}

///|
pub extend EventId with Debug::{to_repr}

///|
pub extend EventId with Eq::{not_equal, equal}

///|
pub extend EventId with Compare::{op_lt, op_le, op_ge, compare, op_gt}

///|
pub extend EventId with Hash::{hash, hash_combine}

///|
pub extend EventId with ToJson::{to_json}

///|
pub extend EventId with FromJson::{from_json}
