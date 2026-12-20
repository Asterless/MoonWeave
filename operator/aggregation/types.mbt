///|
/// Errors raised while decoding or applying a keyed numeric contribution.
#derive(Debug, Eq)
pub(all) suberror AggregationError {
  EmptyKey
  MalformedPayload
  Overflow(String)
  Causal(@causal.CausalError)
}

///|
/// JSON input accepted by the keyed-sum operator.
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct SumPayload {
  value : Int64
}

///|
/// A contribution after the event key has been attached to its numeric value.
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct Contribution {
  key : String
  value : Int64
}

///|
pub fn Contribution::new(
  key : String,
  value : Int64,
) -> Contribution raise AggregationError {
  if key.is_empty() {
    raise AggregationError::EmptyKey
  }
  { key, value, }
}

///|
pub fn Contribution::key(self : Contribution) -> String {
  self.key
}

///|
pub fn Contribution::value(self : Contribution) -> Int64 {
  self.value
}

///|
pub fn Contribution::to_json(self : Contribution) -> Json {
  @json.to_json(SumPayload::{ value: self.value, })
}

///|
pub fn Contribution::from_json(
  key : String,
  payload : Json,
) -> Contribution raise AggregationError {
  let value : SumPayload = @json.from_json(payload) catch {
    _ => raise AggregationError::MalformedPayload
  }
  Contribution::new(key, value.value)
}

///|
/// One emitted running total. A new value is emitted for every admitted input
/// so downstream consumers can reconstruct the exact update sequence.
#derive(Debug, Eq, Compare, Hash, ToJson, FromJson)
pub(all) struct KeyedSum {
  key : String
  total : Int64
}

///|
pub fn KeyedSum::new(key : String, total : Int64) -> KeyedSum {
  { key, total, }
}

///|
pub fn KeyedSum::key(self : KeyedSum) -> String {
  self.key
}

///|
pub fn KeyedSum::total(self : KeyedSum) -> Int64 {
  self.total
}

///|
pub extend AggregationError with Debug::{to_repr}

///|
pub extend AggregationError with Eq::{not_equal, equal}

///|
pub extend SumPayload with Debug::{to_repr}

///|
pub extend SumPayload with Eq::{not_equal, equal}

///|
pub extend SumPayload with ToJson::{to_json}

///|
pub extend SumPayload with FromJson::{from_json}

///|
pub extend Contribution with Debug::{to_repr}

///|
pub extend Contribution with Eq::{not_equal, equal}

///|
pub extend KeyedSum with Debug::{to_repr}

///|
pub extend KeyedSum with Eq::{not_equal, equal}

///|
pub extend KeyedSum with Compare::{op_lt, op_le, op_ge, compare, op_gt}

///|
pub extend KeyedSum with Hash::{hash, hash_combine}

///|
pub extend KeyedSum with ToJson::{to_json}

///|
pub extend KeyedSum with FromJson::{from_json}
