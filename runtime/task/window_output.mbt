///|
/// A completed event-time window. Bounds are milliseconds and describe the
/// half-open interval [start_ms, end_ms).
#derive(Debug, Eq, Compare, ToJson, FromJson)
pub(all) struct WindowedSum {
  key : String
  start_ms : Int64
  end_ms : Int64
  total : Int64
}

///|
pub fn WindowedSum::key(self : WindowedSum) -> String {
  self.key
}

///|
pub fn WindowedSum::start_ms(self : WindowedSum) -> Int64 {
  self.start_ms
}

///|
pub fn WindowedSum::end_ms(self : WindowedSum) -> Int64 {
  self.end_ms
}

///|
pub fn WindowedSum::total(self : WindowedSum) -> Int64 {
  self.total
}

///|
pub extend WindowedSum with Debug::{to_repr}

///|
pub extend WindowedSum with Eq::{not_equal, equal}

///|
pub extend WindowedSum with Compare::{op_lt, op_le, op_ge, compare, op_gt}

///|
pub extend WindowedSum with ToJson::{to_json}

///|
pub extend WindowedSum with FromJson::{from_json}
