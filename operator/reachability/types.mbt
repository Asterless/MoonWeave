///|
#derive(Debug, Eq)
pub(all) suberror ReachabilityError {
  EmptyNode
  MalformedPayload
}

///|
/// One directed input edge.
#derive(Debug, Eq, Compare, Hash, ToJson, FromJson)
pub struct Edge {
  source : String
  target : String
}

///|
pub fn Edge::new(
  source : String,
  target : String,
) -> Edge raise ReachabilityError {
  if source.is_empty() || target.is_empty() {
    raise ReachabilityError::EmptyNode
  }
  { source, target, }
}

///|
pub fn Edge::source(self : Edge) -> String {
  self.source
}

///|
pub fn Edge::target(self : Edge) -> String {
  self.target
}

///|
pub fn Edge::to_json(self : Edge) -> Json {
  @json.to_json(EdgePayload::{ source: self.source, target: self.target, })
}

///|
/// JSON shape used by the first protocol workload. Keeping this adapter next
/// to the operator makes the wire format explicit without coupling the
/// protocol package to a particular operator.
#derive(Debug, Eq, ToJson, FromJson)
pub(all) struct EdgePayload {
  source : String
  target : String
}

///|
pub fn EdgePayload::new(source : String, target : String) -> EdgePayload {
  { source, target, }
}

///|
pub fn EdgePayload::source(self : EdgePayload) -> String {
  self.source
}

///|
pub fn EdgePayload::target(self : EdgePayload) -> String {
  self.target
}

///|
pub fn Edge::from_json(value : Json) -> Edge raise ReachabilityError {
  let payload : EdgePayload = @json.from_json(value) catch {
    _ => raise ReachabilityError::MalformedPayload
  }
  Edge::new(payload.source(), payload.target())
}

///|
/// A non-empty directed path derived from the input edge set.
#derive(Debug, Eq, Compare, Hash, ToJson, FromJson)
pub struct Reachable {
  source : String
  target : String
}

///|
pub fn Reachable::new(source : String, target : String) -> Reachable {
  { source, target, }
}

///|
pub fn Reachable::source(self : Reachable) -> String {
  self.source
}

///|
pub fn Reachable::target(self : Reachable) -> String {
  self.target
}

///|
pub extend ReachabilityError with Debug::{to_repr}

///|
pub extend ReachabilityError with Eq::{not_equal, equal}

///|
pub extend Edge with Debug::{to_repr}

///|
pub extend Edge with Eq::{not_equal, equal}

///|
pub extend Edge with Compare::{op_lt, op_le, op_ge, compare, op_gt}

///|
pub extend Edge with Hash::{hash, hash_combine}

///|
pub extend EdgePayload with Debug::{to_repr}

///|
pub extend EdgePayload with Eq::{not_equal, equal}

///|
pub extend EdgePayload with ToJson::{to_json}

///|
pub extend EdgePayload with FromJson::{from_json}

///|
pub extend Reachable with Debug::{to_repr}

///|
pub extend Reachable with Eq::{not_equal, equal}

///|
pub extend Reachable with Compare::{op_lt, op_le, op_ge, compare, op_gt}

///|
pub extend Reachable with Hash::{hash, hash_combine}

///|
pub extend Reachable with ToJson::{to_json}

///|
pub extend Reachable with FromJson::{from_json}
