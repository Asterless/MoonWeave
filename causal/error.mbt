///|
/// Failures rejected at the causal log boundary.
#derive(Debug, Eq)
pub(all) suberror CausalError {
  EmptyOrigin
  NegativeSequence(Int64)
  EmptyKey
  SelfDependency(EventId)
  DuplicateParent(EventId)
  IdentityConflict(EventId)
  InvalidPendingLimit(Int32)
  PendingLimitExceeded(limit~ : Int32)
  InvalidRetirement(String)
}

///|
pub extend CausalError with Debug::{to_repr}

///|
pub extend CausalError with Eq::{not_equal, equal}
