use momento::{MomentoError, ProtosocketCacheError};
use momento::MomentoErrorCode;

pub mod common;

pub mod cache;
pub mod leaderboard;
pub mod oltp;
pub mod ping;
pub mod pubsub;
pub mod store;

pub enum ResponseError {
    /// Some exception while reading the response
    Exception,
    /// A timeout while awaiting the response
    Timeout,
    /// Some backends may have rate limits
    Ratelimited,
    /// Some backends may have their own timeout
    BackendTimeout,
}

impl From<MomentoError> for ResponseError {
    fn from(other: MomentoError) -> Self {
        match other.error_code {
            MomentoErrorCode::LimitExceededError { .. } => ResponseError::Ratelimited,
            MomentoErrorCode::TimeoutError { .. } => ResponseError::BackendTimeout,
            _ => ResponseError::Exception,
        }
    }
}

impl From<ProtosocketCacheError> for ResponseError {
    fn from(value: ProtosocketCacheError) -> Self {
        match value {
            ProtosocketCacheError::CommandError { cause } => {
                match cause.code {
                    8 => ResponseError::Ratelimited,
                    4 => ResponseError::BackendTimeout,
                    _ => ResponseError::Exception,
                }
            }
            _ => ResponseError::Exception,
        }
    }
}
