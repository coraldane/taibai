use std::fmt;

#[derive(Debug)]
pub enum TaibaiError {
    Io(std::io::Error),
    Protocol(String),
    Auth(String),
    Config(String),
    Storage(String),
    /// A commit record may have reached stable storage. Never reissue blindly.
    CommitOutcomeUnknown(Box<TaibaiError>),
    /// The durable commit decision exists; only recovery may finish applying it.
    CommittedPendingRecovery(Box<TaibaiError>),
    Sql(String),
    Internal(String),
    Network(String),
    /// Backpressure: a bounded resource (e.g. the resident hot store) is over its
    /// hard limit. Callers may retry after reclaiming, or propagate to the client.
    ResourceBusy(String),
}

pub type Result<T> = std::result::Result<T, TaibaiError>;

impl TaibaiError {
    /// A durable decision exists or cannot be ruled out. Neither rollback nor
    /// automatic re-execution is safe until recovery resolves the decision.
    pub(crate) fn requires_commit_recovery(&self) -> bool {
        matches!(
            self,
            Self::CommitOutcomeUnknown(_) | Self::CommittedPendingRecovery(_)
        )
    }
}

impl fmt::Display for TaibaiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TaibaiError::Io(e) => write!(f, "I/O error: {e}"),
            TaibaiError::Protocol(msg) => write!(f, "protocol error: {msg}"),
            TaibaiError::Auth(msg) => write!(f, "auth error: {msg}"),
            TaibaiError::Config(msg) => write!(f, "config error: {msg}"),
            TaibaiError::CommitOutcomeUnknown(cause) => write!(f,
                "COMMIT_OUTCOME_UNKNOWN: recovery required; do not retry the write: {cause}"),
            TaibaiError::CommittedPendingRecovery(cause) => write!(f,
                "COMMITTED_PENDING_RECOVERY: already committed; do not retry the write: {cause}"),
            TaibaiError::Storage(msg) => write!(f, "storage error: {msg}"),
            TaibaiError::Sql(msg) => write!(f, "SQL error: {msg}"),
            TaibaiError::Internal(msg) => write!(f, "internal error: {msg}"),
            TaibaiError::Network(msg) => write!(f, "network error: {msg}"),
            TaibaiError::ResourceBusy(msg) => write!(f, "resource busy: {msg}"),
        }
    }
}

impl std::error::Error for TaibaiError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            TaibaiError::Io(e) => Some(e),
            TaibaiError::CommitOutcomeUnknown(cause)
            | TaibaiError::CommittedPendingRecovery(cause) => Some(cause.as_ref()),
            _ => None,
        }
    }
}

impl From<std::io::Error> for TaibaiError {
    fn from(e: std::io::Error) -> Self {
        TaibaiError::Io(e)
    }
}

impl From<tokio::sync::AcquireError> for TaibaiError {
    fn from(e: tokio::sync::AcquireError) -> Self {
        TaibaiError::Internal(format!("semaphore error: {}", e))
    }
}

impl From<TaibaiError> for std::io::Error {
    fn from(e: TaibaiError) -> Self {
        match e {
            TaibaiError::Io(io) => io,
            other => std::io::Error::other(other.to_string()),
        }
    }
}
