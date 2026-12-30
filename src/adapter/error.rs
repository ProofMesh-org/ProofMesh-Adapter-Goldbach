use super::{fmt, SubmissionStatus};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdapterError {
    Fenced,
    InvalidInput(&'static str),
    InvalidEvent(String),
    ClockRegression,
    UnknownSubmission(String),
    InvalidTransition {
        key: String,
        status: SubmissionStatus,
    },
    SourceMismatch(String),
    ReceiptConflict(String),
    EventIdConflict(String),
    PositionCollision(u64),
    Persistence(String),
}

impl fmt::Display for AdapterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fenced => write!(f, "writer epoch is fenced"),
            Self::InvalidInput(reason) => write!(f, "invalid input: {reason}"),
            Self::InvalidEvent(reason) => write!(f, "invalid event: {reason}"),
            Self::ClockRegression => write!(f, "timestamp precedes persisted state"),
            Self::UnknownSubmission(key) => write!(f, "unknown submission key: {key}"),
            Self::InvalidTransition { key, status } => {
                write!(f, "invalid transition for {key} from {status:?}")
            }
            Self::SourceMismatch(key) => write!(f, "source digest does not match {key}"),
            Self::ReceiptConflict(key) => write!(f, "different receipt already recorded for {key}"),
            Self::EventIdConflict(id) => write!(f, "event id reused with different payload: {id}"),
            Self::PositionCollision(position) => {
                write!(
                    f,
                    "stream position {position} already belongs to another event"
                )
            }
            Self::Persistence(reason) => write!(f, "persistence error: {reason}"),
        }
    }
}

impl std::error::Error for AdapterError {}
