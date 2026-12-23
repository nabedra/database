use arrow_schema::ArrowError;

pub type Result<T> = std::result::Result<T, Error>;

/// Why a query stopped. The caller knows the names of columns and adds them to the message.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The result does not fit its type. Holds the operation, such as `sum`.
    Overflow(&'static str),
    DivisionByZero,
    /// A value that cannot become the type that was asked for.
    Invalid {
        value: String,
        to: &'static str,
    },
    /// The plan gave types that this function or operator does not take.
    Type(String),
    /// Neither memory nor temporary disk is enough. Holds the bytes that were needed.
    Resources {
        needed: u64,
    },
    /// An error in making one column of the result.
    Column {
        column: String,
        error: Box<Error>,
    },
    Io(std::io::Error),
    Arrow(ArrowError),
    /// What gives the rows failed, or stopped the query. The caller gets its own error back.
    Source(Box<dyn std::error::Error + Send + Sync>),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Overflow(what) => write!(f, "the result of {what} does not fit its type"),
            Self::DivisionByZero => f.write_str("division by zero"),
            Self::Invalid { value, to } => write!(f, "'{value}' is not a {to}"),
            Self::Type(message) => f.write_str(message),
            Self::Resources { needed } => write!(f, "needs {needed} bytes of temporary disk"),
            Self::Column { column, error } => write!(f, "'{column}': {error}"),
            Self::Io(error) => error.fmt(f),
            Self::Arrow(error) => error.fmt(f),
            Self::Source(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for Error {}

impl From<ArrowError> for Error {
    fn from(error: ArrowError) -> Self {
        Self::Arrow(error)
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}
