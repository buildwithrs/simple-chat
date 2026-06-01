use thiserror::Error;

#[derive(Debug, Error)]
pub enum ChatError {
    #[error("bad event format: {0}")]
    BadEvent(String),

    #[error("bad name: {0}")]
    BadName(String),
}
