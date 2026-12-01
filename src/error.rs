use axum:: {
    http::StatusCode,
    response::{IntoResponse, Response},
    Json
};

use serde_json::json;
use thiserror::Error;

#[derive(Error,Debug)]
pub enum AppError{

    // A chat id that doesnt exists
    #[error("Conversation not found")]
    NotFound,

    //User sends something invalid
    #[error("{0}")]
    BadRequest(String),

    //Something went wrong talking to Gemini
    #[error("AI provider error: {0}")]
    Llm(String),

    // Something went wrong saving or loading chats
    #[error("Chat Storage error: {0}")]
    Storage(String),
}

impl IntoResponse for AppError {
    // converts error into http response
    fn into_response(self) -> Response {
        let status=match &self {
            //404
            AppError::NotFound=> StatusCode::NOT_FOUND,
            //400 u sent something wrong
            AppError::BadRequest(_)=>StatusCode::BAD_REQUEST,
            //502 the service behind us failed
            AppError::Llm(_)=>StatusCode::BAD_GATEWAY,
            //500 something went wrong or our end
            AppError::Storage(_)=>StatusCode::INTERNAL_SERVER_ERROR,
        };

        if status.is_server_error() {
            tracing::error!("{self}");
        }

        (status, Json(json!({
            "error": self.to_string()
        }))).into_response()
    }
}

impl From<reqwest::Error> for AppError{
    fn from(err:reqwest::Error) ->Self{
        AppError::Llm(err.to_string())
    }
}