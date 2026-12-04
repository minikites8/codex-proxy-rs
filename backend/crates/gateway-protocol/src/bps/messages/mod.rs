//! BPS 使用 Responses 上游执行 Messages 请求的协议适配

mod content;
mod request;
mod response;
mod stream;

pub use request::{messages_to_responses_request, messages_to_responses_request_with_policy};
pub use stream::ResponsesToMessagesStream;
