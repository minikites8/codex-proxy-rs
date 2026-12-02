//! BPS 出站客户端及 HTTP、WebSocket 传输

mod generation;
pub(crate) mod network;

pub(crate) use generation::{GenerationRequest, Opening, events};
