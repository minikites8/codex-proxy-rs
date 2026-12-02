//! Excel OAuth 凭据文档和导入格式

mod document;

pub(crate) use document::{Credential, import_documents, inherit_connection};
