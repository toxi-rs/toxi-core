//! What is in a `FileDescriptorSet`, indexed by the two things reflection
//! is ever asked: a file name and a fully qualified symbol.
//!
//! The descriptors are handed back byte for byte as they arrived. They are
//! only decoded far enough to build the index, because a decode that drops
//! a field it does not know about and then re-encodes would hand the
//! client a descriptor that is not the one the author compiled.

use std::collections::HashMap;

use bytes::Bytes;
use prost::Message as _;

use crate::error::{Error, Result};

/// Only the fields the index is built from. Everything else in the file
/// stays in the raw bytes.
#[derive(Clone, PartialEq, prost::Message)]
struct FileView {
    #[prost(string, optional, tag = "1")]
    name: Option<String>,
    #[prost(string, optional, tag = "2")]
    package: Option<String>,
    #[prost(string, repeated, tag = "3")]
    dependency: Vec<String>,
    #[prost(message, repeated, tag = "4")]
    message_type: Vec<MessageView>,
    #[prost(message, repeated, tag = "5")]
    enum_type: Vec<NamedView>,
    #[prost(message, repeated, tag = "6")]
    service: Vec<ServiceView>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct MessageView {
    #[prost(string, optional, tag = "1")]
    name: Option<String>,
    #[prost(message, repeated, tag = "3")]
    nested_type: Vec<MessageView>,
    #[prost(message, repeated, tag = "4")]
    enum_type: Vec<NamedView>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct NamedView {
    #[prost(string, optional, tag = "1")]
    name: Option<String>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ServiceView {
    #[prost(string, optional, tag = "1")]
    name: Option<String>,
    #[prost(message, repeated, tag = "2")]
    method: Vec<NamedView>,
}

pub(crate) struct Index {
    files: HashMap<String, Bytes>,
    deps: HashMap<String, Vec<String>>,
    symbols: HashMap<String, String>,
    services: Vec<String>,
}

impl Index {
    pub(crate) fn build(descriptor_set: &[u8]) -> Result<Self> {
        let mut index = Index {
            files: HashMap::new(),
            deps: HashMap::new(),
            symbols: HashMap::new(),
            services: Vec::new(),
        };

        for raw in scan_files(descriptor_set)? {
            let view = FileView::decode(raw).map_err(|e| {
                Error::InternalServerError(format!("grpc reflection: descriptor set: {e}"))
            })?;
            let Some(name) = view.name.clone() else {
                return Err(Error::InternalServerError(
                    "grpc reflection: a file in the descriptor set has no name".into(),
                ));
            };

            let prefix = match view.package.as_deref() {
                Some(p) if !p.is_empty() => format!("{p}."),
                _ => String::new(),
            };
            for message in &view.message_type {
                index.add_message(message, &prefix, &name);
            }
            for enumeration in &view.enum_type {
                index.add_symbol(&prefix, &enumeration.name, &name);
            }
            for service in &view.service {
                let Some(service_name) = service.name.as_deref() else {
                    continue;
                };
                let full = format!("{prefix}{service_name}");
                index.symbols.insert(full.clone(), name.clone());
                for method in &service.method {
                    if let Some(method_name) = method.name.as_deref() {
                        index
                            .symbols
                            .insert(format!("{full}.{method_name}"), name.clone());
                    }
                }
                index.services.push(full);
            }

            index.deps.insert(name.clone(), view.dependency.clone());
            index
                .files
                .insert(name, Bytes::copy_from_slice(raw));
        }

        if index.files.is_empty() {
            return Err(Error::InternalServerError(
                "grpc reflection: the descriptor set has no files in it".into(),
            ));
        }
        index.services.sort();
        index.services.dedup();
        Ok(index)
    }

    fn add_message(&mut self, message: &MessageView, prefix: &str, file: &str) {
        let Some(name) = message.name.as_deref() else {
            return;
        };
        let full = format!("{prefix}{name}");
        self.symbols.insert(full.clone(), file.to_string());
        let nested = format!("{full}.");
        for inner in &message.nested_type {
            self.add_message(inner, &nested, file);
        }
        for enumeration in &message.enum_type {
            self.add_symbol(&nested, &enumeration.name, file);
        }
    }

    fn add_symbol(&mut self, prefix: &str, name: &Option<String>, file: &str) {
        if let Some(name) = name.as_deref() {
            self.symbols.insert(format!("{prefix}{name}"), file.to_string());
        }
    }

    pub(crate) fn services(&self) -> &[String] {
        &self.services
    }

    /// A file and everything it imports, transitively.
    ///
    /// A client that got only the file asked for would have to come back
    /// for each import before it could read a single field type.
    pub(crate) fn file_and_deps(&self, name: &str) -> Option<Vec<Vec<u8>>> {
        if !self.files.contains_key(name) {
            return None;
        }
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let mut queue = vec![name.to_string()];
        while let Some(next) = queue.pop() {
            if !seen.insert(next.clone()) {
                continue;
            }
            let Some(raw) = self.files.get(&next) else {
                continue;
            };
            out.push(raw.to_vec());
            if let Some(deps) = self.deps.get(&next) {
                queue.extend(deps.iter().cloned());
            }
        }
        Some(out)
    }

    pub(crate) fn file_of_symbol(&self, symbol: &str) -> Option<&str> {
        // a leading dot is how protobuf writes an absolute name
        let symbol = symbol.strip_prefix('.').unwrap_or(symbol);
        self.symbols.get(symbol).map(String::as_str)
    }
}

/// Pull each `FileDescriptorProto` out of a `FileDescriptorSet` without
/// decoding it.
fn scan_files(buf: &[u8]) -> Result<Vec<&[u8]>> {
    let mut out = Vec::new();
    let mut at = 0usize;
    while at < buf.len() {
        let (key, read) = varint(&buf[at..])?;
        at += read;
        let field = key >> 3;
        match key & 7 {
            0 => {
                let (_, read) = varint(&buf[at..])?;
                at += read;
            }
            1 => at = at.checked_add(8).ok_or_else(truncated)?,
            2 => {
                let (len, read) = varint(&buf[at..])?;
                at += read;
                let len = len as usize;
                let end = at.checked_add(len).ok_or_else(truncated)?;
                if end > buf.len() {
                    return Err(truncated());
                }
                if field == 1 {
                    out.push(&buf[at..end]);
                }
                at = end;
            }
            5 => at = at.checked_add(4).ok_or_else(truncated)?,
            other => {
                return Err(Error::InternalServerError(format!(
                    "grpc reflection: descriptor set has wire type {other}"
                )))
            }
        }
        if at > buf.len() {
            return Err(truncated());
        }
    }
    Ok(out)
}

fn varint(buf: &[u8]) -> Result<(u64, usize)> {
    let mut value = 0u64;
    let mut shift = 0u32;
    for (i, byte) in buf.iter().take(10).enumerate() {
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok((value, i + 1));
        }
        shift += 7;
    }
    Err(truncated())
}

fn truncated() -> Error {
    Error::InternalServerError("grpc reflection: descriptor set is truncated".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A descriptor set with one file: package `shop`, message `Item` with
    /// a nested `Tag`, service `Catalog` with method `GetItem`.
    fn fixture() -> Vec<u8> {
        let file = FileView {
            name: Some("shop.proto".into()),
            package: Some("shop".into()),
            dependency: vec!["common.proto".into()],
            message_type: vec![MessageView {
                name: Some("Item".into()),
                nested_type: vec![MessageView {
                    name: Some("Tag".into()),
                    ..Default::default()
                }],
                enum_type: vec![NamedView {
                    name: Some("Kind".into()),
                }],
            }],
            enum_type: vec![],
            service: vec![ServiceView {
                name: Some("Catalog".into()),
                method: vec![NamedView {
                    name: Some("GetItem".into()),
                }],
            }],
        };
        let common = FileView {
            name: Some("common.proto".into()),
            ..Default::default()
        };

        let mut set = Vec::new();
        for f in [&file, &common] {
            let body = f.encode_to_vec();
            set.push(0x0a);
            let mut len = body.len();
            loop {
                let byte = (len & 0x7f) as u8;
                len >>= 7;
                set.push(if len > 0 { byte | 0x80 } else { byte });
                if len == 0 {
                    break;
                }
            }
            set.extend_from_slice(&body);
        }
        set
    }

    #[test]
    fn every_symbol_in_the_set_points_at_its_file() {
        let index = Index::build(&fixture()).unwrap();
        assert_eq!(index.services(), ["shop.Catalog"]);
        assert_eq!(index.file_of_symbol("shop.Item"), Some("shop.proto"));
        assert_eq!(index.file_of_symbol("shop.Item.Tag"), Some("shop.proto"));
        assert_eq!(index.file_of_symbol("shop.Item.Kind"), Some("shop.proto"));
        assert_eq!(index.file_of_symbol("shop.Catalog"), Some("shop.proto"));
        assert_eq!(
            index.file_of_symbol(".shop.Catalog.GetItem"),
            Some("shop.proto")
        );
        assert_eq!(index.file_of_symbol("shop.Nope"), None);
    }

    #[test]
    fn a_file_comes_back_with_what_it_imports() {
        let index = Index::build(&fixture()).unwrap();
        let files = index.file_and_deps("shop.proto").unwrap();
        assert_eq!(files.len(), 2, "the import did not come along");
        assert!(index.file_and_deps("nope.proto").is_none());
    }

    #[test]
    fn a_descriptor_is_handed_back_exactly_as_it_arrived() {
        let set = fixture();
        let index = Index::build(&set).unwrap();
        let raw = &index.file_and_deps("shop.proto").unwrap()[0];
        // the bytes are a slice of the set the caller handed in
        assert!(
            set.windows(raw.len()).any(|w| w == raw.as_slice()),
            "the descriptor was re-encoded"
        );
    }

    #[test]
    fn rubbish_in_is_an_error_rather_than_a_server_that_half_reflects() {
        assert!(Index::build(&[0xff, 0xff, 0xff]).is_err());
        assert!(Index::build(&[]).is_err());
    }
}
