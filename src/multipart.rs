//! `multipart/form-data` uploads, streamed.
//!
//! Fields arrive one at a time and a field's bytes arrive in chunks, so an
//! upload is never held in memory in full unless the handler asks for it.
//! A file can go straight to disk without the server ever having all of it.
//!
//! ```rust
//! use toxi_core::multipart::Multipart;
//! use toxi_core::{Response, Result};
//!
//! async fn upload(mut form: Multipart) -> Result<Response> {
//!     let mut saved = Vec::new();
//!     while let Some(field) = form.next_field().await? {
//!         match field.name() {
//!             // A small text field, with a visible bound.
//!             Some("caption") => { let _ = field.text().await?; }
//!             // Straight to disk, under a name the client cannot choose
//!             // a directory with.
//!             _ if field.file_name().is_some() => {
//!                 saved.push(field.save_in("uploads").await?);
//!             }
//!             _ => {}
//!         }
//!     }
//!     Ok(Response::json(saved.len()))
//! }
//! ```
//!
//! # Limits
//!
//! The server's `with_body_limit` governs the whole request and is counted
//! as the body streams, so it holds for an upload that never declares a
//! length. On top of that [`Limits`](crate::multipart::Limits) bounds how many fields a request may
//! carry, how large a text field may be, and how large a file may be; the
//! defaults are in [`Limits::default`](crate::multipart::Limits::default). [`Field::chunk`](crate::multipart::Field::chunk) is the only way
//! past the per-field bound, and it is the one that hands the bytes
//! straight on.
//!
//! `docs/multipart.md` has the whole reference, including what
//! [`safe_file_name`](crate::multipart::safe_file_name) does to a name and what `save_in` refuses.
//!
//! # Filenames
//!
//! [`Field::file_name`](crate::multipart::Field::file_name) is what the client sent, and a client may send
//! `../../etc/cron.d/x`. [`Field::save_in`](crate::multipart::Field::save_in) does not use it: it writes
//! under [`Field::safe_file_name`](crate::multipart::Field::safe_file_name), which has no directory component, and
//! then checks the result is still inside the directory it was given.

use std::path::{Path, PathBuf};

use bytes::Bytes;
use futures_util::TryStreamExt;

use crate::error::{Error, Result};
use crate::extract::{BodyLimit, FromRequest};
use crate::types::{Body, ToxiRequest};

/// Bounds on one multipart request, on top of the server's body limit.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Fields a request may carry. A body of a hundred thousand empty
    /// parts is cheap to send and expensive to parse.
    pub max_fields: usize,
    /// Largest a field without a filename may be, when collected with
    /// [`Field::text`] or [`Field::bytes`].
    pub max_field_size: u64,
    /// Largest a field with a filename may be.
    pub max_file_size: u64,
}

impl Default for Limits {
    /// 1000 fields, 1 MiB per text field, 32 MiB per file.
    ///
    /// The file figure is a ceiling, not an allocation: with
    /// [`Field::save_in`] or [`Field::chunk`] nothing near it is ever held
    /// in memory. The server's own body limit still applies and is
    /// usually the smaller of the two.
    fn default() -> Self {
        Self {
            max_fields: 1000,
            max_field_size: 1024 * 1024,
            max_file_size: 32 * 1024 * 1024,
        }
    }
}

/// A `multipart/form-data` body, read one field at a time.
pub struct Multipart {
    inner: multer::Multipart<'static>,
    limits: Limits,
    seen: usize,
}

impl Multipart {
    /// Take the body of a request and read it as multipart.
    ///
    /// Prefer the [`FromRequest`] impl; this is for handlers that reach the
    /// request directly.
    pub fn from_body(req: &mut ToxiRequest) -> Result<Self> {
        Self::from_body_with(req, Limits::default())
    }

    /// The same, with limits of your own.
    pub fn from_body_with(req: &mut ToxiRequest, limits: Limits) -> Result<Self> {
        let boundary = req
            .headers()
            .get(http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| Error::BadRequest("missing Content-Type".into()))
            .and_then(|value| {
                multer::parse_boundary(value).map_err(|_| {
                    Error::BadRequest("Content-Type is not multipart/form-data".into())
                })
            })?;

        // The server's own limit, counted as the body streams so a chunked
        // upload that declares no length is held to it too.
        let body_limit = req.extensions().get::<BodyLimit>().map(|l| l.0 as u64);
        let body = std::mem::take(req.body_mut());

        Ok(Self {
            inner: multer::Multipart::new(counted(body, body_limit), boundary),
            limits,
            seen: 0,
        })
    }

    /// The next field, or `None` at the end of the body.
    pub async fn next_field(&mut self) -> Result<Option<Field>> {
        if self.seen >= self.limits.max_fields {
            return Err(Error::PayloadTooLarge(format!(
                "more than {} fields in one request",
                self.limits.max_fields
            )));
        }
        match self.inner.next_field().await {
            Ok(Some(inner)) => {
                self.seen += 1;
                Ok(Some(Field {
                    limits: self.limits,
                    read: 0,
                    inner,
                }))
            }
            Ok(None) => Ok(None),
            Err(e) => Err(translate(e)),
        }
    }

    /// How many fields have been handed over so far.
    pub fn fields_read(&self) -> usize {
        self.seen
    }
}

/// One field of a multipart body.
pub struct Field {
    inner: multer::Field<'static>,
    limits: Limits,
    read: u64,
}

impl Field {
    /// The field's form name, from its `Content-Disposition`.
    pub fn name(&self) -> Option<&str> {
        self.inner.name()
    }

    /// The filename the client sent, exactly as it sent it.
    ///
    /// Untrusted: it may contain directory separators, `..`, control
    /// characters or nothing usable at all. Use [`Self::safe_file_name`]
    /// to name a file with it, or [`Self::save_in`] to write one.
    pub fn file_name(&self) -> Option<&str> {
        self.inner.file_name()
    }

    /// The filename reduced to something that can only ever name a file in
    /// the directory it is joined to.
    ///
    /// The directory part is dropped, separators and control characters go,
    /// and a name that is only dots is refused. `None` when nothing usable
    /// is left, which is a real answer: generate a name instead.
    pub fn safe_file_name(&self) -> Option<String> {
        self.file_name().and_then(safe_file_name)
    }

    /// The field's own `Content-Type`, if it declared one.
    pub fn content_type(&self) -> Option<&str> {
        self.inner.content_type().map(|m| m.as_ref())
    }

    /// The field's headers.
    pub fn headers(&self) -> &http::HeaderMap {
        self.inner.headers()
    }

    /// The field's index in the body, counting from zero.
    pub fn index(&self) -> usize {
        self.inner.index()
    }

    /// How many bytes of this field have been read.
    pub fn bytes_read(&self) -> u64 {
        self.read
    }

    /// The next chunk of this field, or `None` at the end of it.
    ///
    /// This is the one that does not buffer: hand each chunk on and the
    /// field never exists in memory in full. It is also the one not bound
    /// by [`Limits::max_file_size`], because the caller is deciding what
    /// to do with every byte as it arrives.
    pub async fn chunk(&mut self) -> Result<Option<Bytes>> {
        match self.inner.chunk().await {
            Ok(Some(chunk)) => {
                self.read += chunk.len() as u64;
                Ok(Some(chunk))
            }
            Ok(None) => Ok(None),
            Err(e) => Err(translate(e)),
        }
    }

    /// The whole field, held in memory.
    ///
    /// Bounded by [`Limits::max_file_size`] for a field with a filename and
    /// [`Limits::max_field_size`] for one without.
    pub async fn bytes(mut self) -> Result<Bytes> {
        let cap = self.cap();
        let mut out = bytes::BytesMut::new();
        while let Some(chunk) = self.chunk().await? {
            if out.len() as u64 + chunk.len() as u64 > cap {
                return Err(Error::PayloadTooLarge(format!(
                    "field `{}` is larger than its {cap} byte limit",
                    self.name().unwrap_or("?")
                )));
            }
            out.extend_from_slice(&chunk);
        }
        Ok(out.freeze())
    }

    /// The whole field as text, under the same bound as [`Self::bytes`].
    pub async fn text(self) -> Result<String> {
        let name = self.name().unwrap_or("?").to_string();
        let bytes = self.bytes().await?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| Error::BadRequest(format!("field `{name}` is not valid UTF-8")))
    }

    /// Write this field into `dir`, under a name derived from the one the
    /// client sent, and answer with the path written.
    ///
    /// The client chooses characters, never a directory: the name is
    /// reduced by [`Self::safe_file_name`] and the joined path is checked
    /// against `dir` before anything is opened. A field whose filename
    /// leaves nothing usable is refused rather than guessed at.
    ///
    /// Streams to disk, so memory stays flat whatever the file's size.
    /// Bounded by [`Limits::max_file_size`].
    pub async fn save_in(self, dir: impl AsRef<Path>) -> Result<PathBuf> {
        let dir = dir.as_ref();
        let name = self.safe_file_name().ok_or_else(|| {
            Error::BadRequest("the uploaded file has no usable filename".into())
        })?;
        let target = dir.join(&name);

        // Belt as well as braces: the name has no separators left, so this
        // cannot fail, and it is still checked.
        if target.parent() != Some(dir) {
            return Err(Error::BadRequest("the uploaded filename names a directory".into()));
        }

        // Belt as well as braces: the name has no separators left, so this
        // cannot fail, and it is still checked.
        if target.parent() != Some(dir) {
            return Err(Error::BadRequest("the uploaded filename names a directory".into()));
        }

        self.save_to(&target).await?;
        Ok(target)
    }

    /// Write this field to a path the application chose, and answer with
    /// the number of bytes written.
    ///
    /// Nothing about the path comes from the request, so the caller owns
    /// where it lands. Bounded by [`Limits::max_file_size`].
    pub async fn save_to(mut self, path: impl AsRef<Path>) -> Result<u64> {
        use tokio::io::AsyncWriteExt;

        let cap = self.cap();
        let path = path.as_ref();
        let mut file = tokio::fs::File::create(path).await?;
        let mut written = 0u64;

        loop {
            let chunk = match self.chunk().await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => break,
                Err(e) => {
                    // A half-written upload is worse than none.
                    drop(file);
                    let _ = tokio::fs::remove_file(path).await;
                    return Err(e);
                }
            };
            written += chunk.len() as u64;
            if written > cap {
                drop(file);
                let _ = tokio::fs::remove_file(path).await;
                return Err(Error::PayloadTooLarge(format!(
                    "upload is larger than its {cap} byte limit"
                )));
            }
            if let Err(e) = file.write_all(&chunk).await {
                drop(file);
                let _ = tokio::fs::remove_file(path).await;
                return Err(e.into());
            }
        }

        file.flush().await?;
        Ok(written)
    }

    fn cap(&self) -> u64 {
        if self.file_name().is_some() {
            self.limits.max_file_size
        } else {
            self.limits.max_field_size
        }
    }
}

impl FromRequest for Multipart {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        Multipart::from_body(req)
    }

    #[cfg(feature = "openapi")]
    fn input() -> crate::router::describe::Input {
        crate::router::describe::Input::Multipart
    }
}

/// Reduce a client-supplied filename to something that can only name a
/// file, never a place.
///
/// Both separators are stripped, not just the platform's: a Windows client
/// sends backslashes and a Unix server would otherwise keep them in the
/// name. Control characters and NUL go with them. A name that is only dots
/// is refused, which is what stops `..` and `.` from surviving.
pub fn safe_file_name(raw: &str) -> Option<String> {
    let tail = raw
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(raw);

    let cleaned: String = tail
        .chars()
        .filter(|c| !c.is_control() && *c != '\0' && *c != '/' && *c != '\\')
        .collect();
    let cleaned = cleaned.trim().trim_start_matches(['.', ' ']).trim();

    if cleaned.is_empty() || cleaned.chars().all(|c| c == '.') {
        return None;
    }
    Some(cleaned.to_string())
}

/// The body as a byte stream, refusing to go past the server's limit.
fn counted(
    body: Body,
    limit: Option<u64>,
) -> impl futures_util::Stream<Item = std::result::Result<Bytes, std::io::Error>> + Send {
    use http_body_util::BodyStream;

    let mut total: u64 = 0;
    BodyStream::new(body)
        .map_err(|e| std::io::Error::other(e.to_string()))
        .try_filter_map(|frame| {
            let data = frame.into_data().ok();
            std::future::ready(Ok(data))
        })
        .and_then(move |chunk: Bytes| {
            total += chunk.len() as u64;
            let over = limit.is_some_and(|max| total > max);
            std::future::ready(if over {
                Err(std::io::Error::other(format!(
                    "request body is larger than the {} byte limit",
                    limit.unwrap_or(0)
                )))
            } else {
                Ok(chunk)
            })
        })
}

/// Map multer's errors onto the status each one deserves.
///
/// Nearly all of them are the client's doing: a malformed boundary, a part
/// with no headers, a body that stops before the closing boundary. Those
/// are 400s, and answering 500 to them puts somebody else's bad request in
/// your error budget.
fn translate(e: multer::Error) -> Error {
    use multer::Error as M;
    match e {
        M::FieldSizeExceeded { limit, field_name } => Error::PayloadTooLarge(format!(
            "field `{}` is larger than its {limit} byte limit",
            field_name.unwrap_or_else(|| "?".into())
        )),
        M::StreamSizeExceeded { limit } => {
            Error::PayloadTooLarge(format!("body is larger than the {limit} byte limit"))
        }
        // The counting stream above reports an over-limit body through
        // here, and it is a 413 whichever layer noticed.
        M::StreamReadFailed(ref inner) if inner.to_string().contains("byte limit") => {
            Error::PayloadTooLarge(inner.to_string())
        }
        other => Error::BadRequest(format!("malformed multipart body: {other}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A filename is attacker-controlled text. None of these may survive
    /// as anything that can point outside the directory it is joined to.
    #[test]
    fn a_filename_cannot_name_a_directory() {
        for hostile in [
            "../../etc/passwd",
            "..\\..\\windows\\system32\\drivers\\etc\\hosts",
            "/etc/shadow",
            "dir/sub/file.txt",
            "C:\\boot.ini",
            "....//....//etc/passwd",
        ] {
            let safe = safe_file_name(hostile).unwrap_or_default();
            assert!(!safe.contains('/'), "{hostile} -> {safe}");
            assert!(!safe.contains('\\'), "{hostile} -> {safe}");
            assert!(!safe.contains(".."), "{hostile} -> {safe}");
            let joined = Path::new("/srv/uploads").join(&safe);
            assert_eq!(
                joined.parent(),
                Some(Path::new("/srv/uploads")),
                "{hostile} escaped to {joined:?}"
            );
        }
    }

    #[test]
    fn a_filename_with_nothing_usable_is_refused() {
        for empty in ["", ".", "..", "...", "/", "..\\", "   ", "\u{0}"] {
            assert_eq!(safe_file_name(empty), None, "{empty:?} was accepted");
        }
    }

    #[test]
    fn an_ordinary_filename_survives() {
        assert_eq!(safe_file_name("photo.jpg").as_deref(), Some("photo.jpg"));
        assert_eq!(
            safe_file_name("my report (final).pdf").as_deref(),
            Some("my report (final).pdf")
        );
        assert_eq!(
            safe_file_name("uploads/holiday.png").as_deref(),
            Some("holiday.png")
        );
        // A control character is dropped, the rest of the name stays.
        assert_eq!(safe_file_name("a\nb.txt").as_deref(), Some("ab.txt"));
    }

    #[test]
    fn the_defaults_are_bounded() {
        let limits = Limits::default();
        assert_eq!(limits.max_fields, 1000);
        assert!(limits.max_field_size > 0);
        assert!(limits.max_file_size > 0);
    }
}
