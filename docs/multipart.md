# Multipart uploads

Blocks that list signatures below are listings rather than examples: they
are marked `ignore` so the build does not try to compile a declaration out
of context. Everything else on this page is compiled by `cargo test`.

Behind the `multipart` feature, built on `multer`. Fields arrive one at a
time and a field's bytes arrive in chunks, so an upload is never held whole
unless the handler asks for it.

```rust,ignore
impl Multipart {
    pub fn from_body(req: &mut ToxiRequest) -> Result<Self>;
    pub fn from_body_with(req: &mut ToxiRequest, limits: Limits) -> Result<Self>;
    pub async fn next_field(&mut self) -> Result<Option<Field>>;
    pub fn fields_read(&self) -> usize;
}

impl FromRequest for Multipart { /* == from_body */ }

impl Field {
    pub fn name(&self) -> Option<&str>;
    pub fn file_name(&self) -> Option<&str>;
    pub fn safe_file_name(&self) -> Option<String>;
    pub fn content_type(&self) -> Option<&str>;
    pub fn headers(&self) -> &http::HeaderMap;
    pub fn index(&self) -> usize;
    pub fn bytes_read(&self) -> u64;
    pub async fn chunk(&mut self) -> Result<Option<Bytes>>;
    pub async fn bytes(self) -> Result<Bytes>;
    pub async fn text(self) -> Result<String>;
    pub async fn save_in(self, dir: impl AsRef<Path>) -> Result<PathBuf>;
    pub async fn save_to(self, path: impl AsRef<Path>) -> Result<u64>;
}

pub fn safe_file_name(raw: &str) -> Option<String>;
```

`bytes`, `text`, `save_in` and `save_to` each consume the field. `chunk`
borrows it mutably and can be called until it returns `None`.

```rust
use toxi_core::multipart::Multipart;
use toxi_core::{Response, Result};

async fn upload(mut form: Multipart) -> Result<Response> {
    let mut saved = Vec::new();
    while let Some(field) = form.next_field().await? {
        match field.name() {
            Some("caption") => { let _caption = field.text().await?; }
            _ if field.file_name().is_some() => {
                saved.push(field.save_in("uploads").await?);
            }
            _ => {}
        }
    }
    Ok(Response::json(saved.len()))
}
```

Streaming a field by hand:

```rust
use tokio::io::AsyncWriteExt;
use toxi_core::multipart::Multipart;
use toxi_core::Result;

# async fn example(form: &mut Multipart, sink: &mut tokio::fs::File) -> Result<u64> {
let mut field = form.next_field().await?.expect("a field");
while let Some(chunk) = field.chunk().await? {
    sink.write_all(&chunk).await?;
}
let total = field.bytes_read();
# Ok(total)
# }
```

## Limits

```rust,ignore
pub struct Limits {
    pub max_fields: usize,      // 1000
    pub max_field_size: u64,    // 1 MiB
    pub max_file_size: u64,     // 32 MiB
}
```

Which of the two size caps applies to a field depends on whether it has a
filename: a field with one is a file and gets `max_file_size`, a field
without one is text and gets `max_field_size`.

`from_body` uses the defaults; `from_body_with` takes a `Limits` of your
own, usually as `Limits { max_fields: 10, ..Limits::default() }`.

These sit **on top of** the server's `with_body_limit`, which governs the
request as a whole and is counted as the body streams, so a chunked upload
that declares no length is still held to it. The field cap is checked
before each field is pulled.

`chunk` is the one path not bounded by the size caps. It hands bytes
straight on and the caller owns every one of them; `bytes_read` is the
running total.

Anything over a cap is `Error::PayloadTooLarge`, so 413. A malformed body
is `Error::BadRequest`, 400, and so is a missing or unparsable
`Content-Type`.

## Filenames

`file_name()` is the raw name the client sent. **Treat it as untrusted.**
It may contain path separators, `..`, control characters, or nothing
usable at all.

`safe_file_name()` reduces it to something that can only name a file:

1. take the tail after the last `/` **or** `\`, so a Windows path is
   handled on a Unix host too,
2. drop every control character, NUL, `/` and `\`,
3. trim whitespace, then leading dots and spaces, then whitespace again,
4. return `None` if nothing is left, or if what is left is only dots.

So `uploads/holiday.png` becomes `holiday.png`, `a\nb.txt` becomes
`ab.txt`, `my report (final).pdf` is unchanged, and `""`, `"."`, `".."`,
`"..."`, `"/"`, `"..\\"`, `"   "` and a lone NUL all become `None`. The
same logic is available as a free function.

`save_in(dir)` uses `safe_file_name`, refuses a field whose filename
reduces to nothing rather than inventing one, joins the result onto the
directory and then checks that the joined path's parent is still exactly
that directory. It returns the `PathBuf` it wrote. It does not create the
directory, and it does not avoid overwriting a file of the same name.

`save_to(path)` lets the application pick the path, with nothing from the
request in it, and returns the number of bytes written.

Both delete the partial file if a chunk fails to arrive, if a write fails,
or if the size cap is hit partway. A half-written upload is worse than
none.
