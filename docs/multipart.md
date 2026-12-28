# Multipart uploads

Needs the `multipart` feature. Take `Multipart` as an extractor and read
the fields one at a time. Each field streams, so large files are not held
in memory unless you ask.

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

## Reading a field

`Field` has `name()`, `file_name()`, `content_type()` and `headers()`. Read
its contents with one of:

| Method | Result |
| --- | --- |
| `text()` | the whole field as a `String` |
| `bytes()` | the whole field as `Bytes` |
| `save_in(dir)` | writes to `dir` under a safe file name, returns the path |
| `save_to(path)` | writes to a path you choose, returns the byte count |
| `chunk()` | the next chunk, for streaming yourself |

To stream a field yourself:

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

| Limit | Default |
| --- | --- |
| `max_fields` | 1000 |
| `max_field_size` (text fields) | 1 MiB |
| `max_file_size` (fields with a file name) | 32 MiB |

Set your own with `Multipart::from_body_with`:

```rust
use toxi_core::multipart::{Limits, Multipart};
use toxi_core::{Request, Response, Result};

async fn upload(mut req: Request) -> Result<Response> {
    let limits = Limits { max_fields: 10, ..Limits::default() };
    let mut form = Multipart::from_body_with(&mut req, limits)?;
    let mut count = 0;
    while let Some(field) = form.next_field().await? {
        field.bytes().await?;
        count += 1;
    }
    Ok(Response::json(count))
}
```

The server's `with_body_limit` also applies to the whole request. Going
over a limit returns 413. A malformed body returns 400. `chunk()` is not
limited by `max_file_size`; check `bytes_read()` if you need a cap.

## File names

`file_name()` is exactly what the client sent. Do not use it as a path.

`safe_file_name()` strips directories, control characters and leading
dots, and returns `None` if nothing usable is left. For example
`uploads/holiday.png` becomes `holiday.png`. `save_in` uses it and refuses
fields without a usable name.

`save_in` does not create the directory and will overwrite a file with the
same name. If an upload fails partway, the partial file is deleted.
