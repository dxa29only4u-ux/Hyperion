from pathlib import Path

def edit(path, old, new):
    p = Path(path)
    s = p.read_text()
    if s.count(old) != 1:
        raise SystemExit(f"{path}: expected one patch anchor, found {s.count(old)}")
    p.write_text(s.replace(old, new))

# The async ZIP reader handles non-seekable HTTP bodies and validates the central directory.
edit(
    "upstream/crates/extract/Cargo.toml",
    "mdm-engine.workspace = true\ntracing.workspace = true\n",
    """mdm-engine.workspace = true
tracing.workspace = true
crc32fast.workspace = true
futures-lite = "2.7.0"
tokio.workspace = true
astral_async_zip = { version = "0.0.24", default-features = false, features = [
    "tokio", "deflate-read", "deflate64-read", "bzip2-read", "lzma-read", "zstd-read", "xz-read"
] }
"""
)

# Reuse the same path-safety, zip-bomb limits, staging and no-overwrite behavior as disk extraction.
edit(
    "upstream/crates/extract/src/lib.rs",
    "mod zip_fmt;\n",
    "mod zip_fmt;\nmod zip_stream;\n",
)
edit(
    "upstream/crates/extract/src/lib.rs",
    "/// Extract \`archive\` (a split archive's first volume) as \`policy\` says.\npub fn extract(",
    """/// Extract a ZIP from a non-seekable stream without ever saving the archive itself.
/// The archive path is used only for its name; it is not created.
pub async fn extract_zip_stream<R>(
    reader: R,
    archive: &Path,
    policy: &mut Policy<'_>,
) -> Result<Report, Error>
where
    R: tokio::io::AsyncBufRead + Unpin,
{
    let staging = safe::Staging::new(&policy.dest)?;
    let mut writer = safe::Writer::new(staging.path(), policy.limits, policy.cancel);
    zip_stream::extract(reader, &mut writer).await?;
    let skipped = writer.take_skipped();
    let (mut report, placed) =
        staging.place(&base_name(archive), policy.subfolder, policy.on_file)?;
    report.skipped = skipped;
    report.files = placed;
    report.bytes = writer.bytes();
    Ok(report)
}

/// Extract \`archive\` (a split archive's first volume) as \`policy\` says.
pub fn extract("""
)

# Async counterpart of safe::Writer::file; preserves all existing traversal, symlink,
# duplicate-name, cancellation and decompression-budget protections.
edit(
    "upstream/crates/extract/src/safe.rs",
    "    /// A file entry:\n    /// its bytes read from \`data\` (at most \`size\` and a little more when the archive says it).\n    pub fn file(",
    """    /// Drain an async entry that must not be written, under the same decompression budget.
    pub(crate) async fn drain_async<R: futures_lite::io::AsyncRead + Unpin>(
        &mut self,
        name: &str,
        size: Option<u64>,
        data: &mut R,
    ) -> Result<(u64, u32), Error> {
        use futures_lite::io::AsyncReadExt;
        let entry_cap = size.map(|s| s.saturating_add(1 << 20));
        let mut buf = vec![0u8; 64 * 1024];
        let mut this = 0u64;
        let mut hash = crc32fast::Hasher::new();
        loop {
            let n = data.read(&mut buf).await.map_err(read_error)?;
            if n == 0 {
                return Ok((this, hash.finalize()));
            }
            this += n as u64;
            if entry_cap.is_some_and(|c| this > c) {
                return Err(Error::Damaged(format!("{name} is bigger than it says")));
            }
            self.charge(n as u64)?;
            hash.update(&buf[..n]);
            if self.cancelled() {
                return Err(Error::Cancelled);
            }
        }
    }

    /// A file entry read from a non-seekable async archive stream.
    /// Returns its actual uncompressed byte count and CRC32.
    pub(crate) async fn file_async<R: futures_lite::io::AsyncRead + Unpin>(
        &mut self,
        name: &str,
        size: Option<u64>,
        data: &mut R,
        mode: Option<u32>,
    ) -> Result<(u64, u32), Error> {
        self.count()?;
        let rel = match rel_path(name, self.limits.depth) {
            Ok(r) => r,
            Err(why) => {
                self.skip(name, why);
                return self.drain_async(name, size, data).await;
            }
        };
        let mut path = self.root.join(&rel);
        if let Some(parent) = path.parent() {
            if through_link(&self.root, parent) {
                self.skip(name, "through a link");
                return self.drain_async(name, size, data).await;
            }
            fs::create_dir_all(parent)?;
        }
        if fs::symlink_metadata(&path).is_ok() {
            path = numbered(&path);
        }
        let mut out = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        let entry_cap = size.map(|s| s.saturating_add(1 << 20));
        let mut buf = vec![0u8; 256 * 1024];
        let mut this = 0u64;
        let mut hash = crc32fast::Hasher::new();
        loop {
            let n = futures_lite::io::AsyncReadExt::read(data, &mut buf)
                .await
                .map_err(read_error)?;
            if n == 0 {
                break;
            }
            this += n as u64;
            if entry_cap.is_some_and(|c| this > c) {
                return Err(Error::Damaged(format!("{name} is bigger than it says")));
            }
            self.written += n as u64;
            self.charge(n as u64)?;
            hash.update(&buf[..n]);
            out.write_all(&buf[..n])?;
            if self.cancelled() {
                return Err(Error::Cancelled);
            }
        }
        out.flush()?;
        drop(out);
        set_mode(&path, mode);
        Ok((this, hash.finalize()))
    }

    /// A file entry:
    /// its bytes read from \`data\` (at most \`size\` and a little more when the archive says it).
    pub fn file("""
)

# New streaming ZIP parser. It validates every entry against its local header / data descriptor
# and the final central directory, including CRC32, before the staging folder is committed.
Path("upstream/crates/extract/src/zip_stream.rs").write_text(r"""//! Safe extraction of ZIP entries from a non-seekable source (HTTP response body).
//! No archive-sized temporary file is created.
use std::collections::HashMap;

use async_zip::base::read::cd::{CentralDirectoryReader, Entry as CdEntry};
use async_zip::base::read::stream::ZipFileReader;
use futures_lite::io::AsyncReadExt as _;

use crate::safe::Writer;
use crate::Error;

struct LocalEntry {
    name: String,
    crc: u32,
    compressed: u64,
    uncompressed: u64,
}

fn damaged(error: impl std::fmt::Display) -> Error {
    Error::Damaged(error.to_string())
}

pub async fn extract<R>(
    reader: R,
    writer: &mut Writer<'_>,
) -> Result<(), Error>
where
    R: tokio::io::AsyncBufRead + Unpin,
{
    let mut zip = ZipFileReader::with_tokio(reader);
    let mut local_entries = HashMap::<u64, LocalEntry>::new();

    while let Some(mut current) = zip.next_with_entry().await.map_err(damaged)? {
        let (name, is_dir, has_descriptor, declared_crc, declared_size, declared_compressed, offset) = {
            let entry = current.reader().entry();
            (
                entry.filename().as_str().map_err(damaged)?.to_owned(),
                entry.dir().map_err(damaged)?,
                entry.data_descriptor(),
                entry.crc32(),
                entry.uncompressed_size(),
                entry.compressed_size(),
                entry.file_offset(),
            )
        };

        let (actual_size, actual_crc) = if is_dir {
            writer.dir(&name)?;
            writer.drain_async(&name, Some(declared_size), current.reader_mut()).await?
        } else {
            writer
                .file_async(
                    &name,
                    (!has_descriptor).then_some(declared_size),
                    current.reader_mut(),
                    None,
                )
                .await?
        };

        let (descriptor, next) = current.done().await.map_err(damaged)?;
        let (compressed, uncompressed, expected_crc) = match descriptor {
            Some(d) => (d.compressed_size, d.uncompressed_size, d.crc),
            None => (declared_compressed, declared_size, declared_crc),
        };

        if actual_size != uncompressed {
            return Err(Error::Damaged(format!(
                "{name}: uncompressed size mismatch (expected {uncompressed}, got {actual_size})"
            )));
        }
        if actual_crc != expected_crc {
            return Err(Error::Damaged(format!("{name}: CRC32 mismatch")));
        }
        if has_descriptor && descriptor.is_none() {
            return Err(Error::Damaged(format!("{name}: missing ZIP data descriptor")));
        }

        if local_entries
            .insert(
                offset,
                LocalEntry {
                    name,
                    crc: actual_crc,
                    compressed,
                    uncompressed,
                },
            )
            .is_some()
        {
            return Err(Error::Damaged("duplicate ZIP local-header offset"));
        }
        zip = next;
    }

    // ZIP metadata is at the end. Validate it before exposing any extracted files.
    let offset = zip.offset();
    let raw = zip.into_inner().await;
    let mut central = CentralDirectoryReader::new(raw, offset);
    loop {
        match central.next().await.map_err(damaged)? {
            CdEntry::CentralDirectoryEntry(entry) => {
                let name = entry.filename().as_str().map_err(damaged)?.to_owned();
                let local = local_entries
                    .remove(&entry.file_offset())
                    .ok_or_else(|| Error::Damaged(format!("{name}: no matching local entry")))?;
                if name != local.name
                    || entry.crc32() != local.crc
                    || entry.compressed_size() != local.compressed
                    || entry.uncompressed_size() != local.uncompressed
                {
                    return Err(Error::Damaged(format!(
                        "{name}: central directory does not match the downloaded entry"
                    )));
                }
            }
            CdEntry::EndOfCentralDirectoryRecord { .. } => break,
        }
    }

    if !local_entries.is_empty() {
        return Err(Error::Damaged(
            "ZIP central directory omitted one or more local entries".into(),
        ));
    }
    Ok(())
}
""")

# The Android controller streams ZIP responses directly into mdm-extract.
edit(
    "upstream/crates/android-ffi/Cargo.toml",
    "tokio.workspace = true\n",
    "tokio.workspace = true\nfutures.workspace = true\n",
)

controller = Path("upstream/crates/android-ffi/src/controller.rs")
s = controller.read_text()
anchor = "use std::sync::{Arc, Mutex};\n"
assert s.count(anchor) == 1
s = s.replace(anchor, anchor + "use std::sync::atomic::{AtomicU64, Ordering};\nuse futures::TryStreamExt;\n")

anchor = """            let req = mdm_engine::Request {
                url: parsed_url,
                headers,
                dest: mdm_engine::Destination::File(PathBuf::from(&effective_save_path)),
            };
"""
assert s.count(anchor) == 1
replacement = r"""            // ZIPs are parsed as they arrive: no complete .zip is written to storage.
            // Other formats retain the established engine download path and auto-extract behavior.
            if effective_save_path.to_ascii_lowercase().ends_with(".zip")
                && !Path::new(&effective_save_path).is_file()
            {
                let received = Arc::new(AtomicU64::new(0));
                let stream_result: Result<(mdm_extract::Report, u64), String> = async {
                    let client = mdm_engine::http_client(&opts, &parsed_url)
                        .map_err(|e| e.to_string())?;
                    let response = client
                        .get(parsed_url.clone())
                        .headers(headers.clone())
                        .send()
                        .await
                        .map_err(|e| format!("ZIP request failed: {e}"))?;
                    if !response.status().is_success() {
                        return Err(format!("ZIP server answered {}", response.status()));
                    }
                    let announced_size = response.content_length().unwrap_or(0);
                    let count = received.clone();
                    let body = response
                        .bytes_stream()
                        .map_ok(move |chunk| {
                            count.fetch_add(chunk.len() as u64, Ordering::Relaxed);
                            chunk
                        })
                        .map_err(std::io::Error::other);
                    let reader = tokio::io::BufReader::new(
                        tokio_util::io::StreamReader::new(body),
                    );
                    let archive_path = PathBuf::from(&effective_save_path);
                    let dest = archive_path
                        .parent()
                        .ok_or_else(|| "ZIP destination has no parent folder".to_string())?
                        .to_path_buf();
                    let mut on_file = |_: &Path| {};
                    let mut policy = mdm_extract::Policy {
                        dest,
                        subfolder: mdm_extract::Subfolder::Always,
                        password: None,
                        limits: mdm_extract::Limits::default(),
                        tool: None,
                        hatchzip: None,
                        in_place: false,
                        runs: None,
                        on_file: &mut on_file,
                        cancel: None,
                    };
                    let extraction = mdm_extract::extract_zip_stream(
                        reader,
                        &archive_path,
                        &mut policy,
                    );
                    tokio::pin!(extraction);
                    let mut tick = tokio::time::interval(Duration::from_millis(150));
                    let mut previous_bytes = 0u64;
                    let mut previous_speed = 0u64;
                    let mut previous_tick = std::time::Instant::now();

                    let report = loop {
                        tokio::select! {
                            _ = cancel_token.cancelled() => {
                                return Err("cancelled".to_string());
                            }
                            result = &mut extraction => {
                                break result.map_err(|e| format!("ZIP extraction failed: {e}"))?;
                            }
                            _ = tick.tick() => {
                                let current = received.load(Ordering::Relaxed);
                                let elapsed = previous_tick.elapsed().as_secs_f64().max(0.05);
                                let raw_speed = ((current.saturating_sub(previous_bytes)) as f64 / elapsed) as u64;
                                let speed = if previous_speed > 0 && raw_speed == 0 {
                                    previous_speed * 4 / 5
                                } else if previous_speed > 0 {
                                    (previous_speed * 2 + raw_speed) / 3
                                } else {
                                    raw_speed
                                };
                                previous_bytes = current;
                                previous_speed = speed;
                                previous_tick = std::time::Instant::now();

                                let mut st = state_arc.lock().unwrap();
                                if let Some(d) = st.downloads.iter_mut().find(|d| d.id == id) {
                                    d.downloaded_bytes = current;
                                    d.total_bytes = announced_size.max(current);
                                    d.speed_bps = speed;
                                    d.eta_seconds = if speed > 0 && announced_size > current {
                                        Some((announced_size - current) / speed)
                                    } else {
                                        None
                                    };
                                    d.resumable = false;
                                    d.active_connections = 1;
                                }
                            }
                        }
                    };
                    Ok((report, received.load(Ordering::Relaxed)))
                }.await;

                let mut st = state_arc.lock().unwrap();
                if let Some(d) = st.downloads.iter_mut().find(|d| d.id == id) {
                    match stream_result {
                        Ok((report, bytes)) => {
                            d.status = "Completed".to_string();
                            d.downloaded_bytes = bytes;
                            d.total_bytes = bytes;
                            d.speed_bps = 0;
                            d.eta_seconds = Some(0);
                            d.active_connections = 0;
                            d.resumable = false;
                            // The completed item now points to the extracted folder, not to a
                            // ZIP file that intentionally was never stored.
                            d.save_path = report.folder.to_string_lossy().into_owned();
                            if let Some(name) = report.folder.file_name().and_then(|n| n.to_str()) {
                                d.name = name.to_string();
                            }
                            d.error_message = None;
                        }
                        Err(message) => {
                            if d.status != "Paused" && d.status != "Queued" {
                                d.status = "Failed".to_string();
                                d.error_message = Some(message);
                            }
                            d.speed_bps = 0;
                            d.active_connections = 0;
                            d.resumable = false;
                        }
                    }
                }
                if let Ok(bytes) = serde_json::to_vec_pretty(&*st) {
                    let _ = craft_atomic::atomic_write(
                        &storage_dir.join("hyperstream_state.json"),
                        &bytes,
                    );
                }
                tokens_arc.lock().unwrap().remove(&id);
                return;
            }

""" + anchor
s = s.replace(anchor, replacement)
controller.write_text(s)

print("Applied streaming ZIP extraction patch.")
