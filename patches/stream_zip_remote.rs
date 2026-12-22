//! HTTP Range-backed ZIP reader. The archive itself is never materialized on disk.
//! Each extraction worker owns one seekable reader and one bounded 256 KiB range cache.

use std::fs;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, ACCEPT_ENCODING, CONTENT_RANGE, RANGE};
use reqwest::StatusCode;
use tokio_util::sync::CancellationToken;
use zip::ZipArchive;

use crate::safe::{self, Limits, Staging, Writer};
use crate::{Error, Report, Subfolder};

const RANGE_CACHE_BYTES: u64 = 1024 * 1024;
const MAX_CENTRAL_DIRECTORY_BYTES: u64 = 128 * 1024 * 1024;
const MAX_ZIP_ENTRIES: usize = 100_000;
const MAX_WORKERS: usize = 30;
const MAX_EXTRACT_BYTES: u64 = 20 * 1024 * 1024 * 1024;
const SAFETY_RESERVE_BYTES: u64 = 64 * 1024 * 1024;

static NEXT_WORKDIR: AtomicU64 = AtomicU64::new(0);

/// Progress shared with the Android controller while the synchronous ZIP workers run.
#[derive(Clone, Default)]
pub struct RemoteZipProgress {
    pub downloaded: Arc<AtomicU64>,
    pub total: Arc<AtomicU64>,
    pub active: Arc<AtomicU32>,
}

struct ActiveRequest(Arc<AtomicU32>);

impl ActiveRequest {
    fn new(active: Arc<AtomicU32>) -> Self {
        active.fetch_add(1, Ordering::Relaxed);
        Self(active)
    }
}

impl Drop for ActiveRequest {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Clone)]
struct RemoteSource {
    client: Client,
    url: String,
    headers: HeaderMap,
    total: u64,
    tail_start: u64,
    tail: Arc<Vec<u8>>,
    central_start: u64,
    central: Arc<Vec<u8>>,
    cancel: CancellationToken,
    progress: RemoteZipProgress,
}

impl RemoteSource {
    fn open(
        url: &str,
        headers: HeaderMap,
        cancel: CancellationToken,
        progress: RemoteZipProgress,
    ) -> Result<Arc<Self>, Error> {
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::limited(10))
            .timeout(Duration::from_secs(20))
            .build()
            .map_err(|e| Error::Damaged(format!("HTTP client: {e}")))?;

        if cancel.is_cancelled() {
            return Err(Error::Damaged("cancelled".into()));
        }

        let probe_guard = ActiveRequest::new(progress.active.clone());
        let probe = client
            .get(url)
            .headers(headers.clone())
            .header(ACCEPT_ENCODING, "identity")
            .header(RANGE, "bytes=0-0")
            .send()
            .map_err(|e| Error::Damaged(format!("Range probe failed: {e}")))?;
        let (probe_start, probe_end, total) = parse_content_range(
            probe.headers()
                .get(CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| Error::Damaged("server omitted Content-Range".into()))?,
        )
        .ok_or_else(|| Error::Damaged("invalid Content-Range response".into()))?;
        if probe.status() != StatusCode::PARTIAL_CONTENT || probe_start != 0 || probe_end != 0 {
            drop(probe_guard);
            return Err(Error::Damaged(
                "streaming ZIP requires a server that honors HTTP byte ranges".into(),
            ));
        }
        let probe_body = probe
            .bytes()
            .map_err(|e| Error::Damaged(format!("Range probe body: {e}")))?;
        drop(probe_guard);
        if probe_body.len() != 1 || total == 0 {
            return Err(Error::Damaged("invalid byte-range probe body".into()));
        }
        progress.total.store(total, Ordering::Relaxed);
        progress.downloaded.fetch_add(1, Ordering::Relaxed);

        let tail_len = total.min(65_685);
        let tail_start = total - tail_len;
        let tail = fetch_range(
            &client,
            url,
            &headers,
            tail_start,
            total - 1,
            total,
            &cancel,
            &progress,
        )
        .map_err(Error::Io)?;

        let (entries, central_end, central_size, central_offset) =
            locate_central_directory(&tail, tail_start, total, &client, url, &headers, &cancel, &progress)
                .map_err(Error::Io)?;

        if entries > MAX_ZIP_ENTRIES as u64 {
            return Err(Error::TooMany);
        }
        if central_size > MAX_CENTRAL_DIRECTORY_BYTES {
            return Err(Error::TooBig {
                would: central_size,
                limit: MAX_CENTRAL_DIRECTORY_BYTES,
            });
        }
        let central_start = central_end
            .checked_sub(central_size)
            .ok_or_else(|| Error::Damaged("central directory offset underflow".into()))?;
        if central_start > total || central_end > total || central_offset > central_start {
            return Err(Error::Damaged(
                "unsupported or damaged ZIP central directory layout".into(),
            ));
        }

        let central = if central_size == 0 {
            Vec::new()
        } else {
            fetch_range(
                &client,
                url,
                &headers,
                central_start,
                central_end - 1,
                total,
                &cancel,
                &progress,
            )
            .map_err(Error::Io)?
        };

        Ok(Arc::new(Self {
            client,
            url: url.to_owned(),
            headers,
            total,
            tail_start,
            tail: Arc::new(tail),
            central_start,
            central: Arc::new(central),
            cancel,
            progress,
        }))
    }

    fn reader(self: &Arc<Self>) -> RemoteZipReader {
        RemoteZipReader {
            source: self.clone(),
            position: 0,
            cache_start: 0,
            cache: Vec::new(),
        }
    }

    fn fetch(&self, start: u64, end: u64) -> io::Result<Vec<u8>> {
        fetch_range(
            &self.client,
            &self.url,
            &self.headers,
            start,
            end,
            self.total,
            &self.cancel,
            &self.progress,
        )
    }
}

fn parse_content_range(value: &str) -> Option<(u64, u64, u64)> {
    let rest = value.strip_prefix("bytes ")?;
    let (range, total) = rest.split_once('/')?;
    let (start, end) = range.split_once('-')?;
    Some((start.parse().ok()?, end.parse().ok()?, total.parse().ok()?))
}

fn fetch_range(
    client: &Client,
    url: &str,
    headers: &HeaderMap,
    start: u64,
    end: u64,
    expected_total: u64,
    cancel: &CancellationToken,
    progress: &RemoteZipProgress,
) -> io::Result<Vec<u8>> {
    if start > end || end >= expected_total {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid HTTP range"));
    }
    if cancel.is_cancelled() {
        return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
    }

    let _active = ActiveRequest::new(progress.active.clone());
    let response = client
        .get(url)
        .headers(headers.clone())
        .header(ACCEPT_ENCODING, "identity")
        .header(RANGE, format!("bytes={start}-{end}"))
        .send()
        .map_err(io::Error::other)?;

    if response.status() != StatusCode::PARTIAL_CONTENT {
        return Err(io::Error::other(format!(
            "server stopped honoring HTTP Range (HTTP {})",
            response.status()
        )));
    }
    let range = response
        .headers()
        .get(CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_content_range)
        .ok_or_else(|| io::Error::other("invalid Content-Range response"))?;
    if range != (start, end, expected_total) {
        return Err(io::Error::other("server returned a different byte range"));
    }
    let body = response.bytes().map_err(io::Error::other)?;
    let expected_len = usize::try_from(end - start + 1)
        .map_err(|_| io::Error::other("range is too large"))?;
    if body.len() != expected_len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "short HTTP range response",
        ));
    }
    progress
        .downloaded
        .fetch_add(body.len() as u64, Ordering::Relaxed);
    Ok(body.to_vec())
}

fn u16_at(data: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_le_bytes(data.get(at..at + 2)?.try_into().ok()?))
}

fn u32_at(data: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_le_bytes(data.get(at..at + 4)?.try_into().ok()?))
}

fn u64_at(data: &[u8], at: usize) -> Option<u64> {
    Some(u64::from_le_bytes(data.get(at..at + 8)?.try_into().ok()?))
}

#[allow(clippy::too_many_arguments)]
fn locate_central_directory(
    tail: &[u8],
    tail_start: u64,
    total: u64,
    client: &Client,
    url: &str,
    headers: &HeaderMap,
    cancel: &CancellationToken,
    progress: &RemoteZipProgress,
) -> io::Result<(u64, u64, u64, u64)> {
    let eocd_index = tail
        .windows(4)
        .rposition(|w| w == b"PK\x05\x06")
        .ok_or_else(|| io::Error::other("ZIP end-of-central-directory record not found"))?;
    if eocd_index + 22 > tail.len() {
        return Err(io::Error::other("truncated ZIP end record"));
    }
    let comment_len = u16_at(tail, eocd_index + 20).unwrap_or(0) as usize;
    if eocd_index + 22 + comment_len != tail.len() {
        return Err(io::Error::other("invalid ZIP end-record comment length"));
    }

    let disk = u16_at(tail, eocd_index + 4).unwrap_or(u16::MAX);
    let central_disk = u16_at(tail, eocd_index + 6).unwrap_or(u16::MAX);
    let disk_entries = u16_at(tail, eocd_index + 8).unwrap_or(u16::MAX) as u64;
    let entries16 = u16_at(tail, eocd_index + 10).unwrap_or(u16::MAX) as u64;
    let size32 = u32_at(tail, eocd_index + 12).unwrap_or(u32::MAX) as u64;
    let offset32 = u32_at(tail, eocd_index + 16).unwrap_or(u32::MAX) as u64;

    if disk != 0 || central_disk != 0 {
        return Err(io::Error::other("multi-disk ZIP archives are not supported"));
    }

    let eocd_offset = tail_start + eocd_index as u64;
    let mut entries = entries16;
    let mut central_size = size32;
    let mut central_offset = offset32;
    let mut central_end = eocd_offset;

    // A ZIP64 locator sits immediately before EOCD. Use it even when the legacy fields fit,
    // because a ZIP64 archive may still have small entry sizes/counts.
    if eocd_index >= 20 && tail.get(eocd_index - 20..eocd_index - 16) == Some(b"PK\x06\x07") {
        let locator = &tail[eocd_index - 20..eocd_index];
        let locator_disk = u32_at(locator, 4).unwrap_or(u32::MAX);
        let zip64_offset = u64_at(locator, 8)
            .ok_or_else(|| io::Error::other("invalid ZIP64 locator"))?;
        let disks = u32_at(locator, 16).unwrap_or(0);
        if locator_disk != 0 || disks != 1 {
            return Err(io::Error::other("multi-disk ZIP64 archives are not supported"));
        }
        let zip64 = fetch_range(
            client,
            url,
            headers,
            zip64_offset,
            zip64_offset + 55,
            total,
            cancel,
            progress,
        )?;
        if zip64.get(0..4) != Some(b"PK\x06\x06") {
            return Err(io::Error::other("invalid ZIP64 end record"));
        }
        let record_size = u64_at(&zip64, 4).unwrap_or(0);
        if record_size < 44 {
            return Err(io::Error::other("truncated ZIP64 end record"));
        }
        let zip64_disk = u32_at(&zip64, 16).unwrap_or(u32::MAX);
        let zip64_central_disk = u32_at(&zip64, 20).unwrap_or(u32::MAX);
        let entries_on_disk = u64_at(&zip64, 24).unwrap_or(u64::MAX);
        entries = u64_at(&zip64, 32).unwrap_or(u64::MAX);
        central_size = u64_at(&zip64, 40).unwrap_or(u64::MAX);
        central_offset = u64_at(&zip64, 48).unwrap_or(u64::MAX);
        if zip64_disk != 0 || zip64_central_disk != 0 || entries_on_disk != entries {
            return Err(io::Error::other("multi-disk ZIP64 archives are not supported"));
        }
        central_end = zip64_offset;
    } else if entries16 == u16::MAX as u64
        || disk_entries == u16::MAX as u64
        || size32 == u32::MAX as u64
        || offset32 == u32::MAX as u64
    {
        return Err(io::Error::other("ZIP64 locator is missing"));
    } else if disk_entries != entries16 {
        return Err(io::Error::other("inconsistent ZIP entry count"));
    }

    if central_size > MAX_CENTRAL_DIRECTORY_BYTES {
        return Err(io::Error::other("ZIP central directory exceeds the 128 MiB safety limit"));
    }
    if central_offset > central_end || central_end > total {
        return Err(io::Error::other("invalid ZIP central directory bounds"));
    }
    Ok((entries, central_end, central_size, central_offset))
}

struct RemoteZipReader {
    source: Arc<RemoteSource>,
    position: u64,
    cache_start: u64,
    cache: Vec<u8>,
}

impl RemoteZipReader {
    fn fill_cache(&mut self) -> io::Result<()> {
        let start = self.position;
        let mut end_exclusive = start
            .saturating_add(RANGE_CACHE_BYTES)
            .min(self.source.total);
        for special_start in [self.source.central_start, self.source.tail_start] {
            if special_start > start {
                end_exclusive = end_exclusive.min(special_start);
            }
        }
        if end_exclusive <= start {
            return Err(io::Error::other("unable to fill ZIP range cache"));
        }
        self.cache = self.source.fetch(start, end_exclusive - 1)?;
        self.cache_start = start;
        Ok(())
    }
}

impl Read for RemoteZipReader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }
        if self.source.cancel.is_cancelled() {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
        if self.position >= self.source.total {
            return Ok(0);
        }

        let max_len = output
            .len()
            .min(usize::try_from(self.source.total - self.position).unwrap_or(usize::MAX));
        let mut written = 0usize;

        while written < max_len {
            if self.position >= self.source.central_start
                && self.position < self.source.central_start + self.source.central.len() as u64
            {
                let offset = (self.position - self.source.central_start) as usize;
                let available = self.source.central.len() - offset;
                let n = available.min(max_len - written);
                output[written..written + n]
                    .copy_from_slice(&self.source.central[offset..offset + n]);
                self.position += n as u64;
                written += n;
                continue;
            }

            if self.position >= self.source.tail_start
                && self.position < self.source.tail_start + self.source.tail.len() as u64
            {
                let offset = (self.position - self.source.tail_start) as usize;
                let available = self.source.tail.len() - offset;
                let n = available.min(max_len - written);
                output[written..written + n]
                    .copy_from_slice(&self.source.tail[offset..offset + n]);
                self.position += n as u64;
                written += n;
                continue;
            }

            let cache_end = self.cache_start + self.cache.len() as u64;
            if self.position < self.cache_start || self.position >= cache_end {
                self.fill_cache()?;
            }
            let offset = (self.position - self.cache_start) as usize;
            let available = self.cache.len() - offset;
            let n = available.min(max_len - written);
            output[written..written + n].copy_from_slice(&self.cache[offset..offset + n]);
            self.position += n as u64;
            written += n;
        }
        Ok(written)
    }
}

impl Seek for RemoteZipReader {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let next = match from {
            SeekFrom::Start(n) => n as i128,
            SeekFrom::Current(n) => self.position as i128 + n as i128,
            SeekFrom::End(n) => self.source.total as i128 + n as i128,
        };
        if next < 0 || next > u64::MAX as i128 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid ZIP seek"));
        }
        self.position = next as u64;
        Ok(self.position)
    }
}

struct RemoteEntry {
    index: usize,
    name: String,
    size: u64,
    mode: Option<u32>,
}

struct BudgetReader<'a> {
    inner: &'a mut dyn Read,
    used: Arc<AtomicU64>,
    limit: u64,
    cancel: CancellationToken,
}

impl Read for BudgetReader<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if self.cancel.is_cancelled() {
            return Err(io::Error::new(io::ErrorKind::ConnectionAborted, "cancelled"));
        }
        let n = self.inner.read(output)?;
        if n > 0 {
            let previous = self.used.fetch_add(n as u64, Ordering::Relaxed);
            if previous.saturating_add(n as u64) > self.limit {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "ZIP expanded data exceeds the available-space safety limit",
                ));
            }
        }
        Ok(n)
    }
}

struct WorkDir(PathBuf);

impl Drop for WorkDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn new_workdir(dest: &Path) -> io::Result<WorkDir> {
    for _ in 0..32 {
        let n = NEXT_WORKDIR.fetch_add(1, Ordering::Relaxed);
        let path = dest.join(format!(".hyperion-zip-workers-{}-{n}", std::process::id()));
        match fs::create_dir(&path) {
            Ok(()) => return Ok(WorkDir(path)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not create a temporary ZIP worker directory",
    ))
}

fn merge_worker_tree(src: &Path, dest: &Path, renamed: &mut u64) -> io::Result<()> {
    for item in fs::read_dir(src)? {
        let item = item?;
        let from = item.path();
        let file_type = item.file_type()?;
        if file_type.is_symlink() {
            continue;
        }
        let name = item.file_name();
        let mut to = dest.join(&name);

        if file_type.is_dir() {
            if fs::symlink_metadata(&to).is_ok() && !to.is_dir() {
                to = safe::numbered(&to);
                *renamed += 1;
            }
            if to.is_dir() {
                merge_worker_tree(&from, &to, renamed)?;
                fs::remove_dir(&from)?;
            } else {
                fs::rename(&from, &to)?;
            }
        } else if file_type.is_file() {
            if fs::symlink_metadata(&to).is_ok() {
                to = safe::numbered(&to);
                *renamed += 1;
            }
            fs::rename(&from, &to)?;
        }
    }
    Ok(())
}

/// Download and extract a remote ZIP without ever storing the complete archive.
/// The remote server must support single-range HTTP requests. Only unencrypted ZIP entries
/// with safe paths are written. The worker count is always capped at 30.
pub fn extract_remote_zip(
    url: &str,
    headers: HeaderMap,
    dest: &Path,
    archive_base_name: &str,
    requested_workers: usize,
    cancel: CancellationToken,
    progress: RemoteZipProgress,
) -> Result<Report, Error> {
    fs::create_dir_all(dest)?;
    let source = RemoteSource::open(url, headers, cancel.clone(), progress.clone())?;

    let mut validation_zip = ZipArchive::new(source.reader())
        .map_err(|e| crate::zip_fmt::zip_error(e, None))?;
    crate::zip_fmt::refuse_overlaps(&mut validation_zip, None)?;

    if validation_zip.len() > MAX_ZIP_ENTRIES {
        return Err(Error::TooMany);
    }

    let mut files = Vec::new();
    let mut directories = Vec::new();
    let mut skipped = Vec::new();
    let mut expanded_total = 0u64;

    for index in 0..validation_zip.len() {
        let entry = validation_zip
            .by_index_raw(index)
            .map_err(|e| crate::zip_fmt::zip_error(e, None))?;
        let name = entry
            .name()
            .map(|n| n.into_owned())
            .map_err(|e| crate::zip_fmt::zip_error(e, None))?;

        if entry.encrypted() {
            return Err(Error::NeedsPassword);
        }
        if entry.is_symlink() {
            skipped.push((name, "link"));
            continue;
        }

        let mode = entry.unix_mode();
        let kind = mode.map(|m| m & 0o170000).unwrap_or(0);
        if !entry.is_dir() && kind != 0 && kind != 0o100000 {
            skipped.push((name, "not a regular file"));
            continue;
        }

        let relative = match safe::rel_path(&name, 64) {
            Ok(path) => path,
            Err(why) => {
                skipped.push((name, why));
                continue;
            }
        };

        if entry.is_dir() {
            directories.push(relative);
            continue;
        }

        let size = entry.size();
        expanded_total = expanded_total
            .checked_add(size)
            .ok_or_else(|| Error::Damaged("ZIP expanded size overflow".into()))?;
        files.push(RemoteEntry {
            index,
            name,
            size,
            mode,
        });
    }
    drop(validation_zip);

    let available = mdm_engine::disk::volume_of(dest)
        .map(|v| v.free)
        .unwrap_or(MAX_EXTRACT_BYTES);
    let limit = MAX_EXTRACT_BYTES.min(available.saturating_sub(SAFETY_RESERVE_BYTES));
    if expanded_total > limit {
        return Err(Error::TooBig {
            would: expanded_total,
            limit,
        });
    }

    let staging = Staging::new(dest)?;
    for relative in directories {
        fs::create_dir_all(staging.path().join(relative))?;
    }

    let workdir = new_workdir(dest)?;
    let workers = requested_workers.clamp(1, MAX_WORKERS).min(files.len().max(1));
    let next = Arc::new(AtomicUsize::new(0));
    let used = Arc::new(AtomicU64::new(0));
    let files = Arc::new(files);
    let mut renamed_total = 0u64;
    for worker_id in 0..workers {
        fs::create_dir_all(workdir.0.join(format!("worker-{worker_id}")))?;
    }

    let (worker_written, worker_skipped, worker_error) = thread::scope(|scope| {
        let mut handles = Vec::new();

        for worker_id in 0..workers {
            let source = source.clone();
            let files = files.clone();
            let next = next.clone();
            let used = used.clone();
            let cancel = cancel.clone();
            let root = workdir.0.join(format!("worker-{worker_id}"));
            handles.push(scope.spawn(move || -> Result<(u64, Vec<(String, &'static str)>), String> {
                let mut zip = ZipArchive::new(source.reader()).map_err(|e| e.to_string())?;
                let mut writer = Writer::new(
                    &root,
                    Limits {
                        total: limit,
                        entries: MAX_ZIP_ENTRIES as u64,
                        depth: 64,
                    },
                    None,
                );

                loop {
                    if cancel.is_cancelled() {
                        return Err("cancelled".into());
                    }
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= files.len() {
                        break;
                    }
                    let meta = &files[i];
                    let mut entry = zip.by_index(meta.index).map_err(|e| e.to_string())?;
                    let mut budget = BudgetReader {
                        inner: &mut entry,
                        used: used.clone(),
                        limit,
                        cancel: cancel.clone(),
                    };
                    writer
                        .file(&meta.name, Some(meta.size), &mut budget, meta.mode)
                        .map_err(|e| e.to_string())?;
                }

                Ok((writer.bytes(), writer.take_skipped()))
            }));
        }

        let mut bytes = 0u64;
        let mut skips = Vec::new();
        let mut error = None;
        for handle in handles {
            match handle.join() {
                Ok(Ok((worker_bytes, worker_skips))) => {
                    bytes = bytes.saturating_add(worker_bytes);
                    skips.extend(worker_skips);
                }
                Ok(Err(message)) => {
                    if error.is_none() {
                        error = Some(message);
                    }
                }
                Err(_) => {
                    if error.is_none() {
                        error = Some("ZIP worker panicked".into());
                    }
                }
            }
        }
        (bytes, skips, error)
    });

    if let Some(message) = worker_error {
        return Err(Error::Damaged(message));
    }
    skipped.extend(worker_skipped);

    for worker_id in 0..workers {
        let root = workdir.0.join(format!("worker-{worker_id}"));
        merge_worker_tree(&root, staging.path(), &mut renamed_total)?;
    }

    let mut on_file = |_path: &Path| {};
    let (mut report, placed) = staging.place(archive_base_name, Subfolder::Smart, &mut on_file)?;
    report.files = placed;
    report.bytes = worker_written;
    report.skipped = skipped;
    report.renamed = report.renamed.saturating_add(renamed_total);
    progress.downloaded.store(source.total, Ordering::Relaxed);
    progress.total.store(source.total, Ordering::Relaxed);
    Ok(report)
}
