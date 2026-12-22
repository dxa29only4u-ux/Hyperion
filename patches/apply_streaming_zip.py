#!/usr/bin/env python3
"""Apply Hyperion's opt-in remote ZIP streaming extraction patch."""

from pathlib import Path


def replace_exact(source: str, old: str, new: str, count: int, label: str) -> str:
    actual = source.count(old)
    if actual != count:
        raise SystemExit(f"{label}: expected {count} anchor(s), found {actual}; upstream changed.")
    return source.replace(old, new, count)


def patch(path: str, replacements: list[tuple[str, str, int, str]]) -> None:
    target = Path(path)
    if not target.is_file():
        raise SystemExit(f"Missing upstream file: {path}")
    source = target.read_text(encoding="utf-8")
    for old, new, count, label in replacements:
        source = replace_exact(source, old, new, count, f"{path}: {label}")
    target.write_text(source, encoding="utf-8")
    print(f"Patched {path}")


template = Path("../patches/stream_zip_remote.rs")
remote_zip = Path("upstream/crates/extract/src/remote_zip.rs")
if not template.is_file():
    raise SystemExit(f"Missing Hyperion ZIP implementation: {template}")
remote_zip.write_text(template.read_text(encoding="utf-8"), encoding="utf-8")

patch("upstream/Cargo.toml", [
    (
        'reqwest = { version = "0.13.5", default-features = false, features = ["rustls", "stream", "system-proxy", "socks"] }',
        'reqwest = { version = "0.13.5", default-features = false, features = ["rustls", "stream", "system-proxy", "socks", "blocking"] }',
        1, "enable blocking HTTP Range on dedicated threads",
    ),
])

patch("upstream/crates/extract/Cargo.toml", [
    ("mdm-engine.workspace = true\n", "mdm-engine.workspace = true\nreqwest.workspace = true\ntokio-util.workspace = true\n",
     1, "add remote HTTP and cancellation dependencies"),
])

patch("upstream/crates/extract/src/lib.rs", [
    ("mod zip_fmt;\n", "mod zip_fmt;\nmod remote_zip;\n", 1, "register remote ZIP module"),
    ("pub use safe::Limits;\n",
     "pub use safe::Limits;\npub use remote_zip::{RemoteZipProgress, extract_remote_zip};\n",
     1, "expose streaming ZIP API"),
])

patch("upstream/crates/extract/src/zip_fmt.rs", [
    ("fn zip_error(e: ZipError, password: Option<&str>) -> Error {",
     "pub(crate) fn zip_error(e: ZipError, password: Option<&str>) -> Error {",
     1, "reuse upstream ZIP error mapping"),
    ("fn refuse_overlaps<R: Read + Seek>(",
     "pub(crate) fn refuse_overlaps<R: Read + Seek>(",
     1, "reuse ZIP overlap protection"),
])

patch("upstream/crates/android-ffi/src/models.rs", [
    (
        "    pub cookie: Option<String>,\n}\n\n#[derive(Clone, Debug, Serialize, Deserialize)]\npub struct TorrentFileDto",
        "    pub cookie: Option<String>,\n    #[serde(default)]\n    pub stream_zip: bool,\n}\n\n#[derive(Clone, Debug, Serialize, Deserialize)]\npub struct TorrentFileDto",
        1, "persist streaming ZIP mode",
    ),
])

patch("upstream/crates/android-ffi/src/controller.rs", [
    (
        "        #[serde(default)]\n        cookie: Option<String>,\n    },\n    PauseDownload {",
        "        #[serde(default)]\n        cookie: Option<String>,\n        #[serde(default)]\n        stream_zip: bool,\n    },\n    PauseDownload {",
        1, "add streaming mode to AddDownload command",
    ),
    (
        "                cookie,\n            } => {\n                let mut st = self.state.lock().unwrap();",
        "                cookie,\n                stream_zip,\n            } => {\n                let mut st = self.state.lock().unwrap();",
        1, "read streaming mode from AddDownload",
    ),
    (
        "                let clamped_conns =\n                    clamp_connections_unlocked(connections.unwrap_or(default_conns));",
        "                let mut clamped_conns =\n                    clamp_connections_unlocked(connections.unwrap_or(default_conns));\n                if stream_zip {\n                    clamped_conns = clamped_conns.min(30);\n                }",
        1, "cap streaming ZIP connections at 30",
    ),
    (
        "                    existing.url = url;\n",
        "                    existing.url = url;\n                    existing.stream_zip = stream_zip;\n                    existing.max_connections = clamped_conns;\n",
        1, "update ZIP mode when retrying a failed or paused download",
    ),
    (
        "                    cookie,\n                };",
        "                    cookie,\n                    stream_zip,\n                };",
        1, "persist streaming ZIP mode in DownloadItemDto",
    ),
    (
        "            item_cookie,\n            cfg_base_dir,",
        "            item_cookie,\n            stream_zip,\n            cfg_base_dir,",
        1, "capture streaming ZIP mode in the worker tuple",
    ),
    (
        "                item.cookie.clone(),\n                base,",
        "                item.cookie.clone(),\n                item.stream_zip,\n                base,",
        1, "pass streaming ZIP mode into the worker",
    ),
    (
        "        self.runtime.spawn(async move {\n            let mut effective_url = url_str.clone();",
        r'''        self.runtime.spawn(async move {
            if stream_zip {
                let original_path = PathBuf::from(&save_path);
                let archive_name = original_path.file_name()
                    .and_then(|v| v.to_str())
                    .unwrap_or("archive.zip")
                    .to_string();
                let archive_base = original_path.file_stem()
                    .and_then(|v| v.to_str())
                    .filter(|v| !v.is_empty())
                    .unwrap_or("archive")
                    .to_string();
                let dest_dir = original_path.parent()
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| downloads_dir.clone());
                let parsed_url = match Url::parse(&url_str) {
                    Ok(url) => url,
                    Err(error) => {
                        let mut st = state_arc.lock().unwrap();
                        if let Some(d) = st.downloads.iter_mut().find(|d| d.id == id) {
                            d.status = "Failed".to_string();
                            d.error_message = Some(format!("Invalid ZIP URL: {error}"));
                            d.speed_bps = 0;
                            d.active_connections = 0;
                        }
                        if let Ok(bytes) = serde_json::to_vec_pretty(&*st) {
                            let _ = craft_atomic::atomic_write(
                                &storage_dir.join("hyperstream_state.json"), &bytes,
                            );
                        }
                        tokens_arc.lock().unwrap().remove(&id);
                        return;
                    }
                };

                let mut headers = reqwest::header::HeaderMap::new();
                let ua = item_ua
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "Hyperion/1.0 (Android; ZIP Range Downloader)".to_string());
                if let Ok(value) = reqwest::header::HeaderValue::from_str(&ua) {
                    headers.insert(reqwest::header::USER_AGENT, value);
                }
                if let Some(value) = item_referer.as_deref()
                    .and_then(|s| reqwest::header::HeaderValue::from_str(s.trim()).ok())
                {
                    headers.insert(reqwest::header::REFERER, value);
                }
                if let Some(value) = item_cookie.as_deref()
                    .and_then(|s| reqwest::header::HeaderValue::from_str(s.trim()).ok())
                {
                    headers.insert(reqwest::header::COOKIE, value);
                }
                headers.insert(
                    reqwest::header::ACCEPT_ENCODING,
                    reqwest::header::HeaderValue::from_static("identity"),
                );

                let progress = mdm_extract::RemoteZipProgress::default();
                let task_progress = progress.clone();
                let task_cancel = cancel_token.clone();
                let task_url = parsed_url.to_string();
                let worker_count = max_conns.clamp(1, 30) as usize;
                // reqwest::blocking must run on a plain OS thread with no Tokio
                // runtime context. spawn_blocking itself carries the runtime handle,
                // which can panic inside reqwest's internal event-loop thread.
                let task = tokio::task::spawn_blocking(move || {
                    std::thread::spawn(move || {
                        mdm_extract::extract_remote_zip(
                            &task_url,
                            headers,
                            &dest_dir,
                            &archive_base,
                            worker_count,
                            task_cancel,
                            task_progress,
                        )
                    })
                    .join()
                    .unwrap_or_else(|panic| {
                        let detail = if let Some(message) = panic.downcast_ref::<String>() {
                            message.clone()
                        } else if let Some(message) = panic.downcast_ref::<&'static str>() {
                            (*message).to_string()
                        } else {
                            "non-string panic payload".to_string()
                        };
                        Err(mdm_extract::Error::Damaged(format!(
                            "remote ZIP OS worker panic: {detail}"
                        )))
                    })
                });

                let mut previous_bytes = 0u64;
                let mut previous_tick = std::time::Instant::now();
                while !task.is_finished() {
                    let total = progress.total.load(std::sync::atomic::Ordering::Relaxed);
                    let downloaded = progress.downloaded
                        .load(std::sync::atomic::Ordering::Relaxed)
                        .min(total);
                    let elapsed = previous_tick.elapsed().as_secs_f64().max(0.05);
                    let speed = (downloaded.saturating_sub(previous_bytes) as f64 / elapsed) as u64;
                    previous_bytes = downloaded;
                    previous_tick = std::time::Instant::now();

                    {
                        let mut st = state_arc.lock().unwrap();
                        if let Some(d) = st.downloads.iter_mut().find(|d| d.id == id) {
                            d.total_bytes = total;
                            d.downloaded_bytes = downloaded;
                            d.speed_bps = speed;
                            d.active_connections = progress.active
                                .load(std::sync::atomic::Ordering::Relaxed)
                                .min(30);
                            d.max_connections = worker_count as u32;
                            d.resumable = false;
                            d.eta_seconds = if speed > 0 && total > downloaded {
                                Some((total - downloaded) / speed)
                            } else {
                                None
                            };
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(150)).await;
                }

                let result = task.await;
                let total = progress.total.load(std::sync::atomic::Ordering::Relaxed);
                let mut st = state_arc.lock().unwrap();
                if let Some(d) = st.downloads.iter_mut().find(|d| d.id == id) {
                    match result {
                        Ok(Ok(report)) => {
                            d.status = "Completed".to_string();
                            d.name = format!("{archive_name} (extracted)");
                            d.save_path = report.folder.to_string_lossy().into_owned();
                            d.total_bytes = total;
                            d.downloaded_bytes = total;
                            d.speed_bps = 0;
                            d.eta_seconds = Some(0);
                            d.active_connections = 0;
                            d.resumable = false;
                            d.error_message = None;
                        }
                        Ok(Err(error)) => {
                            if d.status != "Paused" && d.status != "Queued" {
                                d.status = "Failed".to_string();
                                d.error_message = Some(format!("Streaming ZIP failed: {error}"));
                            }
                            d.speed_bps = 0;
                            d.active_connections = 0;
                        }
                        Err(error) => {
                            if d.status != "Paused" && d.status != "Queued" {
                                d.status = "Failed".to_string();
                                d.error_message = Some(format!("Streaming ZIP worker stopped: {error}"));
                            }
                            d.speed_bps = 0;
                            d.active_connections = 0;
                        }
                    }
                }
                if let Ok(bytes) = serde_json::to_vec_pretty(&*st) {
                    let _ = craft_atomic::atomic_write(
                        &storage_dir.join("hyperstream_state.json"), &bytes,
                    );
                }
                tokens_arc.lock().unwrap().remove(&id);
                return;
            }

            let mut effective_url = url_str.clone();''',
        1, "run remote ZIP Range workers instead of writing a local ZIP",
    ),
])


patch("android/app/src/main/java/com/hyperstream/downloadmanager/core/MdmModels.kt", [
    (
        '    @SerialName("max_connections") val maxConnections: Int = 128,\n    @SerialName("country_code") val countryCode: String? = null,\n',
        '    @SerialName("max_connections") val maxConnections: Int = 128,\n    @SerialName("stream_zip") val streamZip: Boolean = false,\n    @SerialName("country_code") val countryCode: String? = null,\n',
        1, "decode streaming ZIP state",
    ),
])

patch("android/app/src/main/java/com/hyperstream/downloadmanager/core/MdmRepository.kt", [
    (
        "        cookie: String? = null\n    ) {\n        val clamped = connections.coerceIn(1, 256)",
        "        cookie: String? = null,\n        streamZip: Boolean = false\n    ) {\n        val clamped = if (streamZip) connections.coerceIn(1, 30) else connections.coerceIn(1, 256)",
        1, "cap streamed ZIP at 30 connections",
    ),
])

# Build the JSON command using concatenation so Kotlin interpolation syntax stays literal.
d = "$"
old_cmd = (
    '        val cmd = """{"op":"add_download","url":' + d + '{quote(url)},"connections":' + d +
    'clamped,"category":' + d + '{quote(category)},"queue":' + d + '{quote(queue)},"start_immediately":' +
    d + '{queue != "Overnight"}' + d + 'nameField' + d + 'uaField' + d + 'refField' + d + 'cookieField}"""'
)
new_cmd = (
    '        val cmd = """{"op":"add_download","url":' + d + '{quote(url)},"connections":' + d +
    'clamped,"category":' + d + '{quote(category)},"queue":' + d + '{quote(queue)},"start_immediately":' +
    d + '{queue != "Overnight"},"stream_zip":' + d + 'streamZip' + d + 'nameField' + d + 'uaField' +
    d + 'refField' + d + 'cookieField}"""'
)
patch("android/app/src/main/java/com/hyperstream/downloadmanager/core/MdmRepository.kt", [
    (old_cmd, new_cmd, 1, "send ZIP streaming flag through JNI"),
])

patch("android/app/src/main/java/com/hyperstream/downloadmanager/ui/screens/NewDownloadSheet.kt", [
    (
        "import androidx.compose.material3.CircularProgressIndicator\n",
        "import androidx.compose.material3.CircularProgressIndicator\nimport androidx.compose.material3.Checkbox\n",
        1, "import streaming ZIP checkbox",
    ),
    (
        "    onOpenFormatPicker: ((url: String) -> Unit)? = null\n) {",
        """    onOpenFormatPicker: ((url: String) -> Unit)? = null,
    onStartStreamingZip: ((url: String, fileName: String?, connections: Int, category: String, userAgent: String?, referer: String?, cookie: String?) -> Unit)? = null
) {""",
        1, "add streaming ZIP callback",
    ),
    (
        '    var checksumInput by remember { mutableStateOf("") }\n',
        '    var checksumInput by remember { mutableStateOf("") }\n    var streamZip by remember { mutableStateOf(false) }\n',
        1, "store streaming option",
    ),
    (
        '    val activeCategory = displayMeta?.category ?: remember(activeExt, defaultCategory) {\n        categoryForExt(activeExt, defaultCategory)\n    }\n',
        '    val activeCategory = displayMeta?.category ?: remember(activeExt, defaultCategory) {\n        categoryForExt(activeExt, defaultCategory)\n    }\n    LaunchedEffect(activeExt) {\n        if (activeExt != "ZIP") streamZip = false\n    }\n',
        1, "only allow stream mode for ZIP",
    ),
    (
        "            // Exact per-download concurrency selector: every integer from 1 to 256.\n",
        """            if (activeExt == "ZIP") {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Checkbox(checked = streamZip, onCheckedChange = { streamZip = it })
                    Column(modifier = Modifier.weight(1f)) {
                        Text("Extract ZIP while downloading", fontWeight = FontWeight.SemiBold)
                        Text(
                            "HTTP Range required · up to 30 workers · the full ZIP is not saved",
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                            style = MaterialTheme.typography.bodySmall
                        )
                    }
                }
            }

            // Exact per-download concurrency selector: every integer from 1 to 256.
""",
        1, "show streaming ZIP option",
    ),
    (
        "                            if (onStartDownloadWithHeaders != null) {\n",
        """                            if (streamZip && onStartStreamingZip != null) {
                                onStartStreamingZip(
                                    finalUrl, finalName, selectedConnections.coerceIn(1, 30),
                                    activeCategory, initialRequest?.userAgent,
                                    initialRequest?.referer, initialRequest?.cookie
                                )
                            } else if (onStartDownloadWithHeaders != null) {
""",
        1, "route ZIP to remote Range extraction",
    ),
    (
        '                    Text("Download now", fontWeight = FontWeight.Bold)\n',
        '                    Text(if (streamZip) "Stream & extract" else "Download now", fontWeight = FontWeight.Bold)\n',
        1, "label streaming action",
    ),
])

patch("android/app/src/main/java/com/hyperstream/downloadmanager/ui/HyperStreamApp.kt", [
    (
        """                        onStartDownloadWithHeaders = { url, fileName, conns, cat, ua, ref, cookie ->
                            onAddDownloadWithHeaders(url, fileName, conns, cat, ua, ref, cookie)
                            selectedTab = 0
                        },
                        onOpenFormatPicker = { url ->""",
        """                        onStartDownloadWithHeaders = { url, fileName, conns, cat, ua, ref, cookie ->
                            onAddDownloadWithHeaders(url, fileName, conns, cat, ua, ref, cookie)
                            selectedTab = 0
                        },
                        onStartStreamingZip = { url, fileName, conns, cat, ua, ref, cookie ->
                            repository.addDownload(
                                url = url, fileName = fileName, category = cat,
                                connections = conns, userAgent = ua, referer = ref,
                                cookie = cookie, streamZip = true
                            )
                            selectedTab = 0
                        },
                        onOpenFormatPicker = { url ->""",
        1, "wire UI to native streaming command",
    ),
])

print("Remote ZIP extraction patch applied (HTTP Range, safe extraction, max 30 workers).")
