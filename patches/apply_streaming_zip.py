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

nl = chr(10)
patch("upstream/crates/android-ffi/src/controller.rs", [
    (
        "                    existing.url = url;" + nl,
        "                    existing.url = url;" + nl
        + "                    existing.stream_zip = stream_zip;" + nl
        + "                    existing.max_connections = clamped_conns;" + nl,
        1, "update ZIP mode when reusing a failed or paused download",
    ),
])

patch("upstream/crates/android-ffi/src/controller.rs", [
    (
        "                    existing.url = url;\n",
        "                    existing.url = url;\\n                    existing.stream_zip = stream_zip;\n                    existing.max_connections = clamped_conns;\n",
        1, "update ZIP mode when reusing a failed or paused download",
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
