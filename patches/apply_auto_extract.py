from pathlib import Path

p = Path("android/app/src/main/java/com/hyperstream/downloadmanager/core/MdmRepository.kt")
s = p.read_text()
anchor = '    fun applySnapshotJson(raw: String): Boolean {'
assert s.count(anchor) == 1
s = s.replace(anchor, '''    // Track transitions, not every polling snapshot, so each archive is extracted once.
    private val archiveStates = mutableMapOf<Long, String>()

    private fun autoExtractCompleted(item: DownloadItemUi) {
        val path = item.savePath
        val name = path.substringAfterLast('/').lowercase()
        if (!listOf(".zip", ".tar", ".tar.gz", ".tgz", ".tar.xz", ".txz", ".gz", ".xz", ".rar", ".7z", ".7z.001").any { name.endsWith(it) }) return
        pollScope.launch(Dispatchers.IO) {
            val file = java.io.File(path)
            if (!file.isFile) return@launch
            val dest = file.parent ?: return@launch
            val raw = MdmNative.safeExecuteCommand("""{"op":"extract_archive","archive_path":${quote(path)},"dest_dir":${quote(dest)}}""")
            val ok = runCatching { json.parseToJsonElement(raw).jsonObject["ok"]?.jsonPrimitive?.content == "true" }.getOrDefault(false)
            if (!ok) android.util.Log.w("HyprLoad", "Automatic extraction failed for ${file.name}: $raw")
        }
    }

''' + anchor)
anchor2 = '            for (d in parsed.downloads) {'
assert s.count(anchor2) == 1
s = s.replace(anchor2, '''            for (d in parsed.downloads) {
                val previous = archiveStates.put(d.id, d.status)
                if (d.status == "Completed" && previous != null && previous != "Completed") {
                    autoExtractCompleted(d)
                }''')
p.write_text(s)
print("Enabled automatic extraction on download completion; originals retained.")
