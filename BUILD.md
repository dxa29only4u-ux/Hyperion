# Hyperion Android Build

The recommended build path is the GitHub Actions workflow in `.github/workflows/android-build.yml`.

## What the workflow does

1. Checks out this Hyperion build-configuration repository and the upstream Android source.
2. Applies the configurable 1–256 connection patch and Buzzheavier in-app browser resolver.
3. Adds opt-in HTTP Range ZIP streaming extraction: the archive is read remotely and decompressed entries are written directly to the destination, with a hard cap of 30 workers.
3. Applies Shizuku Enhanced Mode integration.
4. Applies Hyperion app branding, including the launcher icon, app label, and user-facing product name.
5. Applies the five-item floating bottom navigation and Tools sub-tabs for Torrents/RSS and Scheduler.
5. Installs JDK 21 and the Rust nightly toolchain with the Android ARM64 target.
7. Runs the Rust Android FFI tests, builds the ARM64 native library, and assembles the release APK.
8. Uploads the APK as the `Hyperion-arm64` workflow artifact.

## Run a build

Open **Actions → Hyperion Android Build → Run workflow**. Download the `Hyperion-arm64` artifact after the workflow completes successfully.

## Connection behavior

The Android UI allows the user to select a value from 1 through 256 for the default connection setting and per-download connection count. The engine can only open parallel ranges when the remote server supports byte-range requests and the file can be divided safely. Servers, proxies, CDNs, and file size may reduce the number of connections that actually run.

## ZIP streaming behavior

In **New download**, enable **Extract ZIP while downloading** for a ZIP URL. The source server must support byte-range requests (HTTP 206 with a valid `Content-Range`). Hyperion downloads the Central Directory and each compressed entry by range, validates the ZIP entries through the existing safe extractor, and writes extracted files into a staging folder. It does not create a complete local ZIP file. Encrypted and multi-disk archives are not supported by this mode. If the server does not honor byte ranges, the operation fails with an explicit error; disable the option to use ordinary download/extraction instead. Streaming uses at most 30 concurrent range workers and cannot be resumed from a partial ZIP.

## Branding and compatibility

The launcher icon uses the two supplied PNG files, `assets/ic_launcher.png` and `assets/ic_launcher_round.png`, directly as the square and round app icons. The build copies those original PNG bytes into the Android launcher bitmap resources and uses the matching PNG as each adaptive icon background; it does not substitute the older WebP preview or redraw the artwork. The app label is **Hyperion**.

Hyperion uses the distinct application ID `com.hyperion.downloadmanager`, allowing it to be installed alongside HyperStream. The Kotlin namespace remains `com.hyperstream.downloadmanager` to preserve JNI/native compatibility. The Shizuku Doze whitelist target is updated to the new Hyperion application ID.

## Source tracking

The workflow checks out upstream `main`. If upstream changes a source anchor required by one of the patches, the build script stops instead of silently applying a partial or misplaced modification.

The Adaptive Engine experiment is intentionally excluded.
