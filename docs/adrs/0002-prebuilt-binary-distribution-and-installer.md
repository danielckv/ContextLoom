---
title: "ADR-0002: Prebuilt Binary Distribution and Release Pipeline"
doc_type: "adr"
adr_number: 2
status: "accepted"
superseded_by: null
supersedes: []
date: "2026-12-27"
last_synced_commit: "pending"
touched_paths:
  - "Cargo.toml"
  - "install.sh"
  - "scripts/package-release.sh"
  - ".github/workflows/release.yml"
  - "tests/install_release_test.rs"
---

# ADR-0002: Prebuilt Binary Distribution and Release Pipeline

> **Decision Metadata**
> - **Status:** Accepted
> - **Date:** `2026-12-27`
> - **Code Anchors:** [Cargo.toml](../../Cargo.toml), [install.sh](../../install.sh), [scripts/package-release.sh](../../scripts/package-release.sh), [release.yml](../../.github/workflows/release.yml), [tests/install_release_test.rs](../../tests/install_release_test.rs)

## 1. Context & Problem Statement

- **Triggering Condition:** Compiling ContextLoom from source embeds the DuckDB `v2.0.1` C++ amalgamation (`clang`, `cmake`, and `rustc` Edition 2024, `~86 s` clean build on `darwin/arm64`). End users and coding agent setups MUST be able to install and run `contextloom` out of the box without a Rust toolchain, C/C++ compiler, or local build step.
- **System Constraints:**
  - **Zero runtime shared-library dependencies:** `otool -L` / `ldd` on shipped binaries MUST require zero non-system libraries (`libduckdb`, `libpq`, `libonnxruntime`, OpenSSL).
  - **Deterministic integrity check:** Installation MUST verify cryptographic `SHA-256` digests from `SHA256SUMS` before unpacking or writing the target binary, failing closed on missing or mismatched digests.
  - **Rate-limit-free `latest` downloads:** GitHub's anonymous `api.github.com` endpoint enforces a `60 req/hr/IP` cap, causing automated installer failures in CI and shared nat networks.
  - **Canonical repository default:** `install.sh` defaults to `DEFAULT_REPO="danielckv/ContextLoom"` (matching `https://github.com/danielckv/ContextLoom`) and accepts `--repo` (`OWNER/REPO` or full GitHub URL), `CONTEXTLOOM_REPO`, `--base-url`, or stamped fork values.

## 2. Considered Options

| Option | Delivery Mechanism | Build Tools Needed by User | Supply-Chain Verification | Verdict |
| :--- | :--- | :--- | :--- | :--- |
| **A (Selected)** | Native 4-target GitHub Release archives + POSIX `install.sh` + `SHA256SUMS` + `[package.metadata.binstall]` | None (POSIX `sh`, `curl`/`wget`, `tar`) | Mandatory `SHA256SUMS` check before unpacking | **Selected** |
| **B** | `cargo install` / source tarball only | Full Rust `2024`, `clang`, `cmake` toolchain | Cargo registry checksum only | Rejected (forces local compile) |
| **C** | Installer querying `api.github.com/repos/.../releases/latest` | None | Optional checksum | Rejected (anonymous API rate limits and extra JSON parser dependency) |

## 3. The Decision

1. **Four-target release workflow ([.github/workflows/release.yml](../../.github/workflows/release.yml)):**
   - Triggers on `release` (`types: [published]`) and `workflow_dispatch`, scoped cleanly under `concurrency: release-${{ github.ref }}` with `permissions: contents: write`.
   - Builds stripped native binaries across `aarch64-apple-darwin` (`macos-latest`), `x86_64-apple-darwin` (`macos-latest`), `x86_64-unknown-linux-gnu` (`ubuntu-24.04`), and `aarch64-unknown-linux-gnu` (`ubuntu-24.04-arm`), runs `--version` + `demo` smoke checks on native runners, and publishes merged assets to the GitHub Release.
2. **Dual-named deterministic packaging ([scripts/package-release.sh](../../scripts/package-release.sh)):**
   - Packages `contextloom`, `LICENSE`, `README.md`, and `plugins/` (`claude`, `agy`, `omp`) into both `contextloom-v<version>-<target>.tar.gz` (pinned releases and `cargo-binstall`) and `contextloom-<target>.tar.gz` (stable filename for `/releases/latest/download/...` redirects without hitting `api.github.com`).
   - Emits normalized `SHA256SUMS` entries and stamps `DEFAULT_REPO` on the published `install.sh` release asset (`danielckv/ContextLoom` by default, overridable via `--repo` or `CONTEXTLOOM_REPO`).
3. **Zero-dependency POSIX installer ([install.sh](../../install.sh)):**
   - Supports `--dir`, `--version`, `--repo`, `--base-url` (`https://`, `http://`, `file://`), `--target`, `--with-plugins`, and `--ensure` (exits `0` without network access when `contextloom` is already installed).
   - Verifies `SHA256SUMS` before unpacking into `.contextloom.tmp.$$` and atomically moving to `<dir>/contextloom`.
4. **`cargo-binstall` metadata ([Cargo.toml](../../Cargo.toml)):**
   - Declares `[package.metadata.binstall]` matching `contextloom-v{ version }-{ target }.tar.gz`.
5. **Cold integration tests ([tests/install_release_test.rs](../../tests/install_release_test.rs)):**
   - Verifies cold HTTP packaging + installation + `contextloom demo`, tampered `SHA256SUMS` rejection, and offline `--ensure` idempotency.
