#!/bin/sh
set -eu

# ContextLoom zero-build prebuilt binary installer.
# Downloads a prebuilt release tarball, verifies SHA256SUMS, installs `contextloom`,
# and optionally installs the bundled agent plugin directories.

DEFAULT_REPO="danielckv/ContextLoom"

INSTALL_DIR="${CONTEXTLOOM_INSTALL_DIR:-${HOME}/.local/bin}"
VERSION="${CONTEXTLOOM_VERSION:-latest}"
REPO="${CONTEXTLOOM_REPO:-}"
BASE_URL="${CONTEXTLOOM_RELEASE_BASE_URL:-}"
TARGET="${CONTEXTLOOM_TARGET:-}"
PLUGINS_DIR=""
ENSURE=0
DRY_RUN=0

usage() {
  cat <<'EOF'
Usage: install.sh [OPTIONS]

Install a prebuilt ContextLoom release binary with SHA-256 verification.

Options:
  --dir PATH            Install binary into PATH (default: $HOME/.local/bin)
  --version TAG         Release tag or "latest" (default: latest)
  --repo OWNER/REPO     GitHub repo slug or URL (default: danielckv/ContextLoom)
  --base-url URL        Download base URL (supports https://, http://, file://)
  --target TRIPLE       Override Rust target triple (e.g. aarch64-apple-darwin)
  --with-plugins DIR    Also copy bundled plugins (claude, agy, omp) into DIR
  --ensure              Exit 0 immediately if contextloom is already installed
  --dry-run             Print resolved download URLs and exit without downloading
  -h, --help            Print this help message
EOF
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --dir)
      INSTALL_DIR="${2:-}"
      shift 2
      ;;
    --version)
      VERSION="${2:-}"
      shift 2
      ;;
    --repo)
      REPO="${2:-}"
      shift 2
      ;;
    --base-url)
      BASE_URL="${2:-}"
      shift 2
      ;;
    --target)
      TARGET="${2:-}"
      shift 2
      ;;
    --with-plugins)
      PLUGINS_DIR="${2:-}"
      shift 2
      ;;
    --ensure)
      ENSURE=1
      shift
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "install.sh: unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

normalize_version() {
  case "$1" in
    ""|latest) echo "latest" ;;
    *) echo "${1#v}" ;;
  esac
}

WANT_VERSION="$(normalize_version "$VERSION")"

check_existing_install() {
  EXISTING_BIN=""
  if [ -x "${INSTALL_DIR}/contextloom" ]; then
    EXISTING_BIN="${INSTALL_DIR}/contextloom"
  elif command -v contextloom >/dev/null 2>&1; then
    EXISTING_BIN="$(command -v contextloom)"
  else
    return 1
  fi

  ACTUAL_VER="$("$EXISTING_BIN" --version 2>/dev/null || true)"
  case "$ACTUAL_VER" in
    contextloom\ *)
      if [ "$WANT_VERSION" = "latest" ]; then
        return 0
      fi
      [ "$ACTUAL_VER" = "contextloom ${WANT_VERSION}" ]
      return $?
      ;;
    *)
      return 1
      ;;
  esac
}

if [ "$ENSURE" -eq 1 ] && check_existing_install; then
  exit 0
fi

detect_target() {
  OS_RAW="$(uname -s)"
  ARCH_RAW="$(uname -m)"

  case "$OS_RAW" in
    Darwin) OS_PART="apple-darwin" ;;
    Linux) OS_PART="unknown-linux-gnu" ;;
    *)
      echo "install.sh: unsupported OS '${OS_RAW}'; pass --target explicitly" >&2
      exit 1
      ;;
  esac

  case "$ARCH_RAW" in
    arm64|aarch64) ARCH_PART="aarch64" ;;
    x86_64|amd64) ARCH_PART="x86_64" ;;
    *)
      echo "install.sh: unsupported architecture '${ARCH_RAW}'; pass --target explicitly" >&2
      exit 1
      ;;
  esac

  printf '%s-%s\n' "$ARCH_PART" "$OS_PART"
}

if [ -z "$TARGET" ]; then
  TARGET="$(detect_target)"
fi

extract_github_slug() {
  RAW_URL="${1%/}"
  case "$RAW_URL" in
    https://github.com/*|http://github.com/*)
      SLUG="${RAW_URL#http://github.com/}"
      SLUG="${SLUG#https://github.com/}"
      SLUG="${SLUG%.git}"
      printf '%s\n' "${SLUG%/}"
      ;;
    git@github.com:*)
      SLUG="${RAW_URL#git@github.com:}"
      SLUG="${SLUG%.git}"
      printf '%s\n' "${SLUG%/}"
      ;;
    ssh://git@github.com/*)
      SLUG="${RAW_URL#ssh://git@github.com/}"
      SLUG="${SLUG%.git}"
      printf '%s\n' "${SLUG%/}"
      ;;
    *)
      return 1
      ;;
  esac
}

if [ -n "$REPO" ]; then
  if SLUG_NORM="$(extract_github_slug "$REPO")"; then
    REPO="$SLUG_NORM"
  else
    REPO="${REPO%/}"
    REPO="${REPO%.git}"
  fi
fi

if [ -z "$BASE_URL" ]; then
  if [ -z "$REPO" ]; then
    REPO="$DEFAULT_REPO"
  fi
  if [ -z "$REPO" ] && command -v git >/dev/null 2>&1; then
    ORIGIN_URL="$(git config --get remote.origin.url 2>/dev/null || true)"
    if [ -n "$ORIGIN_URL" ]; then
      REPO="$(extract_github_slug "$ORIGIN_URL" || true)"
    fi
  fi
  if [ -z "$REPO" ]; then
    echo "install.sh: repository unknown; pass --repo OWNER/REPO or --base-url URL" >&2
    exit 1
  fi
  if [ "$WANT_VERSION" = "latest" ]; then
    BASE_URL="https://github.com/${REPO}/releases/latest/download"
  else
    BASE_URL="https://github.com/${REPO}/releases/download/v${WANT_VERSION}"
  fi
fi

BASE_URL="${BASE_URL%/}"

if [ "$WANT_VERSION" = "latest" ]; then
  ARCHIVE="contextloom-${TARGET}.tar.gz"
else
  ARCHIVE="contextloom-v${WANT_VERSION}-${TARGET}.tar.gz"
fi

if [ "$DRY_RUN" -eq 1 ]; then
  printf 'repo=%s\ntarget=%s\narchive_url=%s/%s\nsums_url=%s/SHA256SUMS\ninstall_dir=%s\n' \
    "${REPO:-}" "$TARGET" "$BASE_URL" "$ARCHIVE" "$BASE_URL" "$INSTALL_DIR"
  exit 0
fi

fetch_file() {
  SRC_URL="$1"
  DEST_PATH="$2"
  case "$SRC_URL" in
    file://*)
      LOCAL_PATH="${SRC_URL#file://}"
      if [ ! -f "$LOCAL_PATH" ]; then
        echo "install.sh: local release artifact not found: $LOCAL_PATH" >&2
        return 1
      fi
      cp "$LOCAL_PATH" "$DEST_PATH"
      ;;
    https://*|http://*)
      if command -v curl >/dev/null 2>&1; then
        curl -fsSL "$SRC_URL" -o "$DEST_PATH"
      elif command -v wget >/dev/null 2>&1; then
        wget -qO "$DEST_PATH" "$SRC_URL"
      else
        echo "install.sh: curl or wget is required to download release artifacts" >&2
        return 1
      fi
      ;;
    *)
      echo "install.sh: unsupported URL scheme: $SRC_URL" >&2
      return 1
      ;;
  esac
}

compute_sha256() {
  if command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print tolower($1)}'
  elif command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print tolower($1)}'
  else
    echo "install.sh: shasum or sha256sum is required to verify checksums" >&2
    exit 1
  fi
}

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT INT TERM

ARCHIVE_PATH="${WORK_DIR}/${ARCHIVE}"
SUMS_PATH="${WORK_DIR}/SHA256SUMS"
UNPACK_DIR="${WORK_DIR}/unpack"

fetch_file "${BASE_URL}/${ARCHIVE}" "$ARCHIVE_PATH"
fetch_file "${BASE_URL}/SHA256SUMS" "$SUMS_PATH"

EXPECTED_SHA="$(awk -v file="$ARCHIVE" '($2 == file || $2 == "./" file) { print tolower($1); exit }' "$SUMS_PATH")"
case "$EXPECTED_SHA" in
  [0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f])
    ;;
  *)
    echo "install.sh: missing or malformed SHA256SUMS entry for ${ARCHIVE}" >&2
    exit 1
    ;;
esac

ACTUAL_SHA="$(compute_sha256 "$ARCHIVE_PATH")"
if [ "$ACTUAL_SHA" != "$EXPECTED_SHA" ]; then
  echo "install.sh: checksum mismatch for ${ARCHIVE} (expected ${EXPECTED_SHA}, got ${ACTUAL_SHA})" >&2
  exit 1
fi

mkdir -p "$UNPACK_DIR"
tar -xzf "$ARCHIVE_PATH" -C "$UNPACK_DIR"

if [ ! -f "${UNPACK_DIR}/contextloom" ]; then
  echo "install.sh: archive missing contextloom binary: ${ARCHIVE}" >&2
  exit 1
fi

mkdir -p "$INSTALL_DIR"
TMP_BIN="${INSTALL_DIR}/.contextloom.tmp.$$"
cp "${UNPACK_DIR}/contextloom" "$TMP_BIN"
chmod 0755 "$TMP_BIN"
mv "$TMP_BIN" "${INSTALL_DIR}/contextloom"

if [ -n "$PLUGINS_DIR" ] && [ -d "${UNPACK_DIR}/plugins" ]; then
  mkdir -p "$PLUGINS_DIR"
  for plugin_name in claude agy omp; do
    if [ -d "${UNPACK_DIR}/plugins/${plugin_name}" ]; then
      rm -rf "${PLUGINS_DIR:?}/${plugin_name}"
      cp -R "${UNPACK_DIR}/plugins/${plugin_name}" "${PLUGINS_DIR}/${plugin_name}"
    fi
  done
fi

INSTALLED_VERSION="$("${INSTALL_DIR}/contextloom" --version)"
printf 'Installed %s to %s/contextloom (SHA-256 verified)\n' "$INSTALLED_VERSION" "$INSTALL_DIR"
if [ -n "$PLUGINS_DIR" ]; then
  printf 'Installed agent plugins to %s\n' "$PLUGINS_DIR"
fi

case ":${PATH:-}:" in
  *":${INSTALL_DIR}:"*)
    ;;
  *)
    printf 'Add %s to your PATH:\n  export PATH="%s:$PATH"\n' "$INSTALL_DIR" "$INSTALL_DIR"
    ;;
esac
