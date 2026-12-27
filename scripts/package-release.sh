#!/bin/sh
set -eu

# Package a compiled ContextLoom release binary, LICENSE, README, and plugins
# into versioned and latest release archives alongside SHA256SUMS and install.sh.

BINARY=""
VERSION=""
TARGET=""
OUT_DIR=""
REPO="${GITHUB_REPOSITORY:-}"

usage() {
  cat <<'EOF'
Usage: package-release.sh --binary PATH --version TAG --target TRIPLE --out-dir DIR [--repo OWNER/REPO]
EOF
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --binary)
      BINARY="${2:-}"
      shift 2
      ;;
    --version)
      VERSION="${2:-}"
      shift 2
      ;;
    --target)
      TARGET="${2:-}"
      shift 2
      ;;
    --out-dir)
      OUT_DIR="${2:-}"
      shift 2
      ;;
    --repo)
      REPO="${2:-}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "package-release.sh: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [ -z "$BINARY" ] || [ -z "$VERSION" ] || [ -z "$TARGET" ] || [ -z "$OUT_DIR" ]; then
  echo "package-release.sh: --binary, --version, --target, and --out-dir are required" >&2
  usage >&2
  exit 2
fi

if [ ! -f "$BINARY" ] || [ ! -x "$BINARY" ]; then
  echo "package-release.sh: binary does not exist or is not executable: $BINARY" >&2
  exit 1
fi

TAG="v${VERSION#v}"
SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
REPO_ROOT="$(CDPATH= cd -- "${SCRIPT_DIR}/.." && pwd)"

mkdir -p "$OUT_DIR"
OUT_ABS="$(CDPATH= cd -- "$OUT_DIR" && pwd)"

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT INT TERM

STAGE_DIR="$WORK_DIR/package"
mkdir -p "$STAGE_DIR"
cp "$BINARY" "$STAGE_DIR/contextloom"
chmod 0755 "$STAGE_DIR/contextloom"
cp "$REPO_ROOT/LICENSE" "$STAGE_DIR/LICENSE"
cp "$REPO_ROOT/README.md" "$STAGE_DIR/README.md"
cp -R "$REPO_ROOT/plugins" "$STAGE_DIR/plugins"

VERSIONED_NAME="contextloom-${TAG}-${TARGET}.tar.gz"
LATEST_NAME="contextloom-${TARGET}.tar.gz"

tar -C "$STAGE_DIR" -czf "${OUT_ABS}/${VERSIONED_NAME}" .
cp "${OUT_ABS}/${VERSIONED_NAME}" "${OUT_ABS}/${LATEST_NAME}"

compute_sha256() {
  if command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print tolower($1)}'
  elif command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print tolower($1)}'
  else
    echo "package-release.sh: missing shasum or sha256sum" >&2
    exit 1
  fi
}

VERSIONED_SHA="$(compute_sha256 "${OUT_ABS}/${VERSIONED_NAME}")"
LATEST_SHA="$(compute_sha256 "${OUT_ABS}/${LATEST_NAME}")"

SUMS_FILE="${OUT_ABS}/SHA256SUMS"
TMP_SUMS="${WORK_DIR}/SHA256SUMS"
if [ -f "$SUMS_FILE" ]; then
  awk -v a="$VERSIONED_NAME" -v b="$LATEST_NAME" '$2 != a && $2 != b && NF >= 2' "$SUMS_FILE" > "$TMP_SUMS"
else
  : > "$TMP_SUMS"
fi
printf '%s  %s\n' "$VERSIONED_SHA" "$VERSIONED_NAME" >> "$TMP_SUMS"
printf '%s  %s\n' "$LATEST_SHA" "$LATEST_NAME" >> "$TMP_SUMS"
sort -u -k2,2 "$TMP_SUMS" > "${SUMS_FILE}.tmp"
mv "${SUMS_FILE}.tmp" "$SUMS_FILE"

cp "$REPO_ROOT/install.sh" "${OUT_ABS}/install.sh.tmp"
if [ -n "$REPO" ]; then
  awk -v repo="$REPO" '
    index($0, "DEFAULT_REPO=\"") == 1 && !done {
      print "DEFAULT_REPO=\"" repo "\""
      done = 1
      next
    }
    { print }
  ' "${OUT_ABS}/install.sh.tmp" > "${OUT_ABS}/install.sh.stamped"
  mv "${OUT_ABS}/install.sh.stamped" "${OUT_ABS}/install.sh.tmp"
fi
chmod 0755 "${OUT_ABS}/install.sh.tmp"
mv "${OUT_ABS}/install.sh.tmp" "${OUT_ABS}/install.sh"

printf 'Packaged %s and %s in %s\n' "$VERSIONED_NAME" "$LATEST_NAME" "$OUT_ABS"
