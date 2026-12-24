#!/bin/sh
set -eu

REPO="jordanlumley/fusebox"
BINARY="fusebox-proxy"
INSTALL_DIR="${FUSEBOX_INSTALL_DIR:-/usr/local/bin}"

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
ARCH="$(uname -m)"

case "$OS" in
  darwin|linux) ;;
  *)
    echo "Unsupported OS: $OS" >&2
    exit 1
    ;;
esac

case "$ARCH" in
  x86_64|amd64) ARCH="amd64" ;;
  arm64|aarch64) ARCH="arm64" ;;
  *)
    echo "Unsupported architecture: $ARCH" >&2
    exit 1
    ;;
esac

if [ ! -w "$INSTALL_DIR" ] && [ "$(id -u)" -ne 0 ]; then
  INSTALL_DIR="${HOME}/.local/bin"
  mkdir -p "$INSTALL_DIR"
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

warn_path() {
  case ":${PATH:-}:" in
    *":$1:"*) ;;
    *)
      echo "Warning: $1 is not in your PATH." >&2
      echo "Add it to your shell profile: export PATH=\"$1:\$PATH\"" >&2
      ;;
  esac
}

verify_checksum() {
  file="$1"
  checksums="$2"
  asset_name="$3"

  expected="$(awk -v target="$asset_name" '$2 == target || $2 == ("*" target) { print $1; exit }' "$checksums")"
  if [ -z "$expected" ]; then
    echo "Warning: ${asset_name} not listed in checksums.txt; skipping SHA-256 verification." >&2
    return 0
  fi

  if command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "$file" | awk '{ print $1 }')"
  elif command -v shasum >/dev/null 2>&1; then
    actual="$(shasum -a 256 "$file" | awk '{ print $1 }')"
  elif command -v openssl >/dev/null 2>&1; then
    actual="$(openssl dgst -sha256 "$file" | awk '{ print $NF }')"
  else
    echo "Warning: no sha256sum, shasum, or openssl found; skipping SHA-256 verification." >&2
    return 0
  fi

  if [ "$actual" != "$expected" ]; then
    echo "Error: SHA-256 checksum mismatch for ${asset_name}." >&2
    echo "  expected: ${expected}" >&2
    echo "  actual:   ${actual}" >&2
    return 1
  fi
  echo "Verified SHA-256 checksum for ${asset_name}."
}

VERSION="${FUSEBOX_VERSION:-latest}"
ASSET="${BINARY}_${OS}_${ARCH}.tar.gz"
if [ "$VERSION" = "latest" ]; then
  BASE_URL="https://github.com/${REPO}/releases/latest/download"
else
  BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"
fi
URL="${BASE_URL}/${ASSET}"
CHECKSUMS_URL="${BASE_URL}/checksums.txt"

echo "Downloading ${BINARY} (${VERSION}, ${OS}/${ARCH})..."
if curl -fsSL "$URL" -o "${TMP_DIR}/${ASSET}"; then
  if curl -fsSL "$CHECKSUMS_URL" -o "${TMP_DIR}/checksums.txt" 2>/dev/null; then
    verify_checksum "${TMP_DIR}/${ASSET}" "${TMP_DIR}/checksums.txt" "$ASSET"
  fi
  tar -xzf "${TMP_DIR}/${ASSET}" -C "$TMP_DIR"
  install -m 0755 "${TMP_DIR}/${BINARY}" "${INSTALL_DIR}/${BINARY}"
  INSTALLED_VER="$("${INSTALL_DIR}/${BINARY}" --version 2>/dev/null || echo "${BINARY} ${VERSION}")"
  echo "Installed ${INSTALLED_VER} to ${INSTALL_DIR}/${BINARY}"
  warn_path "$INSTALL_DIR"
  echo "Quickstart:"
  echo "  ${BINARY} run --budget 2.00 --rehearse -- <your-agent-command>"
  echo "  ${BINARY} demo --cloud= --skip-approval"
  exit 0
fi

if command -v go >/dev/null 2>&1; then
  GO_REF="$VERSION"
  echo "No prebuilt release archive found for ${OS}/${ARCH}; installing from source via go install (@${GO_REF})..."
  GOBIN="$INSTALL_DIR" go install "github.com/${REPO}/cmd/${BINARY}@${GO_REF}"
  echo "Installed ${BINARY} (${GO_REF}) to ${INSTALL_DIR}/${BINARY}"
  warn_path "$INSTALL_DIR"
  exit 0
fi

echo "Failed to download ${BINARY} release and Go is not installed." >&2
echo "Install Go 1.24+ or visit https://github.com/${REPO}/releases" >&2
exit 1
