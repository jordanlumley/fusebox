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

VERSION="${FUSEBOX_VERSION:-latest}"
if [ "$VERSION" = "latest" ]; then
  API_URL="https://api.github.com/repos/${REPO}/releases/latest"
  TAG="$(curl -fsSL "$API_URL" | sed -n 's/.*"tag_name":[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1 || true)"
else
  TAG="$VERSION"
fi

if [ -n "$TAG" ]; then
  ASSET="${BINARY}_${OS}_${ARCH}.tar.gz"
  URL="https://github.com/${REPO}/releases/download/${TAG}/${ASSET}"
  echo "Downloading ${BINARY} ${TAG} (${OS}/${ARCH})..."
  if curl -fsSL "$URL" -o "${TMP_DIR}/${ASSET}"; then
    tar -xzf "${TMP_DIR}/${ASSET}" -C "$TMP_DIR"
    install -m 0755 "${TMP_DIR}/${BINARY}" "${INSTALL_DIR}/${BINARY}"
    echo "Installed ${BINARY} ${TAG} to ${INSTALL_DIR}/${BINARY}"
    echo "Run: ${BINARY} --version"
    exit 0
  fi
fi

if command -v go >/dev/null 2>&1; then
  echo "No prebuilt release archive found for ${OS}/${ARCH}; installing from source via go install..."
  GOBIN="$INSTALL_DIR" go install "github.com/${REPO}/cmd/${BINARY}@latest"
  echo "Installed ${BINARY} to ${INSTALL_DIR}/${BINARY}"
  exit 0
fi

echo "Failed to download ${BINARY} release and Go is not installed." >&2
echo "Install Go 1.24+ or visit https://github.com/${REPO}/releases" >&2
exit 1
