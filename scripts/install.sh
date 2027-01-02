#!/usr/bin/env bash
# tinyATB installer: downloads the latest prebuilt release binary — no Rust
# toolchain, no source checkout. Usage:
#
#   curl -fsSL https://raw.githubusercontent.com/charleschan2006-alias/Agy-Telegram-Bridge/main/scripts/install.sh | bash
#
# Installs to ~/.local/bin/tinyatb (override with TINYATB_INSTALL_DIR).
# Supports Linux (x86_64, aarch64 static musl) and macOS (Apple Silicon arm64).
set -euo pipefail

REPO="charleschan2006-alias/Agy-Telegram-Bridge"
INSTALL_DIR="${TINYATB_INSTALL_DIR:-$HOME/.local/bin}"

fail() {
    echo "install.sh: $*" >&2
    exit 1
}

os="$(uname -s)"
arch="$(uname -m)"
case "$os/$arch" in
Linux/x86_64) artifact="x86_64-linux-musl" ;;
Linux/aarch64 | Linux/arm64) artifact="aarch64-linux-musl" ;;
Darwin/arm64 | Darwin/aarch64) artifact="aarch64-apple-darwin" ;;
*)
    fail "no prebuilt binary for $os/$arch. Build from source: cargo install --git https://github.com/$REPO"
    ;;
esac

command -v curl >/dev/null || fail "curl is required"

latest_url=$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/$REPO/releases/latest") ||
    fail "could not reach github.com"
tag="${latest_url##*/}"
case "$tag" in
v*) ;;
*) fail "no release found yet at https://github.com/$REPO/releases — build from source: cargo install --git https://github.com/$REPO" ;;
esac

name="tinyatb-$tag-$artifact"
base="https://github.com/$REPO/releases/download/$tag"
tmp=$(mktemp -d)
staged=""
trap 'rm -rf "$tmp"; [ -n "$staged" ] && rm -f -- "$staged"' EXIT

echo "Downloading tinyatb $tag ($artifact) ..."
curl -fsSL -o "$tmp/$name.tar.gz" "$base/$name.tar.gz" ||
    fail "download failed: $base/$name.tar.gz"
curl -fsSL -o "$tmp/$name.tar.gz.sha256" "$base/$name.tar.gz.sha256" ||
    fail "checksum download failed"
if command -v sha256sum >/dev/null 2>&1; then
    (cd "$tmp" && sha256sum -c "$name.tar.gz.sha256" >/dev/null) ||
        fail "checksum verification FAILED — refusing to install"
elif command -v shasum >/dev/null 2>&1; then
    (cd "$tmp" && shasum -a 256 -c "$name.tar.gz.sha256" >/dev/null) ||
        fail "checksum verification FAILED — refusing to install"
else
    fail "neither sha256sum nor shasum is installed"
fi

tar xzf "$tmp/$name.tar.gz" -C "$tmp"
mkdir -p "$INSTALL_DIR"
dest="$INSTALL_DIR/tinyatb"
if [ -d "$dest" ]; then
    fail "$dest is a directory — refusing to overwrite"
fi
staged=$(mktemp "$INSTALL_DIR/.tinyatb.install.XXXXXXXX") ||
    fail "cannot create staging file in $INSTALL_DIR"
install -m 755 "$tmp/$name/tinyatb" "$staged"
if [ "$os" = "Darwin" ] && command -v xattr >/dev/null 2>&1; then
    xattr -d com.apple.quarantine "$staged" 2>/dev/null || true
fi
version=$("$staged" --version) || fail "downloaded binary failed to execute"
if [ "$os" = "Linux" ]; then
    mv -fT -- "$staged" "$dest"
else
    mv -f -- "$staged" "$dest"
fi
staged=""

echo "Installed: $dest ($version)"
case ":$PATH:" in
*":$INSTALL_DIR:"*) ;;
*)
    echo
    echo "NOTE: $INSTALL_DIR is not on your PATH. Add to your shell profile:"
    echo "  export PATH=\"$INSTALL_DIR:\$PATH\""
    ;;
esac
echo
echo "Next: create a Telegram bot with @BotFather, then run"
echo "  tinyatb setup --bot-token <telegram-bot-token>"
echo "which pairs the chat, installs the Antigravity (agy) hooks, and starts the daemon."
