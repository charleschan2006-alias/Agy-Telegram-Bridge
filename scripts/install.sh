#!/usr/bin/env bash
# tinyATB installer: downloads the latest prebuilt release binary — no Rust
# toolchain, no source checkout. Usage:
#
#   curl -fsSL https://raw.githubusercontent.com/charleschan2006-alias/Agy-Telegram-Bridge/main/scripts/install.sh | bash
#
# Installs to ~/.local/bin/tinyatb (override with TINYATB_INSTALL_DIR).
# The binary is a static musl build: it runs on any Linux x86_64, no
# system libraries required.
set -euo pipefail

REPO="charleschan2006-alias/Agy-Telegram-Bridge"
INSTALL_DIR="${TINYATB_INSTALL_DIR:-$HOME/.local/bin}"

fail() {
    echo "install.sh: $*" >&2
    exit 1
}

[ "$(uname -s)" = "Linux" ] || fail "prebuilt binaries are Linux-only. On other systems build from source: cargo install --git https://github.com/$REPO"
[ "$(uname -m)" = "x86_64" ] || fail "prebuilt binaries are x86_64-only for now. On $(uname -m) build from source: cargo install --git https://github.com/$REPO"
command -v curl >/dev/null || fail "curl is required"

latest_url=$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/$REPO/releases/latest") ||
    fail "could not reach github.com"
tag="${latest_url##*/}"
case "$tag" in
v*) ;;
*) fail "no release found yet at https://github.com/$REPO/releases — build from source: cargo install --git https://github.com/$REPO" ;;
esac

name="tinyatb-$tag-x86_64-linux-musl"
base="https://github.com/$REPO/releases/download/$tag"
tmp=$(mktemp -d)
staged=""
trap 'rm -rf "$tmp"; [ -n "$staged" ] && rm -f -- "$staged"' EXIT

echo "Downloading tinyatb $tag ..."
curl -fsSL -o "$tmp/$name.tar.gz" "$base/$name.tar.gz" ||
    fail "download failed: $base/$name.tar.gz"
curl -fsSL -o "$tmp/$name.tar.gz.sha256" "$base/$name.tar.gz.sha256" ||
    fail "checksum download failed"
(cd "$tmp" && sha256sum -c "$name.tar.gz.sha256" >/dev/null) ||
    fail "checksum verification FAILED — refusing to install"

tar xzf "$tmp/$name.tar.gz" -C "$tmp"
mkdir -p "$INSTALL_DIR"
staged=$(mktemp "$INSTALL_DIR/.tinyatb.install.XXXXXXXX") ||
    fail "cannot create staging file in $INSTALL_DIR"
install -m 755 "$tmp/$name/tinyatb" "$staged"
version=$("$staged" --version) || fail "downloaded binary failed to execute"
mv -fT -- "$staged" "$INSTALL_DIR/tinyatb"
staged=""

echo "Installed: $INSTALL_DIR/tinyatb ($version)"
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
