#!/usr/bin/env bash
# Build two .deb packages for ssh-nym:
#   ssh-nym-client  — ProxyCommand binary, no extra dependencies
#   ssh-nym-server  — same binary + systemd service, depends on openssh-server
#
# Usage:  ./build-deb.sh [version]
# Requires: cargo, dpkg-deb, strip, rustup target x86_64-unknown-linux-musl

set -euo pipefail

VERSION="${1:-$(grep '^version' Cargo.toml | head -1 | sed 's/.*"\(.*\)".*/\1/')}"
ARCH=$(dpkg --print-architecture 2>/dev/null || uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
OUTDIR="target/deb"

# ── 1. Release build (static musl — no glibc version dependency) ─────────────
TARGET="x86_64-unknown-linux-musl"
rustup target add "${TARGET}" 2>/dev/null || true
cargo build --release --target "${TARGET}"
strip "target/${TARGET}/release/ssh-nym"

mkdir -p "${OUTDIR}"

# ─────────────────────────────────────────────────────────────────────────────
# Helper: write shared doc files into a staging dir
# ─────────────────────────────────────────────────────────────────────────────
write_docs() {
    local staging="$1" pkg="$2"
    install -Dm644 /dev/stdin "${staging}/usr/share/doc/${pkg}/copyright" <<'DOC'
Format: https://www.debian.org/doc/packaging-manuals/copyright-format/1.0/
Upstream-Name: ssh-nym
Source: https://github.com/you/ssh-nym

Files: *
Copyright: 2026 You
License: GPL-3.0-only
DOC
    gzip -9 -c /dev/stdin > "${staging}/usr/share/doc/${pkg}/changelog.Debian.gz" <<CHANGES
${pkg} (${VERSION}) unstable; urgency=low

  * Initial release.

 -- You <you@example.com>  Sun, 22 Mar 2026 00:00:00 +0000
CHANGES
}

# ─────────────────────────────────────────────────────────────────────────────
# Package 1: ssh-nym-client  (binary only, no dependencies)
# ─────────────────────────────────────────────────────────────────────────────
PKG_CLIENT="ssh-nym-client"
STAGING_CLIENT="${OUTDIR}/${PKG_CLIENT}_${VERSION}_${ARCH}"
rm -rf "${STAGING_CLIENT}"

install -Dm755 "target/${TARGET}/release/ssh-nym" "${STAGING_CLIENT}/usr/bin/ssh-nym"
write_docs "${STAGING_CLIENT}" "${PKG_CLIENT}"

mkdir -p "${STAGING_CLIENT}/DEBIAN"
cat > "${STAGING_CLIENT}/DEBIAN/control" <<CTRL
Package: ${PKG_CLIENT}
Version: ${VERSION}
Architecture: ${ARCH}
Maintainer: You <you@example.com>
Installed-Size: $(du -sk "${STAGING_CLIENT}/usr" | cut -f1)
Conflicts: ssh-nym-server
Description: SSH over the Nym mixnet — client
 Use as a ProxyCommand to connect to any ssh-nym-server through the
 Nym privacy-preserving mixnet without exposing a public IP address.
 .
 Add to ~/.ssh/config:
   Host my-server
       ProxyCommand ssh-nym connect <NYM_ADDRESS>
CTRL

dpkg-deb --build --root-owner-group "${STAGING_CLIENT}" \
    "${OUTDIR}/${PKG_CLIENT}_${VERSION}_${ARCH}.deb"

# ─────────────────────────────────────────────────────────────────────────────
# Package 2: ssh-nym-server  (binary + systemd unit, depends on openssh-server)
# ─────────────────────────────────────────────────────────────────────────────
PKG_SERVER="ssh-nym-server"
STAGING_SERVER="${OUTDIR}/${PKG_SERVER}_${VERSION}_${ARCH}"
rm -rf "${STAGING_SERVER}"

install -Dm755 "target/${TARGET}/release/ssh-nym" "${STAGING_SERVER}/usr/bin/ssh-nym"
write_docs "${STAGING_SERVER}" "${PKG_SERVER}"

install -Dm644 /dev/stdin "${STAGING_SERVER}/lib/systemd/system/ssh-nym.service" <<'UNIT'
[Unit]
Description=SSH over Nym mixnet — server
After=network-online.target ssh.service
Wants=network-online.target

[Service]
Type=simple
ExecStart=/usr/bin/ssh-nym server
Restart=on-failure
RestartSec=10
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
UNIT

mkdir -p "${STAGING_SERVER}/DEBIAN"
cat > "${STAGING_SERVER}/DEBIAN/control" <<CTRL
Package: ${PKG_SERVER}
Version: ${VERSION}
Architecture: ${ARCH}
Maintainer: You <you@example.com>
Installed-Size: $(du -sk "${STAGING_SERVER}/usr" | cut -f1)
Depends: openssh-server | ssh-server
Conflicts: ssh-nym-client
Description: SSH over the Nym mixnet — server
 Exposes a local sshd through a persistent Nym mixnet address so clients
 can connect without the server having a public IP address.
 .
 Enable with: systemctl enable --now ssh-nym
CTRL

cat > "${STAGING_SERVER}/DEBIAN/postinst" <<'POSTINST'
#!/bin/sh
set -e
if [ "$1" = "configure" ]; then
    systemctl daemon-reload || true
fi
POSTINST
chmod 755 "${STAGING_SERVER}/DEBIAN/postinst"

cat > "${STAGING_SERVER}/DEBIAN/postrm" <<'POSTRM'
#!/bin/sh
set -e
if [ "$1" = "remove" ] || [ "$1" = "purge" ]; then
    systemctl daemon-reload || true
fi
POSTRM
chmod 755 "${STAGING_SERVER}/DEBIAN/postrm"

dpkg-deb --build --root-owner-group "${STAGING_SERVER}" \
    "${OUTDIR}/${PKG_SERVER}_${VERSION}_${ARCH}.deb"

# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo "Packages ready:"
echo "  ${OUTDIR}/${PKG_CLIENT}_${VERSION}_${ARCH}.deb  (no extra deps)"
echo "  ${OUTDIR}/${PKG_SERVER}_${VERSION}_${ARCH}.deb  (requires openssh-server)"
echo ""
echo "Client install:"
echo "  sudo dpkg -i ${OUTDIR}/${PKG_CLIENT}_${VERSION}_${ARCH}.deb"
echo ""
echo "Server install:"
echo "  sudo dpkg -i ${OUTDIR}/${PKG_SERVER}_${VERSION}_${ARCH}.deb"
echo "  sudo systemctl enable --now ssh-nym"
