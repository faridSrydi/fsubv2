#!/usr/bin/env bash
set -euo pipefail

# ============================================================================
# Fsub v2 — 1-Command VPS Installer & CLI Manager (`sudo fsub-v2 ...`)
# ============================================================================
INSTALL_DIR="/opt/fsub-v2"
BIN_PATH="$INSTALL_DIR/bin/fsub-server"
SERVICE_NAME="fsub-server"
GITHUB_REPO="${GITHUB_REPO:-faridSrydi/fsubv2}"
RELEASE_TAG="${RELEASE_TAG:-fsub-v2-latest}"

if [[ $EUID -ne 0 ]]; then
  echo "Jalankan sebagai root: sudo bash install_vps.sh"
  exit 1
fi

echo "==> Menyiapkan direktori $INSTALL_DIR ..."
mkdir -p "$INSTALL_DIR/bin"

if [[ -f "./target/release/fsub-server" ]]; then
  echo "==> Menyalin binary lokal ./target/release/fsub-server ..."
  cp -f ./target/release/fsub-server "$BIN_PATH"
elif [[ -n "$GITHUB_REPO" ]]; then
  URL="https://github.com/${GITHUB_REPO}/releases/download/${RELEASE_TAG}/fsub-server"
  echo "==> Mengunduh binary dari $URL ..."
  curl -fsSL "$URL" -o "$BIN_PATH"
else
  echo "==> Mengompilasi fsub-server secara lokal (cargo build --release)..."
  if ! command -v cargo >/dev/null 2>&1; then
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
    # shellcheck disable=SC1091
    source "$HOME/.cargo/env"
  fi
  cargo build --release --bin fsub-server
  cp -f ./target/release/fsub-server "$BIN_PATH"
fi

chmod +x "$BIN_PATH"

if [[ ! -f "$INSTALL_DIR/.env" && -f "./.env.example" ]]; then
  cp ./.env.example "$INSTALL_DIR/.env"
  echo "==> File $INSTALL_DIR/.env dibuat dari .env.example — WAJIB diedit sebelum start!"
fi

cat >/etc/systemd/system/${SERVICE_NAME}.service <<'EOF'
[Unit]
Description=Fsub v2 — Pure Rust Multi-FileSharing Bot & Seller Dashboard
After=network-online.target redis-server.service
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/fsub-v2
EnvironmentFile=/opt/fsub-v2/.env
ExecStart=/opt/fsub-v2/bin/fsub-server
Restart=always
RestartSec=3
MemoryMax=512M
LimitNOFILE=65535
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
EOF

# Install helper CLI `fsub-v2`
cat >/usr/local/bin/fsub-v2 <<EOF
#!/usr/bin/env bash
set -euo pipefail
CMD="\${1:-status}"
case "\$CMD" in
  start)   systemctl start ${SERVICE_NAME} && systemctl status --no-pager ${SERVICE_NAME} ;;
  stop)    systemctl stop ${SERVICE_NAME} ;;
  restart) systemctl restart ${SERVICE_NAME} && systemctl status --no-pager ${SERVICE_NAME} ;;
  status)  systemctl status --no-pager ${SERVICE_NAME} ;;
  logs)    journalctl -u ${SERVICE_NAME} -f -n 100 ;;
  env)     \${EDITOR:-nano} ${INSTALL_DIR}/.env ;;
  update)
    if [[ -z "\${GITHUB_REPO:-${GITHUB_REPO}}" ]]; then
      echo "Set GITHUB_REPO=owner/repo terlebih dahulu untuk auto-update dari GitHub Release."
      exit 1
    fi
    REPO="\${GITHUB_REPO:-${GITHUB_REPO}}"
    URL="https://github.com/\${REPO}/releases/download/${RELEASE_TAG}/fsub-server"
    echo "Downloading \$URL ..."
    curl -fsSL "\$URL" -o "${BIN_PATH}.new"
    chmod +x "${BIN_PATH}.new"
    systemctl stop ${SERVICE_NAME} || true
    mv -f "${BIN_PATH}.new" "${BIN_PATH}"
    systemctl start ${SERVICE_NAME}
    echo "Update selesai!"
    ;;
  *)
    echo "Usage: fsub-v2 {start|stop|restart|status|logs|env|update}"
    exit 1
    ;;
esac
EOF
chmod +x /usr/local/bin/fsub-v2

systemctl daemon-reload
systemctl enable ${SERVICE_NAME}

echo ""
echo "✅ Instalasi Fsub v2 selesai!"
echo "1. Edit konfigurasi : sudo fsub-v2 env"
echo "2. Jalankan service : sudo fsub-v2 start"
echo "3. Lihat live logs  : sudo fsub-v2 logs"
