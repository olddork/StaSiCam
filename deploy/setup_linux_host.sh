#!/usr/bin/env bash
# One-time setup script for the Acer Aspire 1825PTZ running Linux Mint Xfce.
# Usage: bash deploy/setup_linux_host.sh

set -euo pipefail

INSTALL_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CURRENT_USER="$(whoami)"

echo "=== StaSi Linux Host Setup ==="
echo "Install dir : ${INSTALL_DIR}"
echo "User        : ${CURRENT_USER}"

echo "[1/5] Installing system packages (ffmpeg, python3-venv, openssh-server)..."
sudo apt-get update -qq
sudo apt-get install -y ffmpeg python3 python3-venv python3-pip openssh-server

echo "[2/5] Ensuring SSH service is enabled and running..."
sudo systemctl enable --now ssh

echo "[3/5] Creating Python virtual environment and installing StaSi..."
if [ ! -d "${INSTALL_DIR}/.venv" ]; then
    python3 -m venv "${INSTALL_DIR}/.venv"
fi
"${INSTALL_DIR}/.venv/bin/pip" install --upgrade pip
"${INSTALL_DIR}/.venv/bin/pip" install -e "${INSTALL_DIR}"

echo "[4/5] Preparing config & data directories..."
mkdir -p "${INSTALL_DIR}/data" "${INSTALL_DIR}/secrets" "/dev/shm/stasi"
[ -f "${INSTALL_DIR}/.env" ] || cp "${INSTALL_DIR}/.env.example" "${INSTALL_DIR}/.env"
[ -f "${INSTALL_DIR}/config/config.yaml" ] || cp "${INSTALL_DIR}/config/config.yaml.example" "${INSTALL_DIR}/config/config.yaml"
[ -f "${INSTALL_DIR}/config/cameras.yaml" ] || cp "${INSTALL_DIR}/config/cameras.yaml.example" "${INSTALL_DIR}/config/cameras.yaml"

echo "[5/5] Installing systemd service (stasi.service)..."
SERVICE_TMP="$(mktemp)"
sed -e "s|__USER__|${CURRENT_USER}|g" \
    -e "s|__INSTALL_DIR__|${INSTALL_DIR}|g" \
    "${INSTALL_DIR}/deploy/stasi.service.template" > "${SERVICE_TMP}"
sudo mv "${SERVICE_TMP}" /etc/systemd/system/stasi.service
sudo chmod 644 /etc/systemd/system/stasi.service
sudo systemctl daemon-reload
sudo systemctl enable stasi.service

echo ""
echo "=== Setup Complete ==="
echo "Local IP address(es): $(hostname -I)"
echo ""
echo "Next steps:"
echo "  1. Fill in ${INSTALL_DIR}/.env, config/cameras.yaml, config/config.yaml, and secrets/token.json"
echo "     (or push them from Windows using deploy\\deploy.ps1 -IncludeSecrets)."
echo "  2. Start the service:  sudo systemctl restart stasi.service"
echo "  3. Watch live logs:    journalctl -u stasi.service -f"
echo ""
echo "TIP (laptop lid close): To keep the Acer running with the lid closed, set:"
echo "  HandleLidSwitch=ignore"
echo "  HandleLidSwitchExternalPower=ignore"
echo "in /etc/systemd/logind.conf and run: sudo systemctl restart systemd-logind"
