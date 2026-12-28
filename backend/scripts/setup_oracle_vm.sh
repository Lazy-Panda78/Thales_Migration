#!/usr/bin/env bash
# ==============================================================================
# One-Time Oracle Cloud Always Free (Ubuntu 24.04 ARM64 / AMD64) Bootstrap Script
#
# Installs Docker + Compose plugin, opens ports 80/443 in Oracle's iptables,
# clones the repository, and creates a starter backend/.env for Neon + Caddy.
#
# Usage on your fresh OCI Ubuntu VM:
#   chmod +x setup_oracle_vm.sh
#   ./setup_oracle_vm.sh [REPO_URL] [BRANCH]
# ==============================================================================
set -euo pipefail

REPO_URL="${1:-https://github.com/Lazy-Panda78/Thales_Migration.git}"
BRANCH="${2:-main}"
APP_DIR="${APP_DIR:-$HOME/Thales_Migration}"

echo "==> [1/5] Updating packages and installing Docker + Compose plugin..."
sudo apt-get update -y
sudo apt-get install -y ca-certificates curl gnupg git iptables-persistent

if ! command -v docker >/dev/null 2>&1; then
  sudo install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
  sudo chmod a+r /etc/apt/keyrings/docker.gpg
  echo \
    "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu \
    $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | \
    sudo tee /etc/apt/sources.list.d/docker.list >/dev/null
  sudo apt-get update -y
  sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
fi

sudo systemctl enable --now docker
sudo usermod -aG docker "$USER" || true

echo "==> [2/5] Opening TCP 80, TCP 443, and UDP 443 in Oracle Ubuntu iptables..."
for proto_port in "tcp:80" "tcp:443" "udp:443"; do
  proto="${proto_port%%:*}"
  port="${proto_port##*:}"
  if ! sudo iptables -C INPUT -p "$proto" --dport "$port" -j ACCEPT 2>/dev/null; then
    sudo iptables -I INPUT 6 -m state --state NEW -p "$proto" --dport "$port" -j ACCEPT
  fi
done
sudo netfilter-persistent save

echo "==> [3/5] Cloning / updating repository at ${APP_DIR}..."
if [ -d "$APP_DIR/.git" ]; then
  cd "$APP_DIR"
  git fetch --prune origin
  git checkout -B "$BRANCH" "origin/$BRANCH"
  git reset --hard "origin/$BRANCH"
else
  git clone --branch "$BRANCH" "$REPO_URL" "$APP_DIR"
  cd "$APP_DIR"
fi

echo "==> [4/5] Preparing backend/.env..."
PUBLIC_IP="$(curl -fsS --max-time 5 https://api.ipify.org 2>/dev/null || echo 'YOUR_OCI_PUBLIC_IP')"
if [ ! -f "$APP_DIR/backend/.env" ]; then
  cat > "$APP_DIR/backend/.env" <<EOF
# Oracle Cloud Always Free + Neon Serverless PostgreSQL Production Config
ENVIRONMENT=prod
LOG_LEVEL=INFO
EXECUTION_MODE=inline

# Free automatic HTTPS via sslip.io (or replace with your own domain, e.g. migrate.yourdomain.com)
SITE_DOMAIN=${PUBLIC_IP}.sslip.io

# Paste your Neon pooled DATABASE_URL / STATE_DB_URL here:
STATE_DB_URL=postgresql+psycopg://<user>:<password>@<endpoint>-pooler.<region>.aws.neon.tech/neondb?sslmode=require

# Optional: Neon Realtime Live SQL WebSocket push
NEON_REALTIME_URL=
NEON_REALTIME_SECRET=
NEON_REALTIME_DB=neondb

# Leave API_KEY empty if using Caddy Basic Auth or demo mode
API_KEY=
EOF
  chmod 600 "$APP_DIR/backend/.env"
  echo "Created starter $APP_DIR/backend/.env — edit it with your Neon credentials before starting!"
else
  echo "Existing $APP_DIR/backend/.env preserved."
fi

echo "==> [5/5] Bootstrap complete!"
echo ""
echo "Next steps:"
echo "  1. Log out and SSH back in (so docker group applies), OR run: newgrp docker"
echo "  2. Edit Neon credentials:  nano $APP_DIR/backend/.env"
echo "  3. Start production stack: cd $APP_DIR/backend && docker compose -f docker-compose.oracle.yml up -d --build"
echo "  4. Verify live HTTPS:      curl -fsS https://${PUBLIC_IP}.sslip.io/health"
echo "  5. Add GitHub Actions secrets (OCI_HOST=${PUBLIC_IP}, OCI_USER=${USER}, OCI_SSH_KEY) — see docs/ORACLE_CLOUD_CICD_DEPLOY.md"
