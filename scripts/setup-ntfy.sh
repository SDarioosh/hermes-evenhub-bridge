#!/usr/bin/env bash
# Stand up a private ntfy server for the Even Hub bridge's phone pushes, under its own user.
#
#   sudo bash scripts/setup-ntfy.sh            # install / repair (safe to run again)
#
# What it does (as root, once):
#   - installs a pinned, checksum-verified ntfy release to /usr/local/bin/ntfy
#   - creates the system user `ntfy` (no login, no shell) that owns the server and its data
#   - writes /etc/ntfy/server.yml: loopback only, every topic denied unless a user is granted it
#   - runs ntfy as a hardened systemd service
#   - creates two ntfy accounts: `hermes-pub` (may only WRITE topic evenhub) and `phone` (may only
#     READ evenhub and odysseus). Hermes gets a publish-only token; nothing else.
#   - publishes the server on the tailnet with `tailscale serve` (HTTPS, tailnet only, no Funnel)
#   - writes EVENHUB_NTFY_URL / _TOPIC / _TOKEN into the Hermes env file
#
# Nothing secret is printed except the phone password, once, on first creation.
# Later, to make Odysseus publish too:
#   sudo -u ntfy env NTFY_CONFIG_FILE=/etc/ntfy/server.yml NTFY_PASSWORD=... ntfy user add odysseus-pub
#   sudo -u ntfy env NTFY_CONFIG_FILE=/etc/ntfy/server.yml ntfy access odysseus-pub odysseus write-only
#   sudo -u ntfy env NTFY_CONFIG_FILE=/etc/ntfy/server.yml ntfy token add --label odysseus odysseus-pub
set -euo pipefail

# ── settings (override from the environment) ──────────────────────────────────────────────
NTFY_VERSION="${NTFY_VERSION:-2.38.4}"
NTFY_SHA256="${NTFY_SHA256:-067d17fda524519d44ed7b416739ee0e91ee6e6f35f1f403d66d0f9b42947ebe}"  # linux_amd64 tarball
NTFY_PORT="${NTFY_PORT:-2586}"             # loopback port the server listens on
SERVE_PORT="${SERVE_PORT:-8445}"           # tailnet HTTPS port the phone connects to
TOPIC="${TOPIC:-evenhub}"                  # the bridge's topic
EXTRA_READ_TOPICS="${EXTRA_READ_TOPICS:-odysseus}"  # topics the phone may also read (for later)
HERMES_USER="${HERMES_USER:-hermes}"
HERMES_ENV="${HERMES_ENV:-/home/${HERMES_USER}/.hermes/.env}"
PHONE_USER="${PHONE_USER:-phone}"
PUB_USER="${PUB_USER:-hermes-pub}"
CONF=/etc/ntfy/server.yml
DATA=/var/lib/ntfy

[ "$(id -u)" -eq 0 ] || { echo "run as root: sudo bash $0" >&2; exit 1; }
[ "$(uname -m)" = x86_64 ] || { echo "this script pins the linux amd64 build; set NTFY_VERSION/NTFY_SHA256 for $(uname -m)" >&2; exit 1; }
[ -f "$HERMES_ENV" ] || { echo "Hermes env file not found: $HERMES_ENV" >&2; exit 1; }
for c in curl tar sha256sum systemctl runuser; do command -v "$c" >/dev/null || { echo "missing: $c" >&2; exit 1; }; done

# Refuse to share a port with something else (our own service on a re-run is fine).
if ss -ltn "( sport = :${NTFY_PORT} )" | grep -q LISTEN && ! systemctl is-active --quiet ntfy; then
  echo "port ${NTFY_PORT} is already in use by something else; set NTFY_PORT" >&2; exit 1
fi

ntfycli() { runuser -u ntfy -- env NTFY_CONFIG_FILE="$CONF" "$@"; }

# ── 1. binary ─────────────────────────────────────────────────────────────────────────────
if [ ! -x /usr/local/bin/ntfy ] || ! /usr/local/bin/ntfy --version 2>/dev/null | grep -q "$NTFY_VERSION"; then
  echo "== installing ntfy ${NTFY_VERSION}"
  tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
  curl -fsSL -o "$tmp/ntfy.tgz" \
    "https://github.com/binwiederhier/ntfy/releases/download/v${NTFY_VERSION}/ntfy_${NTFY_VERSION}_linux_amd64.tar.gz"
  echo "${NTFY_SHA256}  $tmp/ntfy.tgz" | sha256sum -c - >/dev/null || { echo "checksum mismatch, aborting" >&2; exit 1; }
  tar -xzf "$tmp/ntfy.tgz" -C "$tmp"
  install -m 0755 "$tmp/ntfy_${NTFY_VERSION}_linux_amd64/ntfy" /usr/local/bin/ntfy
fi

# ── 2. user, directories, config ─────────────────────────────────────────────────────────
id ntfy >/dev/null 2>&1 || {
  echo "== creating system user ntfy"
  useradd --system --home-dir "$DATA" --no-create-home --shell /usr/sbin/nologin ntfy
}
install -d -o ntfy -g ntfy -m 0750 "$DATA"
install -d -o root -g ntfy -m 0750 /etc/ntfy

BASE_URL="${BASE_URL:-}"
if [ -z "$BASE_URL" ] && command -v tailscale >/dev/null; then
  dns=$(tailscale status --json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["Self"]["DNSName"].rstrip("."))' 2>/dev/null || true)
  [ -n "$dns" ] && BASE_URL="https://${dns}:${SERVE_PORT}"
fi
[ -n "$BASE_URL" ] || { echo "could not work out the tailnet name; set BASE_URL=https://<host>.<tailnet>.ts.net:${SERVE_PORT}" >&2; exit 1; }

cat > "$CONF" <<EOF
# Managed by hermes-evenhub-bridge scripts/setup-ntfy.sh
base-url: "${BASE_URL}"
listen-http: "127.0.0.1:${NTFY_PORT}"
behind-proxy: true
cache-file: "${DATA}/cache.db"
cache-duration: "24h"
auth-file: "${DATA}/user.db"
auth-default-access: "deny-all"
enable-signup: false
enable-login: true
EOF
chown root:ntfy "$CONF"; chmod 0640 "$CONF"

# ── 3. service ────────────────────────────────────────────────────────────────────────────
cat > /etc/systemd/system/ntfy.service <<EOF
[Unit]
Description=ntfy notification server (Even Hub / Hermes pushes)
After=network-online.target
Wants=network-online.target

[Service]
User=ntfy
Group=ntfy
ExecStart=/usr/local/bin/ntfy serve --config ${CONF}
Restart=on-failure
RestartSec=3
NoNewPrivileges=true
PrivateTmp=true
PrivateDevices=true
ProtectSystem=strict
ProtectHome=true
ProtectKernelTunables=true
ProtectKernelModules=true
ProtectControlGroups=true
RestrictSUIDSGID=true
RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6
LockPersonality=true
ReadWritePaths=${DATA}

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable ntfy >/dev/null 2>&1
systemctl restart ntfy
for _ in $(seq 1 30); do curl -fsS "http://127.0.0.1:${NTFY_PORT}/v1/health" >/dev/null 2>&1 && break; sleep 0.5; done
curl -fsS "http://127.0.0.1:${NTFY_PORT}/v1/health" >/dev/null || { echo "ntfy did not come up: journalctl -u ntfy -n 30" >&2; exit 1; }
echo "== ntfy is running on 127.0.0.1:${NTFY_PORT}"

# ── 4. accounts and access ───────────────────────────────────────────────────────────────
user_exists() { ntfycli ntfy user list 2>/dev/null | grep -q "^user ${1} "; }

PHONE_PASS_SHOWN=""
if ! user_exists "$PHONE_USER"; then
  PHONE_PASS="${PHONE_PASSWORD:-$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 20)}"
  ntfycli env NTFY_PASSWORD="$PHONE_PASS" ntfy user add "$PHONE_USER" >/dev/null
  PHONE_PASS_SHOWN="$PHONE_PASS"
fi
if ! user_exists "$PUB_USER"; then
  # Nobody logs in as this account; only its token is used.
  ntfycli env NTFY_PASSWORD="$(head -c 32 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 32)" ntfy user add "$PUB_USER" >/dev/null
fi
ntfycli ntfy access "$PUB_USER" "$TOPIC" write-only >/dev/null
for t in "$TOPIC" $EXTRA_READ_TOPICS; do ntfycli ntfy access "$PHONE_USER" "$t" read-only >/dev/null; done

# ── 5. publish token for Hermes (kept if the current one still works) ────────────────────
current=$(grep -E '^EVENHUB_NTFY_TOKEN=' "$HERMES_ENV" | tail -1 | cut -d= -f2- || true)
works() { [ -n "$1" ] && [ "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $1" \
    -H 'Content-Type: application/json' -d "{\"topic\":\"${TOPIC}\",\"message\":\"ntfy setup check\",\"priority\":1}" \
    "http://127.0.0.1:${NTFY_PORT}/")" = 200 ]; }
if works "$current"; then
  TOKEN="$current"
else
  TOKEN=$(ntfycli ntfy token add --label "hermes bridge" "$PUB_USER" | grep -o 'tk_[a-z0-9]*' | head -1)
  [ -n "$TOKEN" ] || { echo "could not create a token" >&2; exit 1; }
fi

# ── 6. Hermes env file (rewritten in place so the owner and mode stay) ───────────────────
tmp_env=$(mktemp)
grep -vE '^EVENHUB_NTFY_(URL|TOPIC|TOKEN)=' "$HERMES_ENV" > "$tmp_env" || true
{ cat "$tmp_env"
  echo "EVENHUB_NTFY_URL=http://127.0.0.1:${NTFY_PORT}"
  echo "EVENHUB_NTFY_TOPIC=${TOPIC}"
  echo "EVENHUB_NTFY_TOKEN=${TOKEN}"; } > "$HERMES_ENV"
rm -f "$tmp_env"

# ── 7. tailnet access for the phone ──────────────────────────────────────────────────────
if command -v tailscale >/dev/null; then
  tailscale serve --bg --https="${SERVE_PORT}" "http://127.0.0.1:${NTFY_PORT}" >/dev/null
fi

# ── 8. checks ─────────────────────────────────────────────────────────────────────────────
anon=$(curl -s -o /dev/null -w '%{http_code}' -d x "http://127.0.0.1:${NTFY_PORT}/${TOPIC}")
other=$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $TOKEN" -d x "http://127.0.0.1:${NTFY_PORT}/not-${TOPIC}")
works "$TOKEN" && ok=OK || ok=FAILED
echo "== checks: publish with token ${ok}; anonymous publish ${anon} (want 403); token on another topic ${other} (want 403)"
[ "$ok" = OK ] && [ "$anon" = 403 ] && [ "$other" = 403 ] || { echo "a check failed" >&2; exit 1; }

cat <<EOF

Done.
  Server (tailnet):  ${BASE_URL}
  Bridge settings:   written to ${HERMES_ENV} (EVENHUB_NTFY_URL / _TOPIC / _TOKEN)
  Phone app:         install ntfy, add the server ${BASE_URL}, log in as '${PHONE_USER}',
                     subscribe to topic '${TOPIC}'; then allow the ntfy app in the Even app's
                     notification settings so the G2 mirrors it.
EOF
if [ -n "$PHONE_PASS_SHOWN" ]; then
  echo "  Phone password:    ${PHONE_PASS_SHOWN}   (shown once; reset with: sudo -u ntfy env NTFY_CONFIG_FILE=${CONF} NTFY_PASSWORD=new ntfy user change-pass ${PHONE_USER})"
fi
cat <<'EOF'

Last step: restart the gateway so the bridge reads the new settings:
  sudo systemctl restart hermes-gateway
EOF
