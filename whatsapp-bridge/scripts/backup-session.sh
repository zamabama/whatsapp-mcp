#!/usr/bin/env bash
# Daily encrypted off-box snapshot of the whatsmeow SESSION store (whatsapp.db).
# Losing whatsapp.db = QR re-scan = downtime on an irreplaceable number, so this is
# the disaster-recovery backstop. messages.db is NOT backed up here (it is
# reconstructible history, not the irreplaceable session keys).
set -euo pipefail

BRIDGE_DIR="${BRIDGE_DIR:-$HOME/.claude/mcp-servers/whatsapp-mcp/whatsapp-bridge}"
STORE_DB="$BRIDGE_DIR/store/whatsapp.db"
# Off-box target: a path that syncs off this machine (e.g. iCloud Drive / a mounted
# remote). Override with BACKUP_DIR. Default is iCloud Drive so the snapshot leaves
# the local disk automatically.
BACKUP_DIR="${BACKUP_DIR:-$HOME/Library/Mobile Documents/com~apple~CloudDocs/primogen-backups/whatsapp-session}"
# AES key/passphrase: read from a file OUTSIDE the repo. NEVER commit it.
PASS_FILE="${BACKUP_PASS_FILE:-$HOME/.config/primogen/whatsapp-backup.pass}"
DEPLOYMENT_TAG="${DEPLOYMENT_TAG:-garuda}"   # which account this snapshot is for

[ -f "$STORE_DB" ]  || { echo "FATAL: session DB not found: $STORE_DB" >&2; exit 1; }
[ -f "$PASS_FILE" ] || { echo "FATAL: passphrase file not found: $PASS_FILE" >&2; exit 1; }
mkdir -p "$BACKUP_DIR"

TS="$(date +%Y%m%d-%H%M%S)"
TMP_SNAP="$(mktemp -t wa-session-snap.XXXXXX).db"
trap 'rm -f "$TMP_SNAP"' EXIT

# 1. Consistent snapshot WHILE the bridge holds the live DB (WAL-safe). No cp.
/usr/bin/sqlite3 "file:$STORE_DB?mode=ro" "VACUUM INTO '$TMP_SNAP'"

# 2. Encrypt to the off-box dir (AES-256-CBC, salted, PBKDF2).
OUT="$BACKUP_DIR/${DEPLOYMENT_TAG}-whatsapp-${TS}.db.enc"
openssl enc -aes-256-cbc -salt -pbkdf2 -in "$TMP_SNAP" -out "$OUT" -pass "file:$PASS_FILE"
echo "wrote $OUT ($(wc -c < "$OUT") bytes)"

# 3. Retain the last 14 daily snapshots for this deployment; prune older.
ls -1t "$BACKUP_DIR"/${DEPLOYMENT_TAG}-whatsapp-*.db.enc 2>/dev/null | tail -n +15 | while read -r old; do
  rm -f "$old"; echo "pruned $old"
done
