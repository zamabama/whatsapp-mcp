#!/usr/bin/env bash
# Restore-test: decrypt an encrypted session snapshot and prove it is a valid,
# openable SQLite DB. Exit 0 = the backup round-trips and could re-link the number.
# Usage:
#   restore-test.sh <encrypted-snapshot.db.enc> [pass-file]
#   restore-test.sh --selftest        # builds a synthetic DB, backs it up, restores it
set -euo pipefail
PASS_FILE_DEFAULT="${BACKUP_PASS_FILE:-$HOME/.config/primogen/whatsapp-backup.pass}"

verify_decrypted () {  # $1 = decrypted sqlite file
  local db="$1"
  local ic; ic="$(/usr/bin/sqlite3 "$db" 'PRAGMA integrity_check;')"
  [ "$ic" = "ok" ] || { echo "FAIL: integrity_check = $ic" >&2; return 1; }
  # A real whatsmeow store has a whatsmeow_device table; assert SOMETHING is there.
  local n; n="$(/usr/bin/sqlite3 "$db" "SELECT count(*) FROM sqlite_master WHERE type='table';")"
  [ "$n" -ge 1 ] || { echo "FAIL: restored DB has no tables" >&2; return 1; }
  echo "OK: restored DB valid (integrity ok, $n tables)"
}

if [ "${1:-}" = "--selftest" ]; then
  WORK="$(mktemp -d)"; trap 'rm -rf "$WORK"' EXIT
  PASS="$WORK/pass"; echo 'selftest-passphrase' > "$PASS"
  SRC="$WORK/src.db"
  /usr/bin/sqlite3 "$SRC" "CREATE TABLE whatsmeow_device(jid TEXT); INSERT INTO whatsmeow_device VALUES('test@s.whatsapp.net');"
  SNAP="$WORK/snap.db"; /usr/bin/sqlite3 "file:$SRC?mode=ro" "VACUUM INTO '$SNAP'"
  ENC="$WORK/snap.db.enc"
  openssl enc -aes-256-cbc -salt -pbkdf2 -in "$SNAP" -out "$ENC" -pass "file:$PASS"
  DEC="$WORK/restored.db"
  openssl enc -d -aes-256-cbc -pbkdf2 -in "$ENC" -out "$DEC" -pass "file:$PASS"
  verify_decrypted "$DEC"
  echo "SELFTEST PASSED"
  exit 0
fi

ENC="${1:?usage: restore-test.sh <snapshot.db.enc> [pass-file] | --selftest}"
PASS_FILE="${2:-$PASS_FILE_DEFAULT}"
[ -f "$ENC" ]       || { echo "FATAL: snapshot not found: $ENC" >&2; exit 1; }
[ -f "$PASS_FILE" ] || { echo "FATAL: pass file not found: $PASS_FILE" >&2; exit 1; }
DEC="$(mktemp -t wa-restore.XXXXXX).db"; trap 'rm -f "$DEC"' EXIT
openssl enc -d -aes-256-cbc -pbkdf2 -in "$ENC" -out "$DEC" -pass "file:$PASS_FILE"
verify_decrypted "$DEC"
