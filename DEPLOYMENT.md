# Deployment & operations (READ THIS FIRST)

**There is ONE codebase.** GitHub `zamabama/whatsapp-mcp` (`main`) is the single source
of truth. It is deployed twice on this machine to serve two WhatsApp accounts. The
*code* is identical in both; only **runtime config + data** differ.

> If you are an agent about to "fix" the bridge: edit the code, commit, push to `main`,
> then `git pull` in **both** deployment dirs. Do **not** hand-edit one copy and assume
> it's "the" bridge — that is how this drifted before.

## The two deployments

| | Personal | Business ("garuda") |
|---|---|---|
| Code dir | `~/.claude/mcp-servers/whatsapp-mcp-personal` | `~/.claude/mcp-servers/whatsapp-mcp` |
| Account/data | `whatsapp-bridge/store/` (gitignored) | `whatsapp-bridge/store/` (gitignored) |
| Port | **8180** | **8179** |
| LaunchAgent | `~/Library/LaunchAgents/com.zam.whatsapp-personal.plist` | `~/Library/LaunchAgents/com.garuda.whatsapp-bridge.plist` |
| Used by (`.mcp.json`) | global `~/.claude`, Cocobun, Glowup, bali-biz | primogen, peptide-biz |

Both git clones share the same `origin` (`zamabama/whatsapp-mcp`) and `upstream`
(`lharries/whatsapp-mcp`).

## What is code vs. per-deployment

- **Code (committed, identical in both):** `whatsapp-bridge/*.go`, `whatsapp-mcp-server/*.py`.
- **Per-deployment (NOT code):**
  - `whatsapp-bridge/store/` — the WhatsApp account session (`whatsapp.db`), the message
    DB (`messages.db`), media, and `bridge_port.txt`. All gitignored.
  - The port, set via the `WHATSAPP_BRIDGE_PORT` env var in each LaunchAgent plist.

### How the port flows (no per-project config needed)

1. The LaunchAgent plist sets `WHATSAPP_BRIDGE_PORT` (8180 / 8179).
2. The bridge listens on it and writes it to `store/bridge_port.txt`.
3. The MCP reader (`whatsapp.py`) resolves its port from `WHATSAPP_BRIDGE_PORT` →
   else `store/bridge_port.txt` → else `8080`. So `.mcp.json` files need **no** port/env.

## Update both deployments (after pushing to `main`)

```sh
for D in whatsapp-mcp-personal whatsapp-mcp; do
  cd ~/.claude/mcp-servers/$D
  git pull --ff-only origin main
  (cd whatsapp-bridge && go build -o whatsapp-bridge.new .)
done
# Personal:
P=~/Library/LaunchAgents/com.zam.whatsapp-personal.plist
cd ~/.claude/mcp-servers/whatsapp-mcp-personal/whatsapp-bridge
launchctl unload "$P"; mv whatsapp-bridge.new whatsapp-bridge; launchctl load "$P"
# Business:
G=~/Library/LaunchAgents/com.garuda.whatsapp-bridge.plist
cd ~/.claude/mcp-servers/whatsapp-mcp/whatsapp-bridge
launchctl unload "$G"; mv whatsapp-bridge.new whatsapp-bridge; launchctl load "$G"
```

Restarting drops that account's live WhatsApp connection for ~5–15s; it reconnects
automatically (`KeepAlive=true`) and needs **no** QR re-auth (session is in `store/`).

## Verify

```sh
curl -s localhost:8180/api/health   # personal
curl -s localhost:8179/api/health   # business
# expect: {"connected":true,"logged_in":true,"status":"ok","version":"1.2.0-..."}
```

## Rollback

- Each deployment keeps a pre-change binary backup next to it (gitignored
  `whatsapp-bridge.*`, e.g. `whatsapp-bridge.pre-ordering-fix`,
  `whatsapp-bridge.pre-consolidation`). To roll back: `launchctl unload`, copy the
  backup over `whatsapp-bridge`, `launchctl load`.
- The business clone's pre-consolidation working-tree edits are saved in `git stash`
  (`git stash list`).

## Behaviour notes (1.2.0-message-ordering)

- The bridge writes the chat row and the message row in **one transaction**
  (`StoreChatAndMessage`), so an external reader never sees a chat whose
  `last_message_time` is newer than its newest stored message.
- The DB contains two timestamp text formats (space- vs `T`-separated, from the Go
  bridge vs the Python outbound logger). Chronological ordering is normalised on the
  **read** side — `whatsapp.py` wraps every comparison/`ORDER BY` in `datetime()`. Do
  not add timestamp-format comparisons to the Go write path.

## Hardening: whatsmeow bumps, session backup, recovery (WP-H1/H5/H7)

### 405 "client outdated" -> bump whatsmeow

- On a 405 the bridge writes `store/NEEDS_BUMP` (sibling of `NEEDS_AUTH`), STOPS reconnecting
  (every retry re-fails the same way), alerts, and reports `status: client_outdated` on
  `/api/health`; it clears NEEDS_BUMP automatically on a clean connect. NEEDS_AUTH = human QR
  re-scan; NEEDS_BUMP = bump whatsmeow. Never delete the session on a 405.
- Fix it with the **whatsmeow-bump** job (`.github/workflows/whatsmeow-bump.yml`): runs monthly
  and on manual `workflow_dispatch` (fire it when you see a 405 / NEEDS_BUMP /
  `curl localhost:8179/api/health` returns `"status":"client_outdated"`). It `go get -u`s
  whatsmeow, builds + tests, opens a PR ONLY on green, never touches `main`. Merging is a human
  step; after merge, rebuild + launchctl-swap BOTH deployments (see "Update both deployments")
  and confirm `/api/health` status leaves `client_outdated`.

### Daily encrypted off-box session backup

- `whatsapp-bridge/scripts/backup-session.sh` takes a WAL-safe `VACUUM INTO` snapshot of
  `store/whatsapp.db` (the irreplaceable session keys; messages.db is reconstructible and NOT
  backed up), AES-256-encrypts it (passphrase in `~/.config/primogen/whatsapp-backup.pass`,
  NEVER committed), writes it off-box (iCloud Drive default; override `BACKUP_DIR`), keeps 14 days.
- One-time prereq: `mkdir -p ~/.config/primogen && openssl rand -base64 48 > ~/.config/primogen/whatsapp-backup.pass && chmod 600 ~/.config/primogen/whatsapp-backup.pass`.
- Schedule per deployment (each has a SEPARATE whatsapp.db), e.g. crontab:

```
15 4 * * * BRIDGE_DIR=$HOME/.claude/mcp-servers/whatsapp-mcp/whatsapp-bridge DEPLOYMENT_TAG=garuda /bin/bash $HOME/.claude/mcp-servers/whatsapp-mcp/whatsapp-bridge/scripts/backup-session.sh >> /tmp/wa-backup.log 2>&1
```

  plus an analogous line for the personal deployment (`DEPLOYMENT_TAG=personal`, its own BRIDGE_DIR).

### Restore / re-link from backup

- Verify any snapshot: `scripts/restore-test.sh <file>.db.enc` (or `--selftest` to smoke the pipeline).
- Recover after a lost/corrupt store: `launchctl unload` the plist, then

```
openssl enc -d -aes-256-cbc -pbkdf2 -in <snap>.db.enc -out store/whatsapp.db -pass file:~/.config/primogen/whatsapp-backup.pass
```

  then `launchctl load` and `curl localhost:8179/api/health`. If the snapshot is too stale and
  WhatsApp has invalidated the linked-device session, fall back to the QR re-scan (NEEDS_AUTH) —
  the backup minimises but does not always eliminate a re-scan.
