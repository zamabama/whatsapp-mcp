package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

// A quote-reply sent as extended text should yield the quoted message's stanza ID,
// the participant who sent the quoted message, and a snippet of the quoted text.
func TestExtractQuotedContext_ExtendedTextReply(t *testing.T) {
	msg := &waProto.Message{
		ExtendedTextMessage: &waProto.ExtendedTextMessage{
			Text: proto.String("yes, this one is correct"),
			ContextInfo: &waProto.ContextInfo{
				StanzaID:    proto.String("ABCD1234"),
				Participant: proto.String("27820001111@s.whatsapp.net"),
				QuotedMessage: &waProto.Message{
					Conversation: proto.String("Is the 25mm gland the right one?"),
				},
			},
		},
	}

	id, text, sender := extractQuotedContext(msg)

	if id != "ABCD1234" {
		t.Errorf("quotedID = %q, want %q", id, "ABCD1234")
	}
	if sender != "27820001111@s.whatsapp.net" {
		t.Errorf("quotedSender = %q, want %q", sender, "27820001111@s.whatsapp.net")
	}
	if text != "Is the 25mm gland the right one?" {
		t.Errorf("quotedText = %q, want the quoted conversation text", text)
	}
}

// A plain message (not a reply) must produce no quoted fields, so non-reply
// messages don't get cluttered with empty/noisy context.
func TestExtractQuotedContext_NotAReply(t *testing.T) {
	msg := &waProto.Message{Conversation: proto.String("just a normal message")}

	id, text, sender := extractQuotedContext(msg)

	if id != "" || text != "" || sender != "" {
		t.Errorf("non-reply should yield empty quoted fields, got id=%q text=%q sender=%q", id, text, sender)
	}
}

// A reply attached to an image (caption) carries contextInfo on the image message.
func TestExtractQuotedContext_ImageCaptionReply(t *testing.T) {
	msg := &waProto.Message{
		ImageMessage: &waProto.ImageMessage{
			Caption: proto.String("here's the photo you asked for"),
			ContextInfo: &waProto.ContextInfo{
				StanzaID:    proto.String("IMG999"),
				Participant: proto.String("27820002222@s.whatsapp.net"),
				QuotedMessage: &waProto.Message{
					Conversation: proto.String("can you send a picture?"),
				},
			},
		},
	}

	id, text, sender := extractQuotedContext(msg)

	if id != "IMG999" || sender != "27820002222@s.whatsapp.net" || text != "can you send a picture?" {
		t.Errorf("image-caption reply: got id=%q sender=%q text=%q", id, sender, text)
	}
}

// When replying TO an image that had a caption, the snippet should announce it's an
// image AND include the caption — so a reply to one of several product photos is
// unambiguous rather than reading like a plain text message.
func TestExtractQuotedContext_QuotedImageKeepsCaptionWithMarker(t *testing.T) {
	msg := &waProto.Message{
		ExtendedTextMessage: &waProto.ExtendedTextMessage{
			Text: proto.String("yes this one"),
			ContextInfo: &waProto.ContextInfo{
				StanzaID:    proto.String("X2"),
				Participant: proto.String("27820004444@s.whatsapp.net"),
				QuotedMessage: &waProto.Message{
					ImageMessage: &waProto.ImageMessage{Caption: proto.String("Option A - 25mm gland")},
				},
			},
		},
	}

	_, text, _ := extractQuotedContext(msg)

	if text != "[image] Option A - 25mm gland" {
		t.Errorf("quoted captioned image: text = %q, want %q", text, "[image] Option A - 25mm gland")
	}
}

// A reply to a media message with no caption should fall back to a type marker
// rather than an empty snippet.
func TestExtractQuotedContext_QuotedMediaFallsBackToMarker(t *testing.T) {
	msg := &waProto.Message{
		ExtendedTextMessage: &waProto.ExtendedTextMessage{
			Text: proto.String("got it"),
			ContextInfo: &waProto.ContextInfo{
				StanzaID:      proto.String("X1"),
				Participant:   proto.String("27820003333@s.whatsapp.net"),
				QuotedMessage: &waProto.Message{ImageMessage: &waProto.ImageMessage{}},
			},
		},
	}

	_, text, _ := extractQuotedContext(msg)

	if text != "[image]" {
		t.Errorf("quoted captionless image: text = %q, want %q", text, "[image]")
	}
}

// StoreMessage must persist the three quoted columns so the Python reader can surface them.
func TestStoreMessage_PersistsQuotedColumns(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "messages.db")
	store, err := newMessageStoreAt(dbPath)
	if err != nil {
		t.Fatalf("newMessageStoreAt: %v", err)
	}
	defer store.Close()

	// The messages table has a foreign key to chats, so the chat must exist first
	// (the live handler calls StoreChat before StoreMessage for the same reason).
	if err := store.StoreChat("chat@s.whatsapp.net", "Test Chat", time.Now()); err != nil {
		t.Fatalf("StoreChat: %v", err)
	}

	err = store.StoreMessage(
		"MSG1", "chat@s.whatsapp.net", "27820001111", "yes, this one is correct",
		time.Now(), false, "", "", "", nil, nil, nil, 0,
		"QUOTED1", "the original question", "27820009999@s.whatsapp.net",
	)
	if err != nil {
		t.Fatalf("StoreMessage: %v", err)
	}

	var qid, qtext, qsender string
	row := store.db.QueryRow("SELECT quoted_message_id, quoted_text, quoted_sender FROM messages WHERE id = ?", "MSG1")
	if err := row.Scan(&qid, &qtext, &qsender); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if qid != "QUOTED1" || qtext != "the original question" || qsender != "27820009999@s.whatsapp.net" {
		t.Errorf("stored quoted cols = (%q, %q, %q)", qid, qtext, qsender)
	}
}

// A live inbound message must persist the message body and the chat's
// last_message_time together (single transaction), so an external reader can
// never observe a chat whose last_message_time is newer than its newest stored
// message. This is the core fix for the message-storage divergence bug.
func TestStoreChatAndMessage_NoDivergence(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "messages.db")
	store, err := newMessageStoreAt(dbPath)
	if err != nil {
		t.Fatalf("newMessageStoreAt: %v", err)
	}
	defer store.Close()

	ts := time.Now().Truncate(time.Second)
	if err := store.StoreChatAndMessage(
		"chat@s.whatsapp.net", "Sender Name",
		"MSG1", "27820001111", "hello there", ts, false,
		"", "", "", nil, nil, nil, 0,
		"", "", "",
	); err != nil {
		t.Fatalf("StoreChatAndMessage: %v", err)
	}

	// The chat row must exist with the message's timestamp...
	var chatLMT time.Time
	if err := store.db.QueryRow("SELECT last_message_time FROM chats WHERE jid=?", "chat@s.whatsapp.net").Scan(&chatLMT); err != nil {
		t.Fatalf("chat row missing after atomic store: %v", err)
	}
	// ...and the message row must exist with that same timestamp. Read the typed
	// column directly (not MAX(), which returns an untyped string the driver can't
	// scan into time.Time).
	var msgTS time.Time
	if err := store.db.QueryRow("SELECT timestamp FROM messages WHERE chat_jid=? ORDER BY timestamp DESC LIMIT 1", "chat@s.whatsapp.net").Scan(&msgTS); err != nil {
		t.Fatalf("message row missing after atomic store: %v", err)
	}
	if chatLMT.After(msgTS) {
		t.Errorf("divergence: chat last_message_time %v is newer than newest stored message %v", chatLMT, msgTS)
	}
}

// A contentless message (no text, no media — e.g. a reaction or receipt) must
// NOT create a chat row or advance last_message_time, otherwise the chat would
// claim a message it never stored.
func TestStoreChatAndMessage_SkipsContentless(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "messages.db")
	store, err := newMessageStoreAt(dbPath)
	if err != nil {
		t.Fatalf("newMessageStoreAt: %v", err)
	}
	defer store.Close()

	if err := store.StoreChatAndMessage(
		"chat@s.whatsapp.net", "Sender Name",
		"MSG1", "27820001111", "", time.Now(), false,
		"", "", "", nil, nil, nil, 0,
		"", "", "",
	); err != nil {
		t.Fatalf("StoreChatAndMessage: %v", err)
	}

	var n int
	if err := store.db.QueryRow("SELECT COUNT(*) FROM chats WHERE jid=?", "chat@s.whatsapp.net").Scan(&n); err != nil {
		t.Fatalf("count chats: %v", err)
	}
	if n != 0 {
		t.Errorf("contentless message created a chat row (n=%d); expected none", n)
	}
}

// The atomic store must also persist quoted-reply columns, so a quoted reply
// arriving on the live path is fully recorded in one transaction.
func TestStoreChatAndMessage_PersistsQuotedColumns(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "messages.db")
	store, err := newMessageStoreAt(dbPath)
	if err != nil {
		t.Fatalf("newMessageStoreAt: %v", err)
	}
	defer store.Close()

	if err := store.StoreChatAndMessage(
		"chat@s.whatsapp.net", "Sender Name",
		"MSG1", "27820001111", "yes, this one", time.Now(), false,
		"", "", "", nil, nil, nil, 0,
		"QUOTED1", "the original question", "27820009999@s.whatsapp.net",
	); err != nil {
		t.Fatalf("StoreChatAndMessage: %v", err)
	}

	var qid, qtext, qsender string
	row := store.db.QueryRow("SELECT quoted_message_id, quoted_text, quoted_sender FROM messages WHERE id=?", "MSG1")
	if err := row.Scan(&qid, &qtext, &qsender); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if qid != "QUOTED1" || qtext != "the original question" || qsender != "27820009999@s.whatsapp.net" {
		t.Errorf("stored quoted cols = (%q, %q, %q)", qid, qtext, qsender)
	}
}

// A new message must advance a chat regardless of the text format its previous
// last_message_time was stored in. Older rows in the live DB use RFC3339 "T" format
// while new writes use SQLite's space-separated format; the upsert sets the new value
// unconditionally, so the chat always reflects its latest message (the MCP reader
// normalizes the mixed formats for ordering via datetime()). This guards against
// reintroducing a lexical comparison that would wrongly rank ' ' below 'T'.
func TestStoreChatAndMessage_AdvancesPastLegacyTFormatTimestamp(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "messages.db")
	store, err := newMessageStoreAt(dbPath)
	if err != nil {
		t.Fatalf("newMessageStoreAt: %v", err)
	}
	defer store.Close()

	// Seed a chat with a legacy "T"-format last_message_time (as older rows in the
	// live DB actually have).
	legacy := "2026-05-25T10:00:00.123456+08:00"
	if _, err := store.db.Exec(
		"INSERT INTO chats (jid, name, last_message_time) VALUES (?, ?, ?)",
		"chat@s.whatsapp.net", "Vendor", legacy,
	); err != nil {
		t.Fatalf("seed legacy chat: %v", err)
	}

	newer := time.Date(2026, 5, 25, 13, 0, 0, 0, time.FixedZone("WITA", 8*3600))
	if err := store.StoreChatAndMessage(
		"chat@s.whatsapp.net", "Vendor",
		"MSG1", "27820001111", "newer reply", newer, false,
		"", "", "", nil, nil, nil, 0, "", "", "",
	); err != nil {
		t.Fatalf("StoreChatAndMessage: %v", err)
	}

	var lmt time.Time
	if err := store.db.QueryRow("SELECT last_message_time FROM chats WHERE jid=?", "chat@s.whatsapp.net").Scan(&lmt); err != nil {
		t.Fatalf("read lmt: %v", err)
	}
	if !lmt.Equal(newer) {
		t.Errorf("last_message_time = %v, want %v (must advance past a legacy T-format timestamp)", lmt, newer)
	}
}

// Re-opening an existing DB must not fail: the additive migration tolerates
// columns that already exist (no wipe, no error).
func TestNewMessageStoreAt_MigrationIdempotent(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "messages.db")

	s1, err := newMessageStoreAt(dbPath)
	if err != nil {
		t.Fatalf("first open: %v", err)
	}
	s1.Close()

	s2, err := newMessageStoreAt(dbPath)
	if err != nil {
		t.Fatalf("second open (migration not idempotent): %v", err)
	}
	s2.Close()
}

// WP-H1: a 405 "client outdated" rejection must drop a NEEDS_BUMP flag telling the
// operator the exact remediation, so the silent reconnect loop is no longer silent.
func TestWriteClientOutdatedFlag_WritesFileWithBumpInstruction(t *testing.T) {
	base := t.TempDir()
	if err := os.MkdirAll(filepath.Join(base, "store"), 0755); err != nil {
		t.Fatalf("mkdir store: %v", err)
	}
	writeClientOutdatedFlag(base)
	b, err := os.ReadFile(filepath.Join(base, "store", "NEEDS_BUMP"))
	if err != nil {
		t.Fatalf("NEEDS_BUMP not written: %v", err)
	}
	if !strings.Contains(string(b), "go get -u go.mau.fi/whatsmeow") {
		t.Errorf("NEEDS_BUMP must tell the operator the exact bump command, got: %q", string(b))
	}
}

// WP-H1: a replaced stream (another process grabbed this session) must drop a
// STREAM_REPLACED flag warning about the duplicate process; the bridge must NOT reconnect.
func TestWriteStreamReplacedFlag_WritesDuplicateProcessWarning(t *testing.T) {
	base := t.TempDir()
	if err := os.MkdirAll(filepath.Join(base, "store"), 0755); err != nil {
		t.Fatalf("mkdir store: %v", err)
	}
	writeStreamReplacedFlag(base)
	b, err := os.ReadFile(filepath.Join(base, "store", "STREAM_REPLACED"))
	if err != nil {
		t.Fatalf("STREAM_REPLACED not written: %v", err)
	}
	if !strings.Contains(string(b), "another process") {
		t.Errorf("STREAM_REPLACED must warn about a duplicate process, got: %q", string(b))
	}
}

// A single keepalive timeout is an early warning, not yet actionable -- we wait for
// a 2nd consecutive timeout before forcing a reconnect, to avoid reacting to a
// one-off blip (whatsmeow pings every 20-30s; one slow ping is normal).
func TestShouldForceReconnectOnKeepAlive_FiresOnSecond(t *testing.T) {
	if shouldForceReconnectOnKeepAlive(1) {
		t.Errorf("1st consecutive timeout should NOT force a reconnect (early warning only)")
	}
	if !shouldForceReconnectOnKeepAlive(2) {
		t.Errorf("2nd consecutive timeout SHOULD force a reconnect")
	}
	if !shouldForceReconnectOnKeepAlive(3) {
		t.Errorf("3rd+ consecutive timeout should still force a reconnect (keep nudging a long stall)")
	}
	if shouldForceReconnectOnKeepAlive(0) {
		t.Errorf("zero timeouts must never force a reconnect")
	}
}

// The bridge tracks its OWN consecutive-timeout counter so it can reset on either
// a KeepAliveRestored or a Connected event. onTimeout increments; onHealthy resets.
func TestKeepAliveTracker_CounterAndReset(t *testing.T) {
	var k keepAliveTracker

	if k.onTimeout() { // 1st
		t.Fatalf("after 1 timeout, must not force reconnect")
	}
	if !k.onTimeout() { // 2nd -> fire
		t.Fatalf("after 2 consecutive timeouts, must force reconnect")
	}
	if !k.onTimeout() { // 3rd, still down -> keep firing
		t.Fatalf("3rd consecutive timeout should still force reconnect")
	}

	k.onHealthy() // KeepAliveRestored or Connected resets the streak
	if k.count != 0 {
		t.Fatalf("onHealthy must reset count to 0, got %d", k.count)
	}
	if k.onTimeout() { // back to 1 -> must not fire immediately after a reset
		t.Fatalf("first timeout after a reset must not force reconnect")
	}
}

// WP-H4: an empty (0-byte) download body must be a FAILURE, not a saved success.
func TestValidateDownloadedMedia_RejectsEmpty(t *testing.T) {
	if err := validateDownloadedMedia(nil); err == nil {
		t.Errorf("nil media data should be rejected, got nil error")
	}
	if err := validateDownloadedMedia([]byte{}); err == nil {
		t.Errorf("0-byte media data should be rejected, got nil error")
	}
	if err := validateDownloadedMedia([]byte{0x01}); err != nil {
		t.Errorf("1-byte media data should pass, got %v", err)
	}
}

// WP-H4: the durable direct_path column (whatsmeow's media-retry returns a fresh DirectPath).
func TestNewMessageStoreAt_HasDirectPathColumn(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "messages.db")
	store, err := newMessageStoreAt(dbPath)
	if err != nil {
		t.Fatalf("newMessageStoreAt: %v", err)
	}
	defer store.Close()
	rows, err := store.db.Query("PRAGMA table_info(messages)")
	if err != nil {
		t.Fatalf("table_info: %v", err)
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt interface{}
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			t.Fatalf("scan: %v", err)
		}
		if name == "direct_path" {
			found = true
		}
	}
	if !found {
		t.Errorf("messages table missing direct_path column")
	}
}

// WP-H6: senderJID must return the FULL sender JID (user@server), not the bare User part,
// so the MCP reader (whatsapp.py get_sender_name) and the agent's InboundMessage.sender can
// branch on the '@lid' vs '@s.whatsapp.net' form for LID/PN resolution.
func TestSenderJID_KeepsFullLIDForm(t *testing.T) {
	j := types.JID{User: "215680423059643", Server: types.HiddenUserServer} // "@lid"
	if got := senderJID(j); got != "215680423059643@lid" {
		t.Errorf("senderJID(@lid) = %q, want %q", got, "215680423059643@lid")
	}
}

func TestSenderJID_KeepsFullPhoneForm(t *testing.T) {
	j := types.JID{User: "27820001111", Server: types.DefaultUserServer} // "@s.whatsapp.net"
	if got := senderJID(j); got != "27820001111@s.whatsapp.net" {
		t.Errorf("senderJID(@s.whatsapp.net) = %q, want %q", got, "27820001111@s.whatsapp.net")
	}
}

// WP-H5: postAlertWebhook must POST a JSON alert body to the configured URL.
func TestPostAlertWebhook_PostsJSON(t *testing.T) {
	var gotBody []byte
	var gotCT string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotCT = r.Header.Get("Content-Type")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(200)
	}))
	defer srv.Close()

	err := postAlertWebhook(srv.Client(), srv.URL, alertPayload{Title: "WA Bridge", Message: "temp ban", Severity: "critical"})
	if err != nil {
		t.Fatalf("postAlertWebhook: %v", err)
	}
	if gotCT != "application/json" {
		t.Errorf("content-type = %q, want application/json", gotCT)
	}
	var m map[string]interface{}
	if err := json.Unmarshal(gotBody, &m); err != nil {
		t.Fatalf("body not JSON: %v (%s)", err, gotBody)
	}
	if m["title"] != "WA Bridge" || m["message"] != "temp ban" || m["severity"] != "critical" {
		t.Errorf("payload fields = %+v", m)
	}
	if m["ts"] == nil || m["ts"] == "" {
		t.Errorf("missing ts in %+v", m)
	}
}

// An empty URL must be a no-op (no panic, no error) so an unconfigured webhook is silently skipped.
func TestPostAlertWebhook_EmptyURLNoop(t *testing.T) {
	if err := postAlertWebhook(http.DefaultClient, "", alertPayload{Title: "x", Message: "y"}); err != nil {
		t.Errorf("empty URL should be a no-op, got %v", err)
	}
}

// WP-H5 banGate: a fresh gate must allow reconnects.
func TestBanGate_AllowsByDefault(t *testing.T) {
	g := &banGate{}
	if !g.allowReconnect(time.Now()) {
		t.Error("fresh gate should allow reconnect")
	}
}

func TestBanGate_BlocksDuringBan(t *testing.T) {
	g := &banGate{}
	now := time.Date(2026, 6, 16, 12, 0, 0, 0, time.UTC)
	g.arm(now, 30*time.Minute, "104: too many same message")
	if g.allowReconnect(now.Add(5 * time.Minute)) {
		t.Error("reconnect must be blocked 5min into a 30min ban")
	}
	if g.allowReconnect(now.Add(29 * time.Minute)) {
		t.Error("reconnect must be blocked at 29min of a 30min ban")
	}
}

func TestBanGate_AllowsAfterExpiry(t *testing.T) {
	g := &banGate{}
	now := time.Date(2026, 6, 16, 12, 0, 0, 0, time.UTC)
	g.arm(now, 30*time.Minute, "104")
	if !g.allowReconnect(now.Add(31 * time.Minute)) {
		t.Error("reconnect must be allowed after the ban window elapses")
	}
}

func TestBanGate_ZeroExpireUsesDefault(t *testing.T) {
	g := &banGate{}
	now := time.Date(2026, 6, 16, 12, 0, 0, 0, time.UTC)
	g.arm(now, 0, "unknown")
	if g.allowReconnect(now.Add(10 * time.Minute)) {
		t.Error("zero-Expire ban must apply the conservative default window, not allow immediately")
	}
	if !g.allowReconnect(now.Add(61 * time.Minute)) {
		t.Error("after the 1h default window the gate should clear")
	}
}

func TestBanGate_ActiveAndUntilReported(t *testing.T) {
	g := &banGate{}
	now := time.Date(2026, 6, 16, 12, 0, 0, 0, time.UTC)
	g.arm(now, 15*time.Minute, "103")
	if !g.active(now.Add(time.Minute)) {
		t.Error("gate should report active during the window")
	}
	if !g.until().Equal(now.Add(15 * time.Minute)) {
		t.Errorf("until() = %v, want %v", g.until(), now.Add(15*time.Minute))
	}
}
