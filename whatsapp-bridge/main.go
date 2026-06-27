package main

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/mdp/qrterminal"

	"bytes"
	"os/exec"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	waCompanionReg "go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// Message represents a chat message for our client
// bridgeVersion identifies this bridge binary build. It is exposed via /api/health
// so the MCP reader (and an agent) can confirm the live bridge is the updated build.
// Keep in sync with MCP_SERVER_VERSION in whatsapp.py.
const bridgeVersion = "1.2.0-message-ordering"

type Message struct {
	Time      time.Time
	Sender    string
	Content   string
	IsFromMe  bool
	MediaType string
	Filename  string
}

// Database handler for storing message history
type MessageStore struct {
	db *sql.DB
}

// Initialize message store
func NewMessageStore() (*MessageStore, error) {
	// Use absolute path based on the binary's location so it works from any working directory
	execPath, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("failed to get executable path: %v", err)
	}
	dbPath := filepath.Join(filepath.Dir(execPath), "store", "messages.db")
	fmt.Printf("Messages DB path: %s\n", dbPath)
	return newMessageStoreAt(dbPath)
}

// newMessageStoreAt opens (and migrates) the messages database at the given path.
// Split out from NewMessageStore so tests can target a temporary database instead
// of the live store next to the binary.
func newMessageStoreAt(dbPath string) (*MessageStore, error) {
	// Create directory for database if it doesn't exist
	if err := os.MkdirAll(filepath.Dir(dbPath), 0755); err != nil {
		return nil, fmt.Errorf("failed to create store directory: %v", err)
	}

	// Open SQLite database for messages
	// WAL mode ensures writes survive process crashes; synchronous=NORMAL is safe with WAL
	db, err := sql.Open("sqlite3", fmt.Sprintf("file:%s?_foreign_keys=on&_journal_mode=WAL&_synchronous=NORMAL&_busy_timeout=5000", dbPath))
	if err != nil {
		return nil, fmt.Errorf("failed to open message database: %v", err)
	}

	// Verify WAL mode is active (the pragma must be executed, not just set in DSN on all drivers)
	var journalMode string
	if err := db.QueryRow("PRAGMA journal_mode=WAL").Scan(&journalMode); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to set WAL mode: %v", err)
	}
	fmt.Printf("SQLite journal mode: %s\n", journalMode)

	// Create tables if they don't exist
	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS chats (
			jid TEXT PRIMARY KEY,
			name TEXT,
			last_message_time TIMESTAMP
		);

		CREATE TABLE IF NOT EXISTS messages (
			id TEXT,
			chat_jid TEXT,
			sender TEXT,
			content TEXT,
			timestamp TIMESTAMP,
			is_from_me BOOLEAN,
			media_type TEXT,
			filename TEXT,
			url TEXT,
			media_key BLOB,
			file_sha256 BLOB,
			file_enc_sha256 BLOB,
			file_length INTEGER,
			PRIMARY KEY (id, chat_jid),
			FOREIGN KEY (chat_jid) REFERENCES chats(jid)
		);
	`)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to create tables: %v", err)
	}

	// Additive migration: quoted/reply-context columns. Older databases created before
	// this feature won't have them, so add them on startup. ALTER TABLE ADD COLUMN is
	// idempotent here because we tolerate the "duplicate column name" error on re-runs.
	for _, stmt := range []string{
		`ALTER TABLE messages ADD COLUMN quoted_message_id TEXT`,
		`ALTER TABLE messages ADD COLUMN quoted_text TEXT`,
		`ALTER TABLE messages ADD COLUMN quoted_sender TEXT`,
		`ALTER TABLE messages ADD COLUMN direct_path TEXT`,
	} {
		if _, err := db.Exec(stmt); err != nil && !strings.Contains(err.Error(), "duplicate column name") {
			db.Close()
			return nil, fmt.Errorf("failed to migrate quoted-context columns: %v", err)
		}
	}

	return &MessageStore{db: db}, nil
}

// Close the database connection
func (store *MessageStore) Close() error {
	return store.db.Close()
}

// Store a chat in the database
func (store *MessageStore) StoreChat(jid, name string, lastMessageTime time.Time) error {
	_, err := store.db.Exec(
		"INSERT OR REPLACE INTO chats (jid, name, last_message_time) VALUES (?, ?, ?)",
		jid, name, lastMessageTime,
	)
	return err
}

// Store a message in the database
func (store *MessageStore) StoreMessage(id, chatJID, sender, content string, timestamp time.Time, isFromMe bool,
	mediaType, filename, url string, mediaKey, fileSHA256, fileEncSHA256 []byte, fileLength uint64,
	quotedID, quotedText, quotedSender string) error {
	// Only store if there's actual content or media
	if content == "" && mediaType == "" {
		return nil
	}

	_, err := store.db.Exec(
		`INSERT OR REPLACE INTO messages
		(id, chat_jid, sender, content, timestamp, is_from_me, media_type, filename, url, media_key, file_sha256, file_enc_sha256, file_length, quoted_message_id, quoted_text, quoted_sender)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		id, chatJID, sender, content, timestamp, isFromMe, mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength, quotedID, quotedText, quotedSender,
	)
	return err
}

// StoreChatAndMessage atomically upserts the chat's last_message_time and inserts
// the message body in a SINGLE transaction. This is the fix for the storage-lag /
// divergence bug: writing both in one transaction means they become visible to an
// external reader at the same instant (on COMMIT), so a reader can never observe a
// chat whose last_message_time is newer than its newest stored message. If the
// message insert fails, the chat update rolls back too — no permanent divergence.
//
// The chat is upserted before the message inside the transaction to satisfy the
// messages→chats foreign key, but because nothing commits until the end, ordering
// inside the transaction is invisible to other connections.
func (store *MessageStore) StoreChatAndMessage(
	chatJID, chatName string,
	id, sender, content string, timestamp time.Time, isFromMe bool,
	mediaType, filename, url string, mediaKey, fileSHA256, fileEncSHA256 []byte, fileLength uint64,
	quotedID, quotedText, quotedSender string,
) error {
	// Contentless messages (reactions, receipts, protocol messages) are not stored,
	// and must not create a chat row or advance last_message_time — doing so is what
	// produced chats whose last_message_time had no corresponding message.
	if content == "" && mediaType == "" {
		return nil
	}

	tx, err := store.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback() // no-op once Commit succeeds; cleans up on any error path

	// Upsert the chat: set last_message_time to this message's timestamp, preserving any
	// name already resolved by the async name-updater (don't clobber it back to the raw
	// sender). On a brand-new chat, seed the name with the fallback.
	//
	// We do NOT compare timestamps here. last_message_time is always set to a message we
	// store in this same transaction, so it can never point at a message that doesn't
	// exist. Chronological ordering across the DB's mixed timestamp text formats (space-
	// vs 'T'-separated) is handled where it belongs — the MCP reader wraps every
	// comparison/ORDER BY in datetime(); see whatsapp.py.
	if _, err := tx.Exec(
		`INSERT INTO chats (jid, name, last_message_time) VALUES (?, ?, ?)
		 ON CONFLICT(jid) DO UPDATE SET last_message_time = excluded.last_message_time`,
		chatJID, chatName, timestamp,
	); err != nil {
		return err
	}

	if _, err := tx.Exec(
		`INSERT OR REPLACE INTO messages
		(id, chat_jid, sender, content, timestamp, is_from_me, media_type, filename, url, media_key, file_sha256, file_enc_sha256, file_length, quoted_message_id, quoted_text, quoted_sender)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		id, chatJID, sender, content, timestamp, isFromMe, mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength, quotedID, quotedText, quotedSender,
	); err != nil {
		return err
	}

	return tx.Commit()
}

// UpdateChatName updates only the chat's display name, leaving last_message_time
// untouched. Used by the async name-resolver after a message is already stored, so
// resolving the name can never move last_message_time (and thus can never create or
// re-introduce divergence).
func (store *MessageStore) UpdateChatName(jid, name string) error {
	_, err := store.db.Exec("UPDATE chats SET name = ? WHERE jid = ?", name, jid)
	return err
}

// UpdateChatLastMessageTime sets a chat's last_message_time to the timestamp of a
// message we actually stored. Used after a history-sync batch so the chat never
// claims a last_message_time newer than its newest stored message (history sync
// otherwise set it from the conversation's latest message even when that message was
// a non-text/non-media type that got skipped).
func (store *MessageStore) UpdateChatLastMessageTime(jid string, t time.Time) error {
	_, err := store.db.Exec("UPDATE chats SET last_message_time = ? WHERE jid = ?", t, jid)
	return err
}

// Get messages from a chat
func (store *MessageStore) GetMessages(chatJID string, limit int) ([]Message, error) {
	rows, err := store.db.Query(
		"SELECT sender, content, timestamp, is_from_me, media_type, filename FROM messages WHERE chat_jid = ? ORDER BY timestamp DESC LIMIT ?",
		chatJID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var messages []Message
	for rows.Next() {
		var msg Message
		var timestamp time.Time
		err := rows.Scan(&msg.Sender, &msg.Content, &timestamp, &msg.IsFromMe, &msg.MediaType, &msg.Filename)
		if err != nil {
			return nil, err
		}
		msg.Time = timestamp
		messages = append(messages, msg)
	}

	return messages, nil
}

// Get all chats
func (store *MessageStore) GetChats() (map[string]time.Time, error) {
	rows, err := store.db.Query("SELECT jid, last_message_time FROM chats ORDER BY last_message_time DESC")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	chats := make(map[string]time.Time)
	for rows.Next() {
		var jid string
		var lastMessageTime time.Time
		err := rows.Scan(&jid, &lastMessageTime)
		if err != nil {
			return nil, err
		}
		chats[jid] = lastMessageTime
	}

	return chats, nil
}

// Extract text content from a message
func extractTextContent(msg *waProto.Message) string {
	if msg == nil {
		return ""
	}

	// Try to get text content
	if text := msg.GetConversation(); text != "" {
		return text
	} else if extendedText := msg.GetExtendedTextMessage(); extendedText != nil {
		return extendedText.GetText()
	}

	// For now, we're ignoring non-text messages
	return ""
}

// extractQuotedContext pulls the quoted/reply reference from a message's contextInfo,
// if present. WhatsApp attaches a ContextInfo block to reply messages identifying the
// message being replied to. Returns the quoted message's stanza ID, a short text
// snippet of the quoted message, and the JID of whoever sent the quoted message.
// All three are empty when the message is not a reply.
func extractQuotedContext(msg *waProto.Message) (quotedID, quotedText, quotedSender string) {
	if msg == nil {
		return "", "", ""
	}
	ci := messageContextInfo(msg)
	if ci == nil || ci.GetStanzaID() == "" {
		return "", "", ""
	}
	return ci.GetStanzaID(), quotedSnippet(ci.GetQuotedMessage()), ci.GetParticipant()
}

// messageContextInfo returns the ContextInfo from whichever sub-message carries it.
// ContextInfo lives on the specific message type (extended text, image caption, etc.),
// not on the top-level Message, so we check the common reply-bearing types.
func messageContextInfo(msg *waProto.Message) *waProto.ContextInfo {
	switch {
	case msg.GetExtendedTextMessage() != nil:
		return msg.GetExtendedTextMessage().GetContextInfo()
	case msg.GetImageMessage() != nil:
		return msg.GetImageMessage().GetContextInfo()
	case msg.GetVideoMessage() != nil:
		return msg.GetVideoMessage().GetContextInfo()
	case msg.GetDocumentMessage() != nil:
		return msg.GetDocumentMessage().GetContextInfo()
	case msg.GetAudioMessage() != nil:
		return msg.GetAudioMessage().GetContextInfo()
	case msg.GetStickerMessage() != nil:
		return msg.GetStickerMessage().GetContextInfo()
	}
	return nil
}

// quotedSnippet returns a short, bounded text representation of a quoted message so
// the reader can tell what a reply refers to. Falls back to captions or a type marker
// for media so a reply to a photo still reads sensibly.
func quotedSnippet(quoted *waProto.Message) string {
	if quoted == nil {
		return ""
	}
	text := extractTextContent(quoted)
	if text == "" {
		switch {
		case quoted.GetImageMessage() != nil:
			text = mediaMarker("[image]", quoted.GetImageMessage().GetCaption())
		case quoted.GetVideoMessage() != nil:
			text = mediaMarker("[video]", quoted.GetVideoMessage().GetCaption())
		case quoted.GetDocumentMessage() != nil:
			text = mediaMarker("[document]", firstNonEmpty(quoted.GetDocumentMessage().GetCaption(), quoted.GetDocumentMessage().GetFileName()))
		case quoted.GetAudioMessage() != nil:
			text = "[audio]"
		case quoted.GetStickerMessage() != nil:
			text = "[sticker]"
		}
	}

	// Bound the stored snippet so a long quoted message doesn't bloat the row.
	const maxQuotedLen = 200
	if r := []rune(text); len(r) > maxQuotedLen {
		text = string(r[:maxQuotedLen]) + "…"
	}
	return text
}

// firstNonEmpty returns the first non-empty string from the arguments, or "".
func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// mediaMarker labels a quoted media message so it's recognisable as e.g. an image,
// keeping the caption when there is one (e.g. "[image] Option A") and just the marker
// when there isn't (e.g. "[image]").
func mediaMarker(label, caption string) string {
	if caption == "" {
		return label
	}
	return label + " " + caption
}

// SendMessageResponse represents the response for the send message API
type SendMessageResponse struct {
	Success bool   `json:"success"`
	Message string `json:"message"`
}

// SendMessageRequest represents the request body for the send message API
type SendMessageRequest struct {
	Recipient string `json:"recipient"`
	Message   string `json:"message"`
	MediaPath string `json:"media_path,omitempty"`
}

// PresenceRequest represents the request body for the chat-presence (typing indicator) API.
// State is "composing" (shows "typing..." to the recipient) or "paused".
type PresenceRequest struct {
	Recipient string `json:"recipient"`
	State     string `json:"state"`
}

// sendChatPresence fires the WhatsApp chat-presence ("typing..."/"paused") indicator to a chat.
// The account must broadcast availability for the indicator to render, so we send Presence
// Available first (best-effort). Used by the agent to show "typing..." while it builds a reply.
func sendChatPresence(client *whatsmeow.Client, recipient string, state string) (bool, string) {
	if !client.IsConnected() {
		return false, "Not connected to WhatsApp"
	}

	var recipientJID types.JID
	var err error
	if strings.Contains(recipient, "@") {
		recipientJID, err = types.ParseJID(recipient)
		if err != nil {
			return false, fmt.Sprintf("Error parsing JID: %v", err)
		}
	} else {
		recipientJID = types.JID{User: recipient, Server: "s.whatsapp.net"}
	}

	chatState := types.ChatPresenceComposing
	if state == "paused" {
		chatState = types.ChatPresencePaused
	}

	// Chat presence only renders if the account is broadcasting availability. Best-effort: an
	// Available error must not block the typing call.
	_ = client.SendPresence(context.Background(), types.PresenceAvailable)
	if err := client.SendChatPresence(context.Background(), recipientJID, chatState, types.ChatPresenceMediaText); err != nil {
		return false, fmt.Sprintf("Error sending chat presence: %v", err)
	}
	return true, fmt.Sprintf("presence %s sent to %s", chatState, recipientJID.String())
}

// Function to send a WhatsApp message
func sendWhatsAppMessage(client *whatsmeow.Client, recipient string, message string, mediaPath string) (bool, string) {
	if !client.IsConnected() {
		return false, "Not connected to WhatsApp"
	}

	// Create JID for recipient
	var recipientJID types.JID
	var err error

	// Check if recipient is a JID
	isJID := strings.Contains(recipient, "@")

	if isJID {
		// Parse the JID string
		recipientJID, err = types.ParseJID(recipient)
		if err != nil {
			return false, fmt.Sprintf("Error parsing JID: %v", err)
		}
	} else {
		// Create JID from phone number
		recipientJID = types.JID{
			User:   recipient,
			Server: "s.whatsapp.net", // For personal chats
		}
	}

	msg := &waProto.Message{}

	// Check if we have media to send
	if mediaPath != "" {
		// Read media file
		mediaData, err := os.ReadFile(mediaPath)
		if err != nil {
			return false, fmt.Sprintf("Error reading media file: %v", err)
		}

		// Determine media type and mime type based on file extension
		fileExt := strings.ToLower(mediaPath[strings.LastIndex(mediaPath, ".")+1:])
		var mediaType whatsmeow.MediaType
		var mimeType string

		// Handle different media types
		switch fileExt {
		// Image types
		case "jpg", "jpeg":
			mediaType = whatsmeow.MediaImage
			mimeType = "image/jpeg"
		case "png":
			mediaType = whatsmeow.MediaImage
			mimeType = "image/png"
		case "gif":
			mediaType = whatsmeow.MediaImage
			mimeType = "image/gif"
		case "webp":
			mediaType = whatsmeow.MediaImage
			mimeType = "image/webp"

		// Audio types
		case "ogg":
			mediaType = whatsmeow.MediaAudio
			mimeType = "audio/ogg; codecs=opus"

		// Video types
		case "mp4":
			mediaType = whatsmeow.MediaVideo
			mimeType = "video/mp4"
		case "avi":
			mediaType = whatsmeow.MediaVideo
			mimeType = "video/avi"
		case "mov":
			mediaType = whatsmeow.MediaVideo
			mimeType = "video/quicktime"

		// Document types (for any other file type)
		default:
			mediaType = whatsmeow.MediaDocument
			mimeType = "application/octet-stream"
		}

		// Upload media to WhatsApp servers
		resp, err := client.Upload(context.Background(), mediaData, mediaType)
		if err != nil {
			return false, fmt.Sprintf("Error uploading media: %v", err)
		}

		fmt.Println("Media uploaded", resp)

		// Create the appropriate message type based on media type
		switch mediaType {
		case whatsmeow.MediaImage:
			msg.ImageMessage = &waProto.ImageMessage{
				Caption:       proto.String(message),
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
			}
		case whatsmeow.MediaAudio:
			// Handle ogg audio files
			var seconds uint32 = 30 // Default fallback
			var waveform []byte = nil

			// Try to analyze the ogg file
			if strings.Contains(mimeType, "ogg") {
				analyzedSeconds, analyzedWaveform, err := analyzeOggOpus(mediaData)
				if err == nil {
					seconds = analyzedSeconds
					waveform = analyzedWaveform
				} else {
					return false, fmt.Sprintf("Failed to analyze Ogg Opus file: %v", err)
				}
			} else {
				fmt.Printf("Not an Ogg Opus file: %s\n", mimeType)
			}

			msg.AudioMessage = &waProto.AudioMessage{
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
				Seconds:       proto.Uint32(seconds),
				PTT:           proto.Bool(true),
				Waveform:      waveform,
			}
		case whatsmeow.MediaVideo:
			msg.VideoMessage = &waProto.VideoMessage{
				Caption:       proto.String(message),
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
			}
		case whatsmeow.MediaDocument:
			msg.DocumentMessage = &waProto.DocumentMessage{
				Title:         proto.String(mediaPath[strings.LastIndex(mediaPath, "/")+1:]),
				Caption:       proto.String(message),
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
			}
		}
	} else {
		msg.Conversation = proto.String(message)
	}

	// Send message
	_, err = client.SendMessage(context.Background(), recipientJID, msg)

	if err != nil {
		return false, fmt.Sprintf("Error sending message: %v", err)
	}

	return true, fmt.Sprintf("Message sent to %s", recipient)
}

// Extract media info from a message
func extractMediaInfo(msg *waProto.Message) (mediaType string, filename string, url string, mediaKey []byte, fileSHA256 []byte, fileEncSHA256 []byte, fileLength uint64) {
	if msg == nil {
		return "", "", "", nil, nil, nil, 0
	}

	// Check for image message
	if img := msg.GetImageMessage(); img != nil {
		return "image", "image_" + time.Now().Format("20060102_150405") + ".jpg",
			img.GetURL(), img.GetMediaKey(), img.GetFileSHA256(), img.GetFileEncSHA256(), img.GetFileLength()
	}

	// Check for video message
	if vid := msg.GetVideoMessage(); vid != nil {
		return "video", "video_" + time.Now().Format("20060102_150405") + ".mp4",
			vid.GetURL(), vid.GetMediaKey(), vid.GetFileSHA256(), vid.GetFileEncSHA256(), vid.GetFileLength()
	}

	// Check for audio message
	if aud := msg.GetAudioMessage(); aud != nil {
		return "audio", "audio_" + time.Now().Format("20060102_150405") + ".ogg",
			aud.GetURL(), aud.GetMediaKey(), aud.GetFileSHA256(), aud.GetFileEncSHA256(), aud.GetFileLength()
	}

	// Check for document message
	if doc := msg.GetDocumentMessage(); doc != nil {
		filename := doc.GetFileName()
		if filename == "" {
			filename = "document_" + time.Now().Format("20060102_150405")
		}
		return "document", filename,
			doc.GetURL(), doc.GetMediaKey(), doc.GetFileSHA256(), doc.GetFileEncSHA256(), doc.GetFileLength()
	}

	return "", "", "", nil, nil, nil, 0
}

// senderJID returns the full sender JID string (user@server, e.g. "...@lid" or
// "...@s.whatsapp.net"). We deliberately keep the SERVER part: the MCP reader
// (whatsapp.py:get_sender_name) and the agent's InboundMessage.sender branch on the
// '@lid' vs '@s.whatsapp.net' form to drive LID->phone resolution, and a bare User part
// defeats both branches. types.JID.String() renders user@server; an empty JID renders "".
func senderJID(j types.JID) string {
	if j.IsEmpty() {
		return ""
	}
	return j.String()
}

// Handle regular incoming messages with media support
func handleMessage(client *whatsmeow.Client, messageStore *MessageStore, msg *events.Message, logger waLog.Logger) {
	chatJID := msg.Info.Chat.String()
	sender := senderJID(msg.Info.Sender)

	// Extract text content and media info FIRST — these are pure data extraction, cannot fail
	content := extractTextContent(msg.Message)
	mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength := extractMediaInfo(msg.Message)
	quotedID, quotedText, quotedSender := extractQuotedContext(msg.Message)

	// Skip if there's no content and no media
	if content == "" && mediaType == "" {
		return
	}

	// CRITICAL: Persist the chat metadata and the message body in ONE transaction so
	// they become visible to the external MCP reader at the same instant (on COMMIT).
	// Writing them separately (chat first, as before) let a reader observe a chat whose
	// last_message_time was newer than its newest stored message; one transaction makes
	// that impossible, and if the message insert fails the chat update rolls back too.
	// The fallback name `sender` is upgraded later by the async resolver below, which
	// touches only the name and never last_message_time.
	fmt.Printf("[DEBUG] StoreChatAndMessage: id=%s chat=%s sender=%s content_len=%d isFromMe=%v\n",
		msg.Info.ID, chatJID, sender, len(content), msg.Info.IsFromMe)

	err := messageStore.StoreChatAndMessage(
		chatJID,
		sender,
		msg.Info.ID,
		sender,
		content,
		msg.Info.Timestamp,
		msg.Info.IsFromMe,
		mediaType,
		filename,
		url,
		mediaKey,
		fileSHA256,
		fileEncSHA256,
		fileLength,
		quotedID,
		quotedText,
		quotedSender,
	)

	if err != nil {
		fmt.Printf("[DEBUG] StoreChatAndMessage FAILED: %v\n", err)
		logger.Warnf("Failed to store message: %v", err)
	} else {
		fmt.Printf("[DEBUG] StoreChatAndMessage SUCCESS\n")
		// Immediately checkpoint WAL so the Python MCP reader sees this message
		messageStore.db.Exec("PRAGMA wal_checkpoint(PASSIVE)")
	}

	// Log message reception
	timestamp := msg.Info.Timestamp.Format("2006-01-02 15:04:05")
	direction := "←"
	if msg.Info.IsFromMe {
		direction = "→"
	}
	if mediaType != "" {
		fmt.Printf("[%s] %s %s: [%s: %s] %s\n", timestamp, direction, sender, mediaType, filename, content)
	} else if content != "" {
		fmt.Printf("[%s] %s %s: %s\n", timestamp, direction, sender, content)
	}

	// NOW do the potentially-failing chat name lookup and update the chat row.
	// This involves network calls (GetGroupInfo, GetContact) that can fail if websocket drops.
	// The message is already safely persisted above, so a failure here is non-critical.
	go func() {
		defer func() {
			if r := recover(); r != nil {
				logger.Warnf("Recovered from panic in chat name update: %v", r)
			}
		}()
		name := GetChatName(client, messageStore, msg.Info.Chat, chatJID, nil, sender, logger)
		if name != "" && name != sender {
			// Update only the name — last_message_time was already set atomically with
			// the message above, and must not be moved by name resolution.
			_ = messageStore.UpdateChatName(chatJID, name)
		}
	}()
}

// DownloadMediaRequest represents the request body for the download media API
type DownloadMediaRequest struct {
	MessageID string `json:"message_id"`
	ChatJID   string `json:"chat_jid"`
}

// DownloadMediaResponse represents the response for the download media API
type DownloadMediaResponse struct {
	Success  bool   `json:"success"`
	Message  string `json:"message"`
	Filename string `json:"filename,omitempty"`
	Path     string `json:"path,omitempty"`
}

// Store additional media info in the database
func (store *MessageStore) StoreMediaInfo(id, chatJID, url string, mediaKey, fileSHA256, fileEncSHA256 []byte, fileLength uint64) error {
	_, err := store.db.Exec(
		"UPDATE messages SET url = ?, media_key = ?, file_sha256 = ?, file_enc_sha256 = ?, file_length = ? WHERE id = ? AND chat_jid = ?",
		url, mediaKey, fileSHA256, fileEncSHA256, fileLength, id, chatJID,
	)
	return err
}

// Get media info from the database
func (store *MessageStore) GetMediaInfo(id, chatJID string) (string, string, string, []byte, []byte, []byte, uint64, error) {
	var mediaType, filename, url string
	var mediaKey, fileSHA256, fileEncSHA256 []byte
	var fileLength uint64

	err := store.db.QueryRow(
		"SELECT media_type, filename, url, media_key, file_sha256, file_enc_sha256, file_length FROM messages WHERE id = ? AND chat_jid = ?",
		id, chatJID,
	).Scan(&mediaType, &filename, &url, &mediaKey, &fileSHA256, &fileEncSHA256, &fileLength)

	return mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength, err
}

// MediaDownloader implements the whatsmeow.DownloadableMessage interface
type MediaDownloader struct {
	URL           string
	DirectPath    string
	MediaKey      []byte
	FileLength    uint64
	FileSHA256    []byte
	FileEncSHA256 []byte
	MediaType     whatsmeow.MediaType
}

// GetDirectPath implements the DownloadableMessage interface
func (d *MediaDownloader) GetDirectPath() string {
	return d.DirectPath
}

// GetURL implements the DownloadableMessage interface
func (d *MediaDownloader) GetURL() string {
	return d.URL
}

// GetMediaKey implements the DownloadableMessage interface
func (d *MediaDownloader) GetMediaKey() []byte {
	return d.MediaKey
}

// GetFileLength implements the DownloadableMessage interface
func (d *MediaDownloader) GetFileLength() uint64 {
	return d.FileLength
}

// GetFileSHA256 implements the DownloadableMessage interface
func (d *MediaDownloader) GetFileSHA256() []byte {
	return d.FileSHA256
}

// GetFileEncSHA256 implements the DownloadableMessage interface
func (d *MediaDownloader) GetFileEncSHA256() []byte {
	return d.FileEncSHA256
}

// GetMediaType implements the DownloadableMessage interface
func (d *MediaDownloader) GetMediaType() whatsmeow.MediaType {
	return d.MediaType
}

// validateDownloadedMedia rejects a zero-length body. WhatsApp's CDN can answer a
// download with HTTP 200 and an empty payload (expired/half-evicted media); whatsmeow
// returns that as a successful (nil-error) download of 0 bytes. Saving it would record a
// corrupt empty attachment as a success, so the agent "receives" a blank image/PDF.
func validateDownloadedMedia(data []byte) error {
	if len(data) == 0 {
		return fmt.Errorf("downloaded media is empty (0 bytes)")
	}
	return nil
}

// Function to download media from a message
func downloadMedia(client *whatsmeow.Client, messageStore *MessageStore, messageID, chatJID string) (bool, string, string, string, error) {
	// Query the database for the message
	var mediaType, filename, url string
	var mediaKey, fileSHA256, fileEncSHA256 []byte
	var fileLength uint64
	var err error

	// First, check if we already have this file
	execPath2, _ := os.Executable()
	baseDir2 := filepath.Dir(execPath2)
	chatDir := filepath.Join(baseDir2, "store", strings.ReplaceAll(chatJID, ":", "_"))
	localPath := ""

	// Get media info from the database
	mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength, err = messageStore.GetMediaInfo(messageID, chatJID)

	if err != nil {
		// Try to get basic info if extended info isn't available
		err = messageStore.db.QueryRow(
			"SELECT media_type, filename FROM messages WHERE id = ? AND chat_jid = ?",
			messageID, chatJID,
		).Scan(&mediaType, &filename)

		if err != nil {
			return false, "", "", "", fmt.Errorf("failed to find message: %v", err)
		}
	}

	// Check if this is a media message
	if mediaType == "" {
		return false, "", "", "", fmt.Errorf("not a media message")
	}

	// Create directory for the chat if it doesn't exist
	if err := os.MkdirAll(chatDir, 0755); err != nil {
		return false, "", "", "", fmt.Errorf("failed to create chat directory: %v", err)
	}

	// Generate a local path for the file
	localPath = fmt.Sprintf("%s/%s", chatDir, filename)

	// Get absolute path
	absPath, err := filepath.Abs(localPath)
	if err != nil {
		return false, "", "", "", fmt.Errorf("failed to get absolute path: %v", err)
	}

	// Check if file already exists
	if _, err := os.Stat(localPath); err == nil {
		// File exists, return it
		return true, mediaType, filename, absPath, nil
	}

	// If we don't have all the media info we need, we can't download
	if url == "" || len(mediaKey) == 0 || len(fileSHA256) == 0 || len(fileEncSHA256) == 0 || fileLength == 0 {
		return false, "", "", "", fmt.Errorf("incomplete media information for download")
	}

	fmt.Printf("Attempting to download media for message %s in chat %s...\n", messageID, chatJID)

	// Extract direct path from URL
	directPath := extractDirectPathFromURL(url)

	// Create a downloader that implements DownloadableMessage
	var waMediaType whatsmeow.MediaType
	switch mediaType {
	case "image":
		waMediaType = whatsmeow.MediaImage
	case "video":
		waMediaType = whatsmeow.MediaVideo
	case "audio":
		waMediaType = whatsmeow.MediaAudio
	case "document":
		waMediaType = whatsmeow.MediaDocument
	default:
		return false, "", "", "", fmt.Errorf("unsupported media type: %s", mediaType)
	}

	downloader := &MediaDownloader{
		URL:           url,
		DirectPath:    directPath,
		MediaKey:      mediaKey,
		FileLength:    fileLength,
		FileSHA256:    fileSHA256,
		FileEncSHA256: fileEncSHA256,
		MediaType:     waMediaType,
	}

	// Download the media using whatsmeow client
	mediaData, err := client.Download(context.Background(), downloader)
	if err != nil {
		return false, "", "", "", fmt.Errorf("failed to download media: %v", err)
	}

	// WP-H4: a 200-but-empty body is a corrupt download, not a success -- fail it so the
	// agent does not "receive" a blank attachment (and a later retry path can re-fetch).
	if err := validateDownloadedMedia(mediaData); err != nil {
		return false, "", "", "", err
	}

	// Save the downloaded media to file
	if err := os.WriteFile(localPath, mediaData, 0644); err != nil {
		return false, "", "", "", fmt.Errorf("failed to save media file: %v", err)
	}

	fmt.Printf("Successfully downloaded %s media to %s (%d bytes)\n", mediaType, absPath, len(mediaData))
	return true, mediaType, filename, absPath, nil
}

// Extract direct path from a WhatsApp media URL
func extractDirectPathFromURL(url string) string {
	// The direct path is typically in the URL, we need to extract it
	// Example URL: https://mmg.whatsapp.net/v/t62.7118-24/13812002_698058036224062_3424455886509161511_n.enc?ccb=11-4&oh=...

	// Find the path part after the domain
	parts := strings.SplitN(url, ".net/", 2)
	if len(parts) < 2 {
		return url // Return original URL if parsing fails
	}

	pathPart := parts[1]

	// IMPORTANT: keep the query string. WhatsApp's directPath includes the auth
	// params (?ccb=...&oh=...&oe=...&_nc_sid=...) that authorize the CDN fetch.
	// whatsmeow builds the download URL as "https://<freshHost><directPath>&hash=...",
	// (see whatsmeow download.go DownloadMediaWithPath), so the query must already
	// be present. Stripping it produced an unauthenticated, malformed URL with no
	// "?" separator, and the CDN returned HTTP 403.
	return "/" + pathPart
}

// banGate suppresses bridge-initiated reconnects while a WhatsApp TemporaryBan window is open.
// Reconnecting into an active temp-ban window can escalate it toward a permanent ban, so both
// the reconnect loop and the health-check consult allowReconnect() before calling client.Connect().
type banGate struct {
	mu       sync.Mutex
	suppress time.Time // reconnects blocked until this instant; zero == no ban
	reason   string
}

// defaultBanWindow is used when the server sends Expire==0 (no explicit duration) -- we still
// back off conservatively rather than hammering.
const defaultBanWindow = time.Hour

func (g *banGate) arm(now time.Time, expire time.Duration, reason string) {
	if expire <= 0 {
		expire = defaultBanWindow
	}
	g.mu.Lock()
	g.suppress = now.Add(expire)
	g.reason = reason
	g.mu.Unlock()
}

func (g *banGate) allowReconnect(now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return !now.Before(g.suppress)
}

func (g *banGate) active(now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return now.Before(g.suppress)
}

func (g *banGate) until() time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.suppress
}

// alertPayload is the JSON body posted to WHATSAPP_ALERT_WEBHOOK on operator-grade events.
type alertPayload struct {
	Title    string `json:"title"`
	Message  string `json:"message"`
	Severity string `json:"severity"`
	Version  string `json:"bridge_version"`
	TS       string `json:"ts"`
}

// postAlertWebhook POSTs the alert as JSON to url. Empty url is a no-op (webhook unconfigured).
// Kept separate from env/notification side-effects so it is unit-testable with httptest.
func postAlertWebhook(c *http.Client, url string, p alertPayload) error {
	if url == "" {
		return nil
	}
	p.Version = bridgeVersion
	if p.TS == "" {
		p.TS = time.Now().Format(time.RFC3339)
	}
	body, err := json.Marshal(p)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

// alert is the single operator-alert entrypoint used by the event handler. It always fires the
// local macOS notification and, if WHATSAPP_ALERT_WEBHOOK is set, POSTs a JSON alert so a headless
// host can still page a human. Webhook errors are logged, never propagated -- alerting must not
// take down the bridge.
func alert(severity, title, message string) {
	sendMacNotification(title, message)
	notifyPushover(severity, title, message)
	url := os.Getenv("WHATSAPP_ALERT_WEBHOOK")
	if url == "" {
		return
	}
	client := &http.Client{Timeout: 10 * time.Second}
	if err := postAlertWebhook(client, url, alertPayload{Title: title, Message: message, Severity: severity}); err != nil {
		fmt.Printf("[ALERT] webhook POST to %s failed: %v\n", url, err)
	}
}

// Start a REST API server to expose the WhatsApp client functionality
// sendMacNotification sends a macOS notification via osascript.
func sendMacNotification(title, message string) {
	script := fmt.Sprintf(`display notification "%s" with title "%s" sound name "Glass"`, message, title)
	exec.Command("osascript", "-e", script).Run()
}

// pushoverPriority maps an alert severity to a Pushover priority. "critical" becomes an
// EMERGENCY alert (priority 2) that retries until the operator acknowledges it — so a
// "bot logged out" page cannot be slept through. Returns (priority, retrySecs, expireSecs).
func pushoverPriority(severity string) (priority, retry, expire int) {
	switch severity {
	case "critical":
		return 2, 30, 3600 // retry every 30s; stop after 1h or on acknowledgement
	case "warning":
		return 1, 0, 0
	default:
		return 0, 0, 0
	}
}

// postPushover POSTs a message to the Pushover messages API (apiURL injectable for tests).
// Empty token or user is a no-op (Pushover unconfigured).
func postPushover(c *http.Client, apiURL, token, user, title, message, severity string) error {
	if token == "" || user == "" {
		return nil
	}
	priority, retry, expire := pushoverPriority(severity)
	form := url.Values{}
	form.Set("token", token)
	form.Set("user", user)
	form.Set("title", title)
	form.Set("message", message)
	form.Set("priority", strconv.Itoa(priority))
	if priority == 2 {
		form.Set("retry", strconv.Itoa(retry))
		form.Set("expire", strconv.Itoa(expire))
	}
	resp, err := c.PostForm(apiURL, form)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

// notifyPushover pages the operator's phone(s) via Pushover when PUSHOVER_TOKEN + PUSHOVER_USER
// are set. Critical alerts go at emergency priority (retry-until-acknowledged). Never fatal.
func notifyPushover(severity, title, message string) {
	token := os.Getenv("PUSHOVER_TOKEN")
	user := os.Getenv("PUSHOVER_USER")
	if token == "" || user == "" {
		return
	}
	client := &http.Client{Timeout: 10 * time.Second}
	if err := postPushover(client, "https://api.pushover.net/1/messages.json", token, user, title, message, severity); err != nil {
		fmt.Printf("[ALERT] pushover POST failed: %v\n", err)
	}
}

// writeNeedsAuthFlag writes a flag file so external tools can detect auth is needed.
func writeNeedsAuthFlag(baseDir string) {
	flagPath := filepath.Join(baseDir, "store", "NEEDS_AUTH")
	os.WriteFile(flagPath, []byte(fmt.Sprintf("Auth needed since %s\nRun: %s/whatsapp-bridge\nThen scan the QR code from WhatsApp Business app on your phone.\n", time.Now().Format(time.RFC3339), baseDir)), 0644)
}

// clearNeedsAuthFlag removes the flag file after successful auth.
func clearNeedsAuthFlag(baseDir string) {
	os.Remove(filepath.Join(baseDir, "store", "NEEDS_AUTH"))
}

// clientOutdated is a process-wide flag set when the WhatsApp server rejects this
// build with a 405 ConnectFailureClientOutdated. The whatsmeow version baked into
// this binary is too old; the bridge must STOP reconnecting (every attempt gets the
// same 405) and a human must `go get -u go.mau.fi/whatsmeow@latest` and rebuild.
// Read/written under clientOutdatedMu so the health endpoint and event handler don't race.
var (
	clientOutdatedMu sync.Mutex
	clientOutdated   bool
	streamReplaced   bool
)

func setClientOutdated(v bool) {
	clientOutdatedMu.Lock()
	clientOutdated = v
	clientOutdatedMu.Unlock()
}

func isClientOutdated() bool {
	clientOutdatedMu.Lock()
	defer clientOutdatedMu.Unlock()
	return clientOutdated
}

// streamReplaced is set when another process grabbed this session (440/conflict). Like
// clientOutdated it gates the health-check reconnect loop so the bridge does not fight the
// other process into a forced logout. Guarded by the same mutex.
func setStreamReplaced(v bool) {
	clientOutdatedMu.Lock()
	streamReplaced = v
	clientOutdatedMu.Unlock()
}

func isStreamReplaced() bool {
	clientOutdatedMu.Lock()
	defer clientOutdatedMu.Unlock()
	return streamReplaced
}

// writeClientOutdatedFlag drops a store/NEEDS_BUMP file telling the operator the
// exact remediation (bump whatsmeow + rebuild). Mirrors writeNeedsAuthFlag's shape.
func writeClientOutdatedFlag(baseDir string) {
	flagPath := filepath.Join(baseDir, "store", "NEEDS_BUMP")
	os.WriteFile(flagPath, []byte(fmt.Sprintf(
		"WhatsApp rejected this build as outdated (405) since %s\n"+
			"The whatsmeow version in this binary is too old. To fix:\n"+
			"  cd %s && go get -u go.mau.fi/whatsmeow && go build && restart the bridge\n",
		time.Now().Format(time.RFC3339), baseDir)), 0644)
}

// clearClientOutdatedFlag removes the NEEDS_BUMP file after a successful (re)connect.
func clearClientOutdatedFlag(baseDir string) {
	os.Remove(filepath.Join(baseDir, "store", "NEEDS_BUMP"))
}

// writeStreamReplacedFlag drops a store/STREAM_REPLACED file. A replaced stream means
// ANOTHER process connected with this session (the 440/conflict signal). The bridge must
// NOT reconnect -- doing so fights the other process and can force a logout on the number.
func writeStreamReplacedFlag(baseDir string) {
	flagPath := filepath.Join(baseDir, "store", "STREAM_REPLACED")
	os.WriteFile(flagPath, []byte(fmt.Sprintf(
		"Stream replaced at %s: another process connected with this WhatsApp session.\n"+
			"This bridge stopped reconnecting to avoid a conflict/forced-logout on the number.\n"+
			"Ensure only ONE bridge process runs this session, then restart this bridge.\n",
		time.Now().Format(time.RFC3339))), 0644)
}

// clearStreamReplacedFlag removes the STREAM_REPLACED file after a clean (re)connect.
func clearStreamReplacedFlag(baseDir string) {
	os.Remove(filepath.Join(baseDir, "store", "STREAM_REPLACED"))
}

func startRESTServer(client *whatsmeow.Client, messageStore *MessageStore, port int, ban *banGate) {
	// Handler for sending messages
	http.HandleFunc("/api/send", func(w http.ResponseWriter, r *http.Request) {
		// Only allow POST requests
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Parse the request body
		var req SendMessageRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}

		// Validate request
		if req.Recipient == "" {
			http.Error(w, "Recipient is required", http.StatusBadRequest)
			return
		}

		if req.Message == "" && req.MediaPath == "" {
			http.Error(w, "Message or media path is required", http.StatusBadRequest)
			return
		}

		// %q quotes the whole reply on ONE log line (newlines -> \n) so the FULL outbound message
		// is greppable in the logs without it splitting into many lines -- no need to reproduce a
		// conversation just to read what the bot actually sent.
		fmt.Printf("OUTBOUND -> %s: %q (media: %q)\n", req.Recipient, req.Message, req.MediaPath)

		// Send the message
		success, message := sendWhatsAppMessage(client, req.Recipient, req.Message, req.MediaPath)
		fmt.Println("Message sent", success, message)
		// Set response headers
		w.Header().Set("Content-Type", "application/json")

		// Set appropriate status code
		if !success {
			w.WriteHeader(http.StatusInternalServerError)
		}

		// Send response
		json.NewEncoder(w).Encode(SendMessageResponse{
			Success: success,
			Message: message,
		})
	})

	// Handler for the chat-presence (typing indicator) -- the agent fires "composing" at turn
	// start so the customer sees "typing..." while the reply is built; the reply send clears it.
	http.HandleFunc("/api/presence", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req PresenceRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		if req.Recipient == "" {
			http.Error(w, "Recipient is required", http.StatusBadRequest)
			return
		}
		success, message := sendChatPresence(client, req.Recipient, req.State)
		w.Header().Set("Content-Type", "application/json")
		if !success {
			w.WriteHeader(http.StatusInternalServerError)
		}
		json.NewEncoder(w).Encode(SendMessageResponse{Success: success, Message: message})
	})

	// Fix D: report whether a chat currently has the customer's INBOUND "typing" (chat-presence)
	// indicator active, so the agent's inbound debounce can keep waiting while they compose.
	// GET /api/typing?chat=<jid> -> {"composing": bool}. Read-only; never errors (absent / unknown
	// chat -> false). `chat` must be the same JID string the messages.db stores (Chat.String()).
	http.HandleFunc("/api/typing", func(w http.ResponseWriter, r *http.Request) {
		chat := r.URL.Query().Get("chat")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]bool{
			"composing": chat != "" && presenceState.isComposing(chat),
		})
	})

	// Handler for downloading media
	http.HandleFunc("/api/download", func(w http.ResponseWriter, r *http.Request) {
		// Only allow POST requests
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Parse the request body
		var req DownloadMediaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}

		// Validate request
		if req.MessageID == "" || req.ChatJID == "" {
			http.Error(w, "Message ID and Chat JID are required", http.StatusBadRequest)
			return
		}

		// Download the media
		success, mediaType, filename, path, err := downloadMedia(client, messageStore, req.MessageID, req.ChatJID)

		// Set response headers
		w.Header().Set("Content-Type", "application/json")

		// Handle download result
		if !success || err != nil {
			errMsg := "Unknown error"
			if err != nil {
				errMsg = err.Error()
			}

			w.WriteHeader(http.StatusInternalServerError)
			json.NewEncoder(w).Encode(DownloadMediaResponse{
				Success: false,
				Message: fmt.Sprintf("Failed to download media: %s", errMsg),
			})
			return
		}

		// Send successful response
		json.NewEncoder(w).Encode(DownloadMediaResponse{
			Success:  true,
			Message:  fmt.Sprintf("Successfully downloaded %s media", mediaType),
			Filename: filename,
			Path:     path,
		})
	})

	// Health check endpoint — lets MCP server verify bridge is alive and authenticated
	http.HandleFunc("/api/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		connected := client.IsConnected()
		loggedIn := client.IsLoggedIn()
		status := "ok"
		banActive := ban.active(time.Now())
		if isClientOutdated() {
			// 405: terminal for this binary until whatsmeow is bumped. Most actionable, so
			// it outranks disconnected/needs_reauth (a 405 also shows as disconnected).
			status = "client_outdated"
		} else if banActive {
			// A temporary ban suppresses reconnects; surface it explicitly so the agent/operator
			// can tell a ban apart from a plain transient drop.
			status = "temp_banned"
		} else if !connected {
			status = "disconnected"
		} else if !loggedIn {
			status = "needs_reauth"
		}
		banUntil := ""
		if banActive {
			banUntil = ban.until().Format(time.RFC3339)
		}
		json.NewEncoder(w).Encode(map[string]interface{}{
			"status":      status,
			"connected":   connected,
			"logged_in":   loggedIn,
			"version":     bridgeVersion,
			"temp_banned": banActive,
			"ban_until":   banUntil,
		})
	})

	// Start the server
	serverAddr := fmt.Sprintf(":%d", port)
	fmt.Printf("Starting REST API server on %s...\n", serverAddr)

	// Run server in a goroutine so it doesn't block
	go func() {
		if err := http.ListenAndServe(serverAddr, nil); err != nil {
			fmt.Printf("REST API server error: %v\n", err)
		}
	}()
}

// keepAliveTimeoutThreshold is the number of CONSECUTIVE keepalive timeouts the
// bridge tolerates before forcing a reconnect. whatsmeow only self-heals after
// KeepAliveMaxFailTime (3 minutes) of failures; we act on the 2nd consecutive
// timeout (~40-90s) so a silently-dead socket that still reports IsConnected()==true
// is recycled in under a minute instead of dropping up to 3 minutes of inbound
// messages on a 24/7 number.
const keepAliveTimeoutThreshold = 2

// shouldForceReconnectOnKeepAlive reports whether `consecutiveTimeouts` consecutive
// keepalive timeouts warrant forcing an immediate reconnect. It fires on the
// threshold and on every timeout after it (so a long stall keeps nudging the
// reconnect), and never on zero.
func shouldForceReconnectOnKeepAlive(consecutiveTimeouts int) bool {
	return consecutiveTimeouts >= keepAliveTimeoutThreshold
}

// keepAliveTracker holds the bridge's consecutive keepalive-timeout count. It is
// mutated only from the single AddEventHandler callback goroutine, so it needs no
// lock (whatsmeow delivers events serially per handler). onTimeout returns true
// when the caller should force an immediate reconnect.
type keepAliveTracker struct {
	count int
}

// onTimeout records one keepalive timeout and reports whether to force a reconnect now.
func (k *keepAliveTracker) onTimeout() bool {
	k.count++
	return shouldForceReconnectOnKeepAlive(k.count)
}

// onHealthy clears the streak (called on KeepAliveRestored or Connected).
func (k *keepAliveTracker) onHealthy() {
	k.count = 0
}

// composingTTL is how long a single "composing" indicator keeps a chat marked as typing. WhatsApp
// resends "composing" every ~10s while a user types and a "paused" when they stop, so the TTL means
// a missed "paused" still clears the typing state within this window.
const composingTTL = 15 * time.Second

// presenceTracker records, per chat JID, when the customer's "composing" (typing) indicator expires.
// Unlike keepAliveTracker it is read from the HTTP /api/typing goroutine AND written from the
// AddEventHandler goroutine, so it is mutex-guarded.
type presenceTracker struct {
	mu        sync.RWMutex
	composing map[string]time.Time // chat JID -> expiry instant
}

func newPresenceTracker() *presenceTracker {
	return &presenceTracker{composing: make(map[string]time.Time)}
}

func (p *presenceTracker) setComposingUntil(chat string, until time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.composing[chat] = until
}

func (p *presenceTracker) clear(chat string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.composing, chat)
}

func (p *presenceTracker) isComposingAt(chat string, now time.Time) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	until, ok := p.composing[chat]
	return ok && now.Before(until)
}

func (p *presenceTracker) isComposing(chat string) bool {
	return p.isComposingAt(chat, time.Now())
}

// presenceState is the process-wide typing tracker: the AddEventHandler goroutine writes it on
// ChatPresence events; the /api/typing HTTP handler reads it.
var presenceState = newPresenceTracker()

func main() {
	// Set up logger
	logger := waLog.Stdout("Client", "INFO", true)
	logger.Infof("Starting WhatsApp client...")

	// Present as Chrome browser to avoid third-party client detection
	store.DeviceProps.PlatformType = waCompanionReg.DeviceProps_CHROME.Enum()
	store.DeviceProps.Os = proto.String("Mac OS")
	store.SetOSInfo("Mac OS", [3]uint32{10, 15, 7})

	// Create database connection for storing session data
	dbLog := waLog.Stdout("Database", "INFO", true)

	// Create directory for database if it doesn't exist
	execPath, err := os.Executable()
	if err != nil {
		logger.Errorf("Failed to get executable path: %v", err)
		return
	}
	baseDir := filepath.Dir(execPath)
	storeDir := filepath.Join(baseDir, "store")
	whatsappDBPath := filepath.Join(storeDir, "whatsapp.db")

	if err := os.MkdirAll(storeDir, 0755); err != nil {
		logger.Errorf("Failed to create store directory: %v", err)
		return
	}

	container, err := sqlstore.New(context.Background(), "sqlite3", fmt.Sprintf("file:%s?_foreign_keys=on", whatsappDBPath), dbLog)
	if err != nil {
		logger.Errorf("Failed to connect to database: %v", err)
		return
	}

	// Get device store - This contains session information
	deviceStore, err := container.GetFirstDevice(context.Background())
	if err != nil {
		if err == sql.ErrNoRows {
			// No device exists, create one
			deviceStore = container.NewDevice()
			logger.Infof("Created new device")
		} else {
			logger.Errorf("Failed to get device: %v", err)
			return
		}
	}

	// Create client instance
	client := whatsmeow.NewClient(deviceStore, logger)
	if client == nil {
		logger.Errorf("Failed to create WhatsApp client")
		return
	}

	// Initialize message store
	messageStore, err := NewMessageStore()
	if err != nil {
		logger.Errorf("Failed to initialize message store: %v", err)
		return
	}
	defer messageStore.Close()

	// Reconnection state
	var reconnectMu sync.Mutex
	reconnecting := false
	// WP-H5: suppresses reconnects while a TemporaryBan window is open (hammering can escalate it).
	ban := &banGate{}

	// reconnect attempts to re-establish the WhatsApp websocket connection with exponential backoff.
	// It is safe to call from multiple goroutines — only one reconnect loop runs at a time.
	reconnect := func() {
		reconnectMu.Lock()
		if reconnecting {
			reconnectMu.Unlock()
			return
		}
		reconnecting = true
		reconnectMu.Unlock()

		defer func() {
			reconnectMu.Lock()
			reconnecting = false
			reconnectMu.Unlock()
		}()

		backoff := 2 * time.Second
		maxBackoff := 5 * time.Minute

		for attempt := 1; ; attempt++ {
			// A 405 (client outdated) or a replaced stream is terminal for this binary:
			// every Connect() will get the same rejection, so bail the loop instead of
			// hammering forever. The defer resets the reconnecting guard. The event cases
			// set these flags; a human bumps whatsmeow / enforces a single instance, then restarts.
			if isClientOutdated() || isStreamReplaced() {
				logger.Warnf("[RECONNECT] suppressed — client outdated (405) or stream replaced by another process; manual intervention required, not retrying")
				return
			}
			// WP-H5: a TemporaryBan is recoverable but time-bounded -- spin-wait cheaply instead of
			// hammering Connect() into the ban window (which can escalate it toward permanent).
			if !ban.allowReconnect(time.Now()) {
				logger.Warnf("[RECONNECT] suppressed — temporary ban active until %v", ban.until().Format(time.RFC3339))
				time.Sleep(30 * time.Second)
				continue
			}
			logger.Infof("Reconnection attempt %d (backoff %v)...", attempt, backoff)
			time.Sleep(backoff)

			err := client.Connect()
			if err == nil {
				logger.Infof("Reconnected successfully on attempt %d", attempt)
				// History sync disabled on reconnect — was causing nil-pointer panic in BuildHistorySyncRequest
				// when client state was reset between IsConnected() and BuildHistorySyncRequest().
				// New messages still flow via the live WS stream; only historical catch-up is skipped.
				// go requestHistorySync(client)
				return
			}

			logger.Warnf("Reconnection attempt %d failed: %v", attempt, err)

			// Exponential backoff with jitter
			backoff = time.Duration(float64(backoff) * 1.5)
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
			// Add jitter: +/- 20%
			jitter := time.Duration(float64(backoff) * (0.8 + rand.Float64()*0.4))
			backoff = jitter
		}
	}

	// Setup event handling for messages and history sync
	// Tracks consecutive keepalive timeouts so a silently-dead-but-still-"connected" socket
	// is recycled in <1min instead of waiting whatsmeow's 3min KeepAliveMaxFailTime.
	kaTracker := &keepAliveTracker{}
	// Fix D gate: only the BRAND BOT needs inbound typing-presence (so the agent's debounce waits
	// while a customer is still typing). Receiving it requires broadcasting "available", which makes
	// the account show ONLINE to contacts -- NOT wanted on the personal / business bridges. So gate
	// it behind BRIDGE_INBOUND_TYPING (default off); the Fly bot sets it "true". When off: no
	// available-broadcast and no presence subscribe -> no online status; /api/typing just reports
	// false (the tracker never fills). Same binary everywhere (dev parity); behaviour is config-only.
	inboundTypingEnabled := os.Getenv("BRIDGE_INBOUND_TYPING") == "true"
	logger.Infof("inbound typing-presence (BRIDGE_INBOUND_TYPING): %v", inboundTypingEnabled)
	client.AddEventHandler(func(evt interface{}) {
		switch v := evt.(type) {
		case *events.Message:
			// Debug: log ALL message events
			fmt.Printf("[DEBUG] Message event: from=%s chat=%s isFromMe=%v hasMsg=%v\n",
				v.Info.Sender.String(), v.Info.Chat.String(), v.Info.IsFromMe, v.Message != nil)
			if v.Message != nil {
				fmt.Printf("[DEBUG] Message proto fields: Conversation=%v ExtendedText=%v\n",
					v.Message.GetConversation() != "",
					v.Message.GetExtendedTextMessage() != nil)
			}
			// Process regular messages
			handleMessage(client, messageStore, v, logger)
			// Fix D (bot-only, gated): subscribe to this contact's presence so we receive their typing
			// (chat-presence) updates. Best-effort; a failure must never affect message handling.
			if inboundTypingEnabled && !v.Info.IsFromMe {
				if err := client.SubscribePresence(context.Background(), v.Info.Chat); err != nil {
					logger.Debugf("[PRESENCE] SubscribePresence(%s) failed: %v", v.Info.Chat.String(), err)
				}
			}

		case *events.ChatPresence:
			// Fix D: track the customer's typing indicator so the agent's inbound debounce can keep
			// waiting while they are still composing (even if the buffered text already looks
			// complete). Keyed by Chat.String() -- IDENTICAL to handleMessage's chatJID -- so it
			// matches the agent's chat_jid exactly. "composing" arms a TTL; "paused" clears it.
			chat := v.Chat.String()
			// Debug level: verified delivery works (composing/paused arrive with the chat @lid);
			// keep it off the INFO stream so normal traffic does not spam. Bump the logger to DEBUG
			// to see it again.
			logger.Debugf("[PRESENCE] chat-presence from %s: state=%s", chat, v.State)
			if v.State == types.ChatPresenceComposing {
				presenceState.setComposingUntil(chat, time.Now().Add(composingTTL))
			} else {
				presenceState.clear(chat)
			}

		case *events.HistorySync:
			// Process history sync events
			handleHistorySync(client, messageStore, v, logger)

		case *events.Connected:
			logger.Infof("Connected to WhatsApp")
			kaTracker.onHealthy()
			// Fix D (bot-only, gated): broadcast availability so the WhatsApp server delivers
			// contacts' chat-presence (typing) events to us -- required to know when a customer is
			// still composing. This makes the account appear "available/online" to contacts, so it is
			// ONLY done when BRIDGE_INBOUND_TYPING=true (the brand bot). Best-effort.
			if inboundTypingEnabled {
				if err := client.SendPresence(context.Background(), types.PresenceAvailable); err != nil {
					logger.Warnf("[PRESENCE] SendPresence(available) failed: %v", err)
				}
			}

		case *events.KeepAliveTimeout:
			// Early warning: whatsmeow's ping to the WA server timed out but the socket
			// object may still report IsConnected()==true. Count consecutive timeouts;
			// force a reconnect on the 2nd rather than waiting KeepAliveMaxFailTime (3min).
			logger.Warnf("[KEEPALIVE] timeout (errorCount=%d, lastSuccess=%s) — consecutive=%d",
				v.ErrorCount, v.LastSuccess.Format(time.RFC3339), kaTracker.count+1)
			if kaTracker.onTimeout() {
				logger.Warnf("[KEEPALIVE] %d consecutive timeouts — forcing fast reconnect (not waiting 3min KeepAliveMaxFailTime)", kaTracker.count)
				go reconnect()
			}

		case *events.KeepAliveRestored:
			logger.Infof("[KEEPALIVE] restored — clearing consecutive-timeout counter")
			kaTracker.onHealthy()

		case *events.Disconnected:
			logger.Warnf("Disconnected from WhatsApp websocket — will attempt reconnection")
			go reconnect()

		case *events.StreamError:
			logger.Warnf("Stream error: %+v — will attempt reconnection", v)
			go reconnect()

		case *events.StreamReplaced:
			// 440/conflict: ANOTHER process grabbed this session. whatsmeow already called
			// expectDisconnect() before firing this, so it will NOT auto-reconnect -- and
			// neither must we. Reconnecting re-grabs the session and creates a replaced
			// ping-pong that can force a logout on the number.
			logger.Errorf("Stream replaced — another process is using this session; NOT reconnecting (enforce single instance)")
			setStreamReplaced(true)
			writeStreamReplacedFlag(baseDir)
			alert("critical", "WhatsApp Bridge", "Stream replaced: another process connected with this WhatsApp session. Not reconnecting. Ensure exactly ONE bridge runs.")
			// Do NOT reconnect.

		case *events.ClientOutdated:
			// 405: WhatsApp rejected this build's whatsmeow version. Every reconnect gets the
			// same 405, so DO NOT spin reconnect() -- set the process-wide flag that gates the
			// health-check loop, drop NEEDS_BUMP, and alert a human to bump whatsmeow.
			logger.Errorf("WhatsApp rejected this client as outdated (405) — whatsmeow must be bumped; suppressing reconnect")
			setClientOutdated(true)
			writeClientOutdatedFlag(baseDir)
			alert("critical", "WhatsApp Bridge", "Client outdated (405). Bump whatsmeow and rebuild the bridge — reconnect is suppressed until then.")
			// Do NOT reconnect -- a 405 is terminal for THIS binary.

		case *events.LoggedOut:
			// Capture the EXACT reason code — the single decisive datapoint:
			// 401 = routine companion unpair (just re-pair); 403/406 = enforcement (investigate first).
			code := int(v.Reason)
			note := "routine companion unpair (401) — just re-pair"
			if code == 403 || code == 406 {
				note = "ENFORCEMENT (403/406) — investigate BEFORE re-pairing"
			}
			msg := fmt.Sprintf("Logged out: reason=%s (%d) onConnect=%v. %s", v.Reason.String(), code, v.OnConnect, note)
			logger.Warnf("LOGGED OUT: %s", msg)
			alert("critical", "Primogen bot LOGGED OUT", msg)
			writeNeedsAuthFlag(baseDir)
			// Do NOT reconnect on logout — re-pair needed

		case *events.TemporaryBan:
			// Arm the gate so the reconnect loop + health-check stop hammering Connect() into the
			// ban window (which can escalate a temp ban toward permanent). v.Expire may be 0 if the
			// server omitted it; banGate.arm applies a conservative default then.
			ban.arm(time.Now(), v.Expire, v.Code.String())
			logger.Errorf("TEMPORARY BAN: %s — suppressing reconnects until %v", v.String(), ban.until().Format(time.RFC3339))
			alert("critical", "WhatsApp Bridge", fmt.Sprintf("Temporary ban: %s. Reconnects suppressed until %s.", v.String(), ban.until().Format(time.RFC3339)))

		case *events.ConnectFailure:
			// An unknown connect failure (the known ones surface as LoggedOut/ClientOutdated/
			// TemporaryBan already). Surface it so a human sees a novel failure reason.
			logger.Errorf("Connect failure: reason=%s message=%q", v.Reason.String(), v.Message)
			alert("warning", "WhatsApp Bridge", fmt.Sprintf("Connect failure: %s %s", v.Reason.String(), v.Message))
		}
	})

	// Create channel to track connection success
	connected := make(chan bool, 1)

	// Connect to WhatsApp
	if client.Store.ID == nil {
		// No ID stored, this is a new client, need to pair with phone
		qrChan, _ := client.GetQRChannel(context.Background())
		err = client.Connect()
		if err != nil {
			logger.Errorf("Failed to connect: %v", err)
			return
		}

		// Pair with the phone. On a headless host (PAIR_PHONE_NUMBER set) request an 8-char
		// LINKING CODE and page it to the operator via Pushover, instead of a QR nobody can scan.
		// Per whatsmeow's PairPhone docs: wait for the first qrChan item (connection established)
		// before calling PairPhone; the "success" event still fires on completion either way.
		pairNum := os.Getenv("PAIR_PHONE_NUMBER")
		codeRequested := false
		for evt := range qrChan {
			if evt.Event == "code" {
				if pairNum != "" && !codeRequested {
					codeRequested = true
					code, perr := client.PairPhone(context.Background(), pairNum, true, whatsmeow.PairClientChrome, "Chrome (Linux)")
					if perr != nil {
						logger.Errorf("PairPhone failed (%v) — falling back to QR", perr)
						fmt.Println("\nScan this QR code with your WhatsApp app:")
						qrterminal.GenerateHalfBlock(evt.Code, qrterminal.L, os.Stdout)
					} else {
						logger.Warnf("PAIRING CODE: %s", code)
						alert("critical", "Primogen bot — LINK CODE",
							fmt.Sprintf("Re-link the bot: on the Galaxy open WhatsApp Business > Linked Devices > Link with phone number, and enter code: %s", code))
					}
				} else if pairNum == "" {
					fmt.Println("\nScan this QR code with your WhatsApp app:")
					qrterminal.GenerateHalfBlock(evt.Code, qrterminal.L, os.Stdout)
				}
			} else if evt.Event == "success" {
				connected <- true
				break
			}
		}

		// Wait for connection
		select {
		case <-connected:
			fmt.Println("\nSuccessfully connected and authenticated!")
			clearNeedsAuthFlag(baseDir)
			clearClientOutdatedFlag(baseDir)
			clearStreamReplacedFlag(baseDir)
		case <-time.After(3 * time.Minute):
			logger.Errorf("Timeout waiting for QR code scan")
			return
		}
	} else {
		// Already logged in, just connect
		err = client.Connect()
		if err != nil {
			logger.Errorf("Failed to connect: %v", err)
			return
		}
		clearNeedsAuthFlag(baseDir)
		clearClientOutdatedFlag(baseDir)
		clearStreamReplacedFlag(baseDir)
		connected <- true
	}

	// Wait a moment for connection to stabilize
	time.Sleep(2 * time.Second)

	if !client.IsConnected() {
		logger.Errorf("Failed to establish stable connection")
		return
	}

	fmt.Println("\n✓ Connected to WhatsApp! Type 'help' for commands.")

	// Start REST API server. The port is read from WHATSAPP_BRIDGE_PORT so the SAME
	// binary can serve multiple WhatsApp accounts on one machine — each deployment sets
	// its own port (and uses its own store/ directory for the account + DB). The
	// resolved port is written to store/bridge_port.txt so the co-located MCP reader can
	// discover it without per-project config.
	port := 8080
	if p := os.Getenv("WHATSAPP_BRIDGE_PORT"); p != "" {
		if n, err := strconv.Atoi(p); err == nil {
			port = n
		} else {
			logger.Warnf("Invalid WHATSAPP_BRIDGE_PORT %q, falling back to %d", p, port)
		}
	}
	if err := os.WriteFile(filepath.Join(storeDir, "bridge_port.txt"), []byte(strconv.Itoa(port)), 0644); err != nil {
		logger.Warnf("Failed to write bridge_port.txt: %v", err)
	}
	startRESTServer(client, messageStore, port, ban)

	// --- Periodic WAL checkpoint goroutine ---
	// Ensures the Python MCP reader (which opens a separate connection) always sees
	// the latest data.  PASSIVE checkpoint does not block writers.
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			if _, err := messageStore.db.Exec("PRAGMA wal_checkpoint(PASSIVE)"); err != nil {
				fmt.Printf("[WAL-CHECKPOINT] error: %v\n", err)
			}
		}
	}()

	// --- Periodic connection health check goroutine ---
	// Detects silent websocket death (no Disconnected event) and triggers reconnect.
	go func() {
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			if isClientOutdated() {
				logger.Warnf("[HEALTH-CHECK] Client outdated (405) — reconnect suppressed; bump whatsmeow and rebuild")
			} else if isStreamReplaced() {
				logger.Warnf("[HEALTH-CHECK] Stream replaced by another process — reconnect suppressed; ensure single instance and restart")
			} else if !client.IsConnected() {
				if !ban.allowReconnect(time.Now()) {
					logger.Warnf("[HEALTH-CHECK] Client not connected but temp-ban active until %v — NOT reconnecting", ban.until().Format(time.RFC3339))
				} else {
					logger.Warnf("[HEALTH-CHECK] Client not connected — triggering reconnect")
					go reconnect()
				}
			} else if !client.IsLoggedIn() {
				logger.Warnf("[HEALTH-CHECK] Client connected but not logged in — may need re-auth")
			}
		}
	}()

	// Create a channel to keep the main goroutine alive
	exitChan := make(chan os.Signal, 1)
	signal.Notify(exitChan, syscall.SIGINT, syscall.SIGTERM)

	fmt.Println("REST server is running. Press Ctrl+C to disconnect and exit.")

	// Wait for termination signal
	<-exitChan

	fmt.Println("Shutting down gracefully...")

	// 1. Disconnect the WhatsApp client first (stops new events from arriving)
	client.Disconnect()

	// 2. Small delay to let any in-flight handleMessage goroutines finish their DB writes
	time.Sleep(500 * time.Millisecond)

	// 3. Close the message store (flushes SQLite WAL)
	// Note: messageStore.Close() is also deferred above, but explicit close here ensures
	// WAL checkpoint happens before process exit
	if err := messageStore.Close(); err != nil {
		logger.Warnf("Error closing message store: %v", err)
	}

	fmt.Println("Shutdown complete.")
}

// GetChatName determines the appropriate name for a chat based on JID and other info
func GetChatName(client *whatsmeow.Client, messageStore *MessageStore, jid types.JID, chatJID string, conversation interface{}, sender string, logger waLog.Logger) string {
	// First, check if chat already exists in database with a name
	var existingName string
	err := messageStore.db.QueryRow("SELECT name FROM chats WHERE jid = ?", chatJID).Scan(&existingName)
	if err == nil && existingName != "" {
		// Chat exists with a name, use that
		logger.Infof("Using existing chat name for %s: %s", chatJID, existingName)
		return existingName
	}

	// Need to determine chat name
	var name string

	if jid.Server == "g.us" {
		// This is a group chat
		logger.Infof("Getting name for group: %s", chatJID)

		// Use conversation data if provided (from history sync)
		if conversation != nil {
			// Extract name from conversation if available
			// This uses type assertions to handle different possible types
			var displayName, convName *string
			// Try to extract the fields we care about regardless of the exact type
			v := reflect.ValueOf(conversation)
			if v.Kind() == reflect.Ptr && !v.IsNil() {
				v = v.Elem()

				// Try to find DisplayName field
				if displayNameField := v.FieldByName("DisplayName"); displayNameField.IsValid() && displayNameField.Kind() == reflect.Ptr && !displayNameField.IsNil() {
					dn := displayNameField.Elem().String()
					displayName = &dn
				}

				// Try to find Name field
				if nameField := v.FieldByName("Name"); nameField.IsValid() && nameField.Kind() == reflect.Ptr && !nameField.IsNil() {
					n := nameField.Elem().String()
					convName = &n
				}
			}

			// Use the name we found
			if displayName != nil && *displayName != "" {
				name = *displayName
			} else if convName != nil && *convName != "" {
				name = *convName
			}
		}

		// If we didn't get a name, try group info
		if name == "" {
			groupInfo, err := client.GetGroupInfo(context.Background(), jid)
			if err == nil && groupInfo.Name != "" {
				name = groupInfo.Name
			} else {
				// Fallback name for groups
				name = fmt.Sprintf("Group %s", jid.User)
			}
		}

		logger.Infof("Using group name: %s", name)
	} else {
		// This is an individual contact
		logger.Infof("Getting name for contact: %s", chatJID)

		// Just use contact info (full name)
		contact, err := client.Store.Contacts.GetContact(context.Background(), jid)
		if err == nil && contact.FullName != "" {
			name = contact.FullName
		} else if sender != "" {
			// Fallback to sender
			name = sender
		} else {
			// Last fallback to JID
			name = jid.User
		}

		logger.Infof("Using contact name: %s", name)
	}

	return name
}

// Handle history sync events
func handleHistorySync(client *whatsmeow.Client, messageStore *MessageStore, historySync *events.HistorySync, logger waLog.Logger) {
	fmt.Printf("Received history sync event with %d conversations\n", len(historySync.Data.Conversations))

	syncedCount := 0
	for _, conversation := range historySync.Data.Conversations {
		// Parse JID from the conversation
		if conversation.ID == nil {
			continue
		}

		chatJID := *conversation.ID

		// Try to parse the JID
		jid, err := types.ParseJID(chatJID)
		if err != nil {
			logger.Warnf("Failed to parse JID %s: %v", chatJID, err)
			continue
		}

		// Get appropriate chat name by passing the history sync conversation directly
		name := GetChatName(client, messageStore, jid, chatJID, conversation, "", logger)

		// Process messages
		messages := conversation.Messages
		if len(messages) > 0 {
			// Update chat with latest message timestamp
			latestMsg := messages[0]
			if latestMsg == nil || latestMsg.Message == nil {
				continue
			}

			// Get timestamp from message info
			timestamp := time.Time{}
			if ts := latestMsg.Message.GetMessageTimestamp(); ts != 0 {
				timestamp = time.Unix(int64(ts), 0)
			} else {
				continue
			}

			// Register the chat first so the messages foreign key is satisfied. Its
			// last_message_time is corrected below to the newest message we actually
			// store — the conversation's latest message may be a non-text/non-media
			// type that gets skipped, which previously left the chat's timestamp ahead
			// of any stored message.
			messageStore.StoreChat(chatJID, name, timestamp)

			// Store messages, tracking the newest timestamp we actually persist.
			var latestStored time.Time
			storedAny := false
			for _, msg := range messages {
				if msg == nil || msg.Message == nil {
					continue
				}

				// Extract text content
				var content string
				if msg.Message.Message != nil {
					if conv := msg.Message.Message.GetConversation(); conv != "" {
						content = conv
					} else if ext := msg.Message.Message.GetExtendedTextMessage(); ext != nil {
						content = ext.GetText()
					}
				}

				// Extract media info
				var mediaType, filename, url string
				var mediaKey, fileSHA256, fileEncSHA256 []byte
				var fileLength uint64

				if msg.Message.Message != nil {
					mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength = extractMediaInfo(msg.Message.Message)
				}

				// Extract quoted/reply context
				var quotedID, quotedText, quotedSender string
				if msg.Message.Message != nil {
					quotedID, quotedText, quotedSender = extractQuotedContext(msg.Message.Message)
				}

				// Log the message content for debugging
				logger.Infof("Message content: %v, Media Type: %v", content, mediaType)

				// Skip messages with no content and no media
				if content == "" && mediaType == "" {
					continue
				}

				// Determine sender
				var sender string
				isFromMe := false
				if msg.Message.Key != nil {
					if msg.Message.Key.FromMe != nil {
						isFromMe = *msg.Message.Key.FromMe
					}
					if !isFromMe && msg.Message.Key.Participant != nil && *msg.Message.Key.Participant != "" {
						sender = *msg.Message.Key.Participant
					} else if isFromMe {
						sender = client.Store.ID.User
					} else {
						sender = jid.User
					}
				} else {
					sender = jid.User
				}

				// Store message
				msgID := ""
				if msg.Message.Key != nil && msg.Message.Key.ID != nil {
					msgID = *msg.Message.Key.ID
				}

				// Get message timestamp
				timestamp := time.Time{}
				if ts := msg.Message.GetMessageTimestamp(); ts != 0 {
					timestamp = time.Unix(int64(ts), 0)
				} else {
					continue
				}

				err = messageStore.StoreMessage(
					msgID,
					chatJID,
					sender,
					content,
					timestamp,
					isFromMe,
					mediaType,
					filename,
					url,
					mediaKey,
					fileSHA256,
					fileEncSHA256,
					fileLength,
					quotedID,
					quotedText,
					quotedSender,
				)
				if err != nil {
					logger.Warnf("Failed to store history message: %v", err)
				} else {
					syncedCount++
					if timestamp.After(latestStored) {
						latestStored = timestamp
					}
					storedAny = true
					// Log successful message storage
					if mediaType != "" {
						logger.Infof("Stored message: [%s] %s -> %s: [%s: %s] %s",
							timestamp.Format("2006-01-02 15:04:05"), sender, chatJID, mediaType, filename, content)
					} else {
						logger.Infof("Stored message: [%s] %s -> %s: %s",
							timestamp.Format("2006-01-02 15:04:05"), sender, chatJID, content)
					}
				}
			}

			// Correct last_message_time to the newest message we actually stored, so
			// external readers never see a chat whose last_message_time is ahead of its
			// stored messages. (Content-less conversations keep the latest timestamp set
			// above so the chat still surfaces — there is no stored message to be ahead of.)
			if storedAny {
				messageStore.UpdateChatLastMessageTime(chatJID, latestStored)
			}
		}
	}

	fmt.Printf("History sync complete. Stored %d messages.\n", syncedCount)
}

// Request history sync from the server
func requestHistorySync(client *whatsmeow.Client) {
	if client == nil {
		fmt.Println("Client is not initialized. Cannot request history sync.")
		return
	}

	if !client.IsConnected() {
		fmt.Println("Client is not connected. Please ensure you are connected to WhatsApp first.")
		return
	}

	if client.Store.ID == nil {
		fmt.Println("Client is not logged in. Please scan the QR code first.")
		return
	}

	// Build and send a history sync request
	historyMsg := client.BuildHistorySyncRequest(nil, 100)
	if historyMsg == nil {
		fmt.Println("Failed to build history sync request.")
		return
	}

	_, err := client.SendMessage(context.Background(), types.JID{
		Server: "s.whatsapp.net",
		User:   "status",
	}, historyMsg)

	if err != nil {
		fmt.Printf("Failed to request history sync: %v\n", err)
	} else {
		fmt.Println("History sync requested. Waiting for server response...")
	}
}

// analyzeOggOpus tries to extract duration and generate a simple waveform from an Ogg Opus file
func analyzeOggOpus(data []byte) (duration uint32, waveform []byte, err error) {
	// Try to detect if this is a valid Ogg file by checking for the "OggS" signature
	// at the beginning of the file
	if len(data) < 4 || string(data[0:4]) != "OggS" {
		return 0, nil, fmt.Errorf("not a valid Ogg file (missing OggS signature)")
	}

	// Parse Ogg pages to find the last page with a valid granule position
	var lastGranule uint64
	var sampleRate uint32 = 48000 // Default Opus sample rate
	var preSkip uint16 = 0
	var foundOpusHead bool

	// Scan through the file looking for Ogg pages
	for i := 0; i < len(data); {
		// Check if we have enough data to read Ogg page header
		if i+27 >= len(data) {
			break
		}

		// Verify Ogg page signature
		if string(data[i:i+4]) != "OggS" {
			// Skip until next potential page
			i++
			continue
		}

		// Extract header fields
		granulePos := binary.LittleEndian.Uint64(data[i+6 : i+14])
		pageSeqNum := binary.LittleEndian.Uint32(data[i+18 : i+22])
		numSegments := int(data[i+26])

		// Extract segment table
		if i+27+numSegments >= len(data) {
			break
		}
		segmentTable := data[i+27 : i+27+numSegments]

		// Calculate page size
		pageSize := 27 + numSegments
		for _, segLen := range segmentTable {
			pageSize += int(segLen)
		}

		// Check if we're looking at an OpusHead packet (should be in first few pages)
		if !foundOpusHead && pageSeqNum <= 1 {
			// Look for "OpusHead" marker in this page
			pageData := data[i : i+pageSize]
			headPos := bytes.Index(pageData, []byte("OpusHead"))
			if headPos >= 0 && headPos+12 < len(pageData) {
				// Found OpusHead, extract sample rate and pre-skip
				// OpusHead format: Magic(8) + Version(1) + Channels(1) + PreSkip(2) + SampleRate(4) + ...
				headPos += 8 // Skip "OpusHead" marker
				// PreSkip is 2 bytes at offset 10
				if headPos+12 <= len(pageData) {
					preSkip = binary.LittleEndian.Uint16(pageData[headPos+10 : headPos+12])
					sampleRate = binary.LittleEndian.Uint32(pageData[headPos+12 : headPos+16])
					foundOpusHead = true
					fmt.Printf("Found OpusHead: sampleRate=%d, preSkip=%d\n", sampleRate, preSkip)
				}
			}
		}

		// Keep track of last valid granule position
		if granulePos != 0 {
			lastGranule = granulePos
		}

		// Move to next page
		i += pageSize
	}

	if !foundOpusHead {
		fmt.Println("Warning: OpusHead not found, using default values")
	}

	// Calculate duration based on granule position
	if lastGranule > 0 {
		// Formula for duration: (lastGranule - preSkip) / sampleRate
		durationSeconds := float64(lastGranule-uint64(preSkip)) / float64(sampleRate)
		duration = uint32(math.Ceil(durationSeconds))
		fmt.Printf("Calculated Opus duration from granule: %f seconds (lastGranule=%d)\n",
			durationSeconds, lastGranule)
	} else {
		// Fallback to rough estimation if granule position not found
		fmt.Println("Warning: No valid granule position found, using estimation")
		durationEstimate := float64(len(data)) / 2000.0 // Very rough approximation
		duration = uint32(durationEstimate)
	}

	// Make sure we have a reasonable duration (at least 1 second, at most 300 seconds)
	if duration < 1 {
		duration = 1
	} else if duration > 300 {
		duration = 300
	}

	// Generate waveform
	waveform = placeholderWaveform(duration)

	fmt.Printf("Ogg Opus analysis: size=%d bytes, calculated duration=%d sec, waveform=%d bytes\n",
		len(data), duration, len(waveform))

	return duration, waveform, nil
}

// min returns the smaller of x or y
func min(x, y int) int {
	if x < y {
		return x
	}
	return y
}

// placeholderWaveform generates a synthetic waveform for WhatsApp voice messages
// that appears natural with some variability based on the duration
func placeholderWaveform(duration uint32) []byte {
	// WhatsApp expects a 64-byte waveform for voice messages
	const waveformLength = 64
	waveform := make([]byte, waveformLength)

	// Seed the random number generator for consistent results with the same duration
	rand.Seed(int64(duration))

	// Create a more natural looking waveform with some patterns and variability
	// rather than completely random values

	// Base amplitude and frequency - longer messages get faster frequency
	baseAmplitude := 35.0
	frequencyFactor := float64(min(int(duration), 120)) / 30.0

	for i := range waveform {
		// Position in the waveform (normalized 0-1)
		pos := float64(i) / float64(waveformLength)

		// Create a wave pattern with some randomness
		// Use multiple sine waves of different frequencies for more natural look
		val := baseAmplitude * math.Sin(pos*math.Pi*frequencyFactor*8)
		val += (baseAmplitude / 2) * math.Sin(pos*math.Pi*frequencyFactor*16)

		// Add some randomness to make it look more natural
		val += (rand.Float64() - 0.5) * 15

		// Add some fade-in and fade-out effects
		fadeInOut := math.Sin(pos * math.Pi)
		val = val * (0.7 + 0.3*fadeInOut)

		// Center around 50 (typical voice baseline)
		val = val + 50

		// Ensure values stay within WhatsApp's expected range (0-100)
		if val < 0 {
			val = 0
		} else if val > 100 {
			val = 100
		}

		waveform[i] = byte(val)
	}

	return waveform
}
