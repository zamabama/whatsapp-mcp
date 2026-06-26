package main

import (
	"testing"
	"time"
)

// Fix D: the presence tracker underpins /api/typing -- a chat is "composing" until composingTTL
// after the last "composing" event, and a "paused" clears it at once.
func TestPresenceTrackerComposingLifecycle(t *testing.T) {
	p := newPresenceTracker()
	base := time.Unix(1_000_000, 0)

	if p.isComposingAt("c@lid", base) {
		t.Fatal("an unknown chat must not report composing")
	}

	// a "composing" event arms the TTL
	p.setComposingUntil("c@lid", base.Add(composingTTL))
	if !p.isComposingAt("c@lid", base.Add(5*time.Second)) {
		t.Fatal("should report composing within the TTL")
	}
	if p.isComposingAt("c@lid", base.Add(composingTTL+time.Second)) {
		t.Fatal("should expire after the TTL")
	}

	// a "paused" event clears it immediately
	p.setComposingUntil("c@lid", base.Add(composingTTL))
	p.clear("c@lid")
	if p.isComposingAt("c@lid", base.Add(time.Second)) {
		t.Fatal("clear() must stop composing immediately")
	}

	// chats are independent
	p.setComposingUntil("a@lid", base.Add(composingTTL))
	if p.isComposingAt("b@lid", base) {
		t.Fatal("a different chat must not be affected")
	}
}
