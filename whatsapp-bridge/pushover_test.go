package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPushoverPriority(t *testing.T) {
	cases := []struct {
		sev      string
		priority int
	}{
		{"critical", 2}, // emergency: retries until acknowledged
		{"warning", 1},
		{"info", 0},
		{"", 0},
	}
	for _, c := range cases {
		if p, _, _ := pushoverPriority(c.sev); p != c.priority {
			t.Errorf("pushoverPriority(%q) priority = %d, want %d", c.sev, p, c.priority)
		}
	}
	// emergency must carry retry+expire so it actually re-alerts.
	if _, retry, expire := pushoverPriority("critical"); retry <= 0 || expire <= 0 {
		t.Errorf("critical must set retry>0 and expire>0, got retry=%d expire=%d", retry, expire)
	}
}

func TestPostPushover_SendsFormFields(t *testing.T) {
	var got map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		got = map[string]string{
			"token": r.FormValue("token"), "user": r.FormValue("user"),
			"title": r.FormValue("title"), "message": r.FormValue("message"),
			"priority": r.FormValue("priority"), "retry": r.FormValue("retry"),
			"expire": r.FormValue("expire"),
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	if err := postPushover(srv.Client(), srv.URL, "tok", "usr", "Title", "Msg", "critical"); err != nil {
		t.Fatalf("postPushover error: %v", err)
	}
	if got["token"] != "tok" || got["user"] != "usr" || got["title"] != "Title" || got["message"] != "Msg" {
		t.Errorf("missing/wrong fields: %+v", got)
	}
	if got["priority"] != "2" || got["retry"] == "" || got["expire"] == "" {
		t.Errorf("emergency priority/retry/expire not set: %+v", got)
	}
}

func TestPostPushover_NoConfigIsNoop(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	if err := postPushover(srv.Client(), srv.URL, "", "", "T", "M", "critical"); err != nil {
		t.Fatalf("err: %v", err)
	}
	if called {
		t.Error("postPushover must be a no-op when token/user are empty")
	}
}
