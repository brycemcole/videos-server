package main

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeRoutes(t *testing.T, path, body string) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

const good = `{"active":"r1","releases":{"legacy":{"host":"legacy.local"},"r1":{"host":"r1.local"}}}`
const next = `{"active":"r2","releases":{"legacy":{"host":"legacy.local"},"r1":{"host":"r1.local"},"r2":{"host":"r2.local"}}}`

func TestRefreshKeepsLastKnownGood(t *testing.T) {
	path := filepath.Join(t.TempDir(), "routes.json")
	e := &edge{file: path}
	if e.refresh() != nil {
		t.Fatal("missing file must yield no table")
	}
	writeRoutes(t, path, good)
	if got := e.refresh(); got == nil || got.active != "r1" {
		t.Fatalf("initial load failed: %+v", got)
	}
	for name, body := range map[string]string{
		"garbage":        `{not json`,
		"unsafe host":    `{"active":"r1","releases":{"legacy":{"host":"a"},"r1":{"host":"evil/x"}}}`,
		"unsafe id":      `{"active":"r1","releases":{"legacy":{"host":"a"},"R1":{"host":"b"}}}`,
		"missing legacy": `{"active":"r1","releases":{"r1":{"host":"b"}}}`,
		"unknown active": `{"active":"zz","releases":{"legacy":{"host":"a"}}}`,
	} {
		writeRoutes(t, path, body)
		if got := e.refresh(); got == nil || got.active != "r1" {
			t.Fatalf("%s replaced the good table: %+v", name, got)
		}
	}
	os.Remove(path)
	if e.refresh() == nil || e.routes().active != "r1" {
		t.Fatal("deleted file dropped the table")
	}
}

func TestRoutesDoesNotReadFileAndWatcherPicksUpChanges(t *testing.T) {
	path := filepath.Join(t.TempDir(), "routes.json")
	writeRoutes(t, path, good)
	e := &edge{file: path}
	e.refresh()

	writeRoutes(t, path, next)
	if e.routes().active != "r1" {
		t.Fatal("routes() must serve the snapshot, not re-read the file")
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { e.watch(ctx, 10*time.Millisecond); close(done) }()
	deadline := time.Now().Add(2 * time.Second)
	for e.routes().active != "r2" {
		if time.Now().After(deadline) {
			t.Fatal("watcher never applied the new table")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("watcher did not stop with its context")
	}
}

func TestAmbiguousPath(t *testing.T) {
	for path, want := range map[string]bool{
		"/play/abc": false, "/play/rel~abc": false, "/internal-source/x": true, "/Internal-Source/x": true,
		"/play/%2e%2e/x": true, "/a//b": true, "/play/a%2Fb": true, "/play/a%5cb": true, "/a/./b": true, "/a/%25/b": true,
	} {
		r := httptest.NewRequest("GET", "http://x"+path, nil)
		if got := ambiguousPath(r); got != want {
			t.Errorf("%s: got %v want %v", path, got, want)
		}
	}
}
