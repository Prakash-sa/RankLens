package main

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestGzipSpoolSurvivesRestartAndDrainsAcrossModes(t *testing.T) {
	root := t.TempDir()
	token := filepath.Join(root, "token")
	if err := os.WriteFile(token, []byte(strings.Repeat("x", 32)), 0o600); err != nil {
		t.Fatal(err)
	}
	received := make(chan segmentUpload, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var upload segmentUpload
		if err := json.NewDecoder(r.Body).Decode(&upload); err != nil {
			http.Error(w, "invalid envelope", http.StatusBadRequest)
			return
		}
		received <- upload
		fmt.Fprintf(w, `{"receipt_id":"receipt-%d","status":"DURABLE","payload_sha256":%q}`,
			upload.FirstSequence, upload.PayloadSHA256)
	}))
	defer server.Close()
	cfg := config{SpoolDir: root, TokenFile: token, APIURL: server.URL, ClusterID: "cluster",
		AttemptID: "attempt", ProducerID: "agent", MaxSpoolBytes: defaultSpoolMax, Compression: "gzip"}
	a, err := newAgent(cfg)
	if err != nil {
		t.Fatal(err)
	}
	tiny := []byte("{}\n")
	large := []byte(strings.Repeat("{\"rank\":0}\n", 100))
	for i, payload := range [][]byte{tiny, large} {
		if err := a.spoolPayload("mpi-events", payload, 1+99*i,
			&captureAdvance{File: "rank-0-events.jsonl", Next: fileCursor{Offset: int64(len(payload))}}); err != nil {
			t.Fatal(err)
		}
	}
	cfg.Compression = "identity"
	restarted, err := newAgent(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.drain(); err != nil {
		t.Fatal(err)
	}
	close(received)
	first, second := <-received, <-received
	if first.Compression != "identity" || second.Compression != "gzip" ||
		second.FirstSequence != 1 || second.LastSequence != 100 || second.RecordCount != 100 {
		t.Fatal("queued uploads changed encoding or sequence across restart")
	}
	wire, err := base64.StdEncoding.DecodeString(second.PayloadBase64)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := gzip.NewReader(bytes.NewReader(wire))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	plain, err := io.ReadAll(reader)
	if err != nil || !bytes.Equal(plain, large) || len(wire) >= len(plain) ||
		second.ExpandedSizeBytes != len(large) || second.PayloadSHA256 != fmt.Sprintf("%x", sha256.Sum256(large)) {
		t.Fatal("gzip upload did not preserve expanded content, size, and checksum")
	}
}

func TestFullSpoolRecoversAfterBackpressure(t *testing.T) {
	root := t.TempDir()
	capture := filepath.Join(root, "capture")
	if err := os.Mkdir(capture, 0o750); err != nil {
		t.Fatal(err)
	}
	events := filepath.Join(capture, "rank-00000-events.jsonl")
	token := filepath.Join(root, "token")
	if err := os.WriteFile(token, []byte(strings.Repeat("x", 32)), 0o600); err != nil {
		t.Fatal(err)
	}
	first := "{\"rank\":0}\n"
	if err := os.WriteFile(events, []byte(first), 0o640); err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	sequences := make(chan uint64, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var segment segmentUpload
		if err := json.NewDecoder(r.Body).Decode(&segment); err != nil {
			http.Error(w, "invalid segment", http.StatusBadRequest)
			return
		}
		attempt := requests.Add(1)
		sequences <- segment.FirstSequence
		if attempt == 1 {
			w.Header().Set("Retry-After", "3")
			http.Error(w, "busy", http.StatusTooManyRequests)
			return
		}
		fmt.Fprintf(w, `{"receipt_id":"receipt-%d","status":"DURABLE","payload_sha256":%q}`, attempt, segment.PayloadSHA256)
	}))
	defer server.Close()
	a, err := newAgent(config{
		CaptureDir: capture, SpoolDir: filepath.Join(root, "spool"), TokenFile: token,
		APIURL: server.URL, ClusterID: "cluster", AttemptID: "attempt", ProducerID: "agent",
		MaxSpoolBytes: defaultSpoolMax,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.collect(); err != nil {
		t.Fatal(err)
	}
	pending := filepath.Join(a.config.SpoolDir, "pending")
	a.config.MaxSpoolBytes, err = directoryBytes(pending, defaultSpoolMax)
	if err != nil {
		t.Fatal(err)
	}
	// Keep room for small changes in the node-budget numbers in the next envelope.
	a.config.MaxSpoolBytes += 64
	if err := os.WriteFile(events, []byte(first+first), 0o640); err != nil {
		t.Fatal(err)
	}
	current := time.Now()
	now := func() time.Time { return current }
	if warning, fatal := a.cycle(now); fatal != nil || !errors.Is(warning, errCollectionPressure) {
		t.Fatalf("expected recoverable spool pressure, warning=%v fatal=%v", warning, fatal)
	}
	if a.state.Files[filepath.Base(events)].Offset != int64(len(first)) {
		t.Fatal("pressure advanced the capture cursor")
	}
	if delay := a.uploadRetryAt.Sub(current); delay != 3*time.Second {
		t.Fatalf("expected server backoff, got %v", delay)
	}
	current = current.Add(2 * time.Second)
	if _, fatal := a.cycle(now); fatal != nil || requests.Load() != 1 {
		t.Fatalf("agent retried before deadline: requests=%d fatal=%v", requests.Load(), fatal)
	}
	current = current.Add(time.Second)
	if _, fatal := a.cycle(now); fatal != nil || requests.Load() != 2 {
		t.Fatalf("pending segment did not drain: requests=%d fatal=%v", requests.Load(), fatal)
	}
	if warning, fatal := a.cycle(now); warning != nil || fatal != nil || requests.Load() != 3 {
		t.Fatalf("collection did not resume: warning=%v fatal=%v requests=%d", warning, fatal, requests.Load())
	}
	for _, expected := range []uint64{0, 0, 1} {
		if actual := <-sequences; actual != expected {
			t.Fatalf("expected sequence %d, got %d", expected, actual)
		}
	}
	if a.uploadBackoff != 0 || !a.uploadRetryAt.IsZero() {
		t.Fatal("successful upload did not reset backoff")
	}
	receipts, err := os.ReadDir(filepath.Join(a.config.SpoolDir, "receipts"))
	if err != nil || len(receipts) != 2 {
		t.Fatalf("expected two durable receipts, got %d: %v", len(receipts), err)
	}
}

func TestRetryAfterDelay(t *testing.T) {
	now := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	for header, expected := range map[string]time.Duration{
		"3":           3 * time.Second,
		"99999999999": maxRetryAfter,
		now.Add(time.Minute).Format(http.TimeFormat):  time.Minute,
		now.Add(-time.Minute).Format(http.TimeFormat): 0,
		"invalid": 0,
	} {
		if actual := retryAfterDelay(header, now); actual != expected {
			t.Errorf("Retry-After %q: got %v, want %v", header, actual, expected)
		}
	}
}

func TestEventCollectionMakesProgressPastBlankWindow(t *testing.T) {
	root := t.TempDir()
	cfg := config{CaptureDir: root, SpoolDir: filepath.Join(root, "spool"),
		ClusterID: "cluster", AttemptID: "attempt", ProducerID: "agent",
		MaxSpoolBytes: defaultSpoolMax, Once: true}
	a, err := newAgent(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const name = "rank-00000-events.jsonl"
	const record = "{\"rank\":0}\n"
	blank := bytes.Repeat([]byte("\n"), maxSegmentBytes)
	if err := os.WriteFile(filepath.Join(root, name), append(blank, record...), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := a.collect(); err != nil {
		t.Fatal(err)
	}
	if a.state.NextSequence["mpi-events"] != 1 ||
		a.state.Files[name].Offset != int64(maxSegmentBytes+len(record)) {
		t.Fatal("blank window pinned the cursor or consumed sequence numbers")
	}
}

func TestEventValidationRejectsOverlongPartialAndNonObject(t *testing.T) {
	for _, input := range [][]byte{bytes.Repeat([]byte("x"), maxRecordBytes+1), []byte("null\n")} {
		if _, _, err := completeNDJSON(input); err == nil {
			t.Fatal("invalid event accepted")
		}
	}
	if payload, count, err := completeNDJSON([]byte("{}\n{")); err != nil ||
		string(payload) != "{}\n" || count != 1 {
		t.Fatalf("valid prefix not retained: %q, %d, %v", payload, count, err)
	}
}

func TestCollectSpoolAndDurableDrain(t *testing.T) {
	root := t.TempDir()
	capture := filepath.Join(root, "capture")
	spool := filepath.Join(root, "spool")
	if err := os.MkdirAll(capture, 0o750); err != nil {
		t.Fatal(err)
	}
	summary := `{"schema_version":2,"complete":true,"capture_state":"finalized"}`
	if err := os.WriteFile(filepath.Join(capture, "rank-00000-summary.json"), []byte(summary), 0o640); err != nil {
		t.Fatal(err)
	}
	events := "{\"record_kind\":\"api_call\",\"rank\":0}\n{\"record_kind\":\"api_call\",\"rank\":0}\n"
	if err := os.WriteFile(filepath.Join(capture, "rank-00000-events.jsonl"), []byte(events), 0o640); err != nil {
		t.Fatal(err)
	}
	tokenPath := filepath.Join(root, "token")
	token := "machine-token-with-at-least-24-characters"
	if err := os.WriteFile(tokenPath, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "Bearer "+token {
			http.Error(response, "unauthorized", http.StatusUnauthorized)
			return
		}
		var segment segmentUpload
		if err := json.NewDecoder(request.Body).Decode(&segment); err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)
			return
		}
		if segment.RecordCount < 1 || segment.PayloadSHA256 == "" {
			http.Error(response, "invalid segment", http.StatusBadRequest)
			return
		}
		if segment.NodeBudget.AgentMemoryBytes <= 0 || segment.NodeBudget.SpoolFreeBytes <= 0 || segment.NodeBudget.MaxSpoolBytes <= 0 {
			http.Error(response, "missing node budget evidence", http.StatusBadRequest)
			return
		}
		index := requests.Add(1)
		response.Header().Set("Content-Type", "application/json")
		response.WriteHeader(http.StatusCreated)
		fmt.Fprintf(response, `{"receipt_id":"receipt-%d","status":"DURABLE","payload_sha256":%q}`, index, segment.PayloadSHA256)
	}))
	defer server.Close()

	instance, err := newAgent(config{
		CaptureDir:    capture,
		SpoolDir:      spool,
		APIURL:        server.URL,
		TokenFile:     tokenPath,
		ClusterID:     "cluster-a",
		AttemptID:     "attempt-1",
		ProducerID:    "agent-1",
		MaxSpoolBytes: defaultSpoolMax,
		Interval:      time.Second,
		Once:          true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := instance.collect(); err != nil {
		t.Fatal(err)
	}
	pending, err := filepath.Glob(filepath.Join(spool, "pending", "*.segment.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 2 {
		t.Fatalf("expected two pending segments, found %d", len(pending))
	}
	if instance.state.NextSequence["rank-summary"] != 1 || instance.state.NextSequence["mpi-events"] != 2 {
		t.Fatalf("unexpected per-stream sequences: %#v", instance.state.NextSequence)
	}
	if err := instance.collect(); err != nil {
		t.Fatal(err)
	}
	pendingAgain, _ := filepath.Glob(filepath.Join(spool, "pending", "*.segment.json"))
	if len(pendingAgain) != 2 {
		t.Fatalf("unchanged capture should not create segments, found %d", len(pendingAgain))
	}
	if err := instance.drain(); err != nil {
		t.Fatal(err)
	}
	pendingAfter, _ := filepath.Glob(filepath.Join(spool, "pending", "*.segment.json"))
	receipts, _ := filepath.Glob(filepath.Join(spool, "receipts", "*.json"))
	if len(pendingAfter) != 0 || len(receipts) != 2 || requests.Load() != 2 {
		t.Fatalf("unexpected drain result: pending=%d receipts=%d requests=%d", len(pendingAfter), len(receipts), requests.Load())
	}
}

func TestTransportSafetyChecks(t *testing.T) {
	if err := validateEndpoint("http://example.com"); err == nil {
		t.Fatal("expected plaintext non-loopback endpoint to be rejected")
	}
	if err := validateEndpoint("https://example.com"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte(strings.Repeat("x", 32)), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := readToken(path); err == nil {
		t.Fatal("expected permissive token file to be rejected")
	}
	secure := filepath.Join(t.TempDir(), "secure-token")
	if err := os.WriteFile(secure, []byte(strings.Repeat("x", 32)), 0o600); err != nil {
		t.Fatal(err)
	}
	link := secure + "-link"
	if err := os.Symlink(secure, link); err != nil {
		t.Fatal(err)
	}
	if _, err := readToken(link); err == nil {
		t.Fatal("expected token symlink to be rejected")
	}
}

func TestDrainRequiresReceiptForPendingPayload(t *testing.T) {
	root := t.TempDir()
	token := filepath.Join(root, "token")
	if err := os.WriteFile(token, []byte(strings.Repeat("x", 32)), 0o600); err != nil {
		t.Fatal(err)
	}
	var attempt atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var segment segmentUpload
		if err := json.NewDecoder(r.Body).Decode(&segment); err != nil {
			http.Error(w, "invalid segment", http.StatusBadRequest)
			return
		}
		id, digest := "receipt-1", segment.PayloadSHA256
		switch attempt.Add(1) {
		case 1:
			digest = strings.Repeat("0", 64)
		case 2:
			id = "invalid receipt id"
		case 3:
			defer fmt.Fprint(w, strings.Repeat(" ", 64*1024))
		}
		fmt.Fprintf(w, `{"receipt_id":%q,"status":"DURABLE","payload_sha256":%q}`, id, digest)
	}))
	defer server.Close()
	a, err := newAgent(config{
		SpoolDir: root, TokenFile: token, APIURL: server.URL, ClusterID: "cluster",
		AttemptID: "attempt", ProducerID: "agent", MaxSpoolBytes: defaultSpoolMax,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.spoolPayload("mpi-events", []byte("{\"rank\":0}\n"), 1, nil); err != nil {
		t.Fatal(err)
	}
	receipt := filepath.Join(root, "receipts", "receipt-1.json")
	for _, want := range []string{"checksum", "durable receipt", "size limit"} {
		if err := a.drain(); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("expected %q rejection, got %v", want, err)
		}
		pending, err := filepath.Glob(filepath.Join(root, "pending", "*.segment.json"))
		if err != nil || len(pending) != 1 {
			t.Fatalf("unverified receipt removed pending segment: %v", err)
		}
		if _, err := os.Stat(receipt); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unverified receipt was persisted: %v", err)
		}
	}
	if err := a.drain(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(receipt); err != nil {
		t.Fatal(err)
	}
	pending, err := filepath.Glob(filepath.Join(root, "pending", "*.segment.json"))
	if err != nil || len(pending) != 0 {
		t.Fatalf("verified receipt did not clear pending segment: %v", err)
	}
}

func TestSpoolAndSummaryBudgets(t *testing.T) {
	root := t.TempDir()
	instance, err := newAgent(config{
		CaptureDir:    root,
		SpoolDir:      filepath.Join(root, "spool"),
		ClusterID:     "cluster-a",
		AttemptID:     "attempt-1",
		ProducerID:    "agent-1",
		MaxSpoolBytes: 32,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := instance.spoolPayload("events", []byte("{\"value\":1}\n"), 1, nil); err == nil || !strings.Contains(err.Error(), "spool quota") {
		t.Fatalf("expected spool quota rejection, got %v", err)
	}
	large := filepath.Join(root, "large-summary.json")
	if err := os.WriteFile(large, []byte(strings.Repeat("x", maxSummaryBytes+1)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readBoundedFile(large, maxSummaryBytes); err == nil {
		t.Fatal("expected oversized summary to be rejected")
	}
}

func TestSummaryReserveProtectsCaptureCursorAndTotalQuota(t *testing.T) {
	root := t.TempDir()
	cfg := config{CaptureDir: root, SpoolDir: filepath.Join(root, "spool"),
		ClusterID: "cluster", AttemptID: "attempt", ProducerID: "agent",
		MaxSpoolBytes: 1800, SummaryReserveBytes: 1000}
	a, err := newAgent(cfg)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("{\"rank\":0}\n")
	if err := a.spoolPayload("mpi-events", payload, 1, nil); err != nil {
		t.Fatal(err)
	}
	const eventFile = "rank-00000-events.jsonl"
	const summaryFile = "rank-00000-summary.json"
	for name, contents := range map[string][]byte{
		eventFile: payload, summaryFile: []byte(`{"schema_version":2,"complete":true}`),
	} {
		if err := os.WriteFile(filepath.Join(root, name), contents, 0o640); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.collect(); !errors.Is(err, errCollectionPressure) {
		t.Fatalf("expected event quota pressure, got %v", err)
	}
	if a.state.NextSequence["rank-summary"] != 1 || a.state.Files[summaryFile].Digest == "" ||
		a.state.Files[eventFile].Offset != 0 || a.state.NextSequence["mpi-events"] != 1 {
		t.Fatalf("summary was skipped or a rejected event advanced: %+v", a.state)
	}
	used, err := directoryBytes(filepath.Join(cfg.SpoolDir, "pending"), 1<<20)
	if err != nil || used <= cfg.MaxSpoolBytes-cfg.SummaryReserveBytes || used > cfg.MaxSpoolBytes {
		t.Fatalf("summary did not use reserved space: bytes=%d err=%v", used, err)
	}
	if err := a.spoolPayload("rank-summary", []byte(strings.Repeat("x", 2000)), 1, nil); !errors.Is(err, errCollectionPressure) {
		t.Fatalf("summary exceeded total quota: %v", err)
	}
	for _, invalid := range []int64{-1, cfg.MaxSpoolBytes} {
		cfg.SummaryReserveBytes = invalid
		if _, err := newAgent(cfg); err == nil {
			t.Fatalf("accepted invalid reserve %d", invalid)
		}
	}
}

func TestNodeAdmissionBudgets(t *testing.T) {
	root := t.TempDir()
	spool := filepath.Join(root, "spool")
	instance, err := newAgent(config{
		CaptureDir:    root,
		SpoolDir:      spool,
		ClusterID:     "cluster-a",
		AttemptID:     "attempt-1",
		ProducerID:    "agent-1",
		MaxSpoolBytes: defaultSpoolMax,
	})
	if err != nil {
		t.Fatal(err)
	}

	instance.config.MaxAgentMemoryBytes = 1
	if err := instance.spoolPayload("events", []byte("{\"value\":1}\n"), 1, nil); err == nil || !strings.Contains(err.Error(), "agent memory budget") {
		t.Fatalf("expected memory budget rejection, got %v", err)
	}
	pending, _ := filepath.Glob(filepath.Join(spool, "pending", "*.segment.json"))
	if len(pending) != 0 {
		t.Fatalf("memory budget rejection should not seal a segment, found %d", len(pending))
	}

	instance.config.MaxAgentMemoryBytes = 0
	instance.config.MinSpoolFreeBytes = int64(^uint64(0) >> 1)
	if err := instance.spoolPayload("events", []byte("{\"value\":1}\n"), 1, nil); err == nil || !strings.Contains(err.Error(), "spool filesystem free budget") {
		t.Fatalf("expected free-space budget rejection, got %v", err)
	}
	pending, _ = filepath.Glob(filepath.Join(spool, "pending", "*.segment.json"))
	if len(pending) != 0 {
		t.Fatalf("free-space budget rejection should not seal a segment, found %d", len(pending))
	}
}
