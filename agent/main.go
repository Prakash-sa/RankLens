package main

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	mathrand "math/rand"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	maxRecordBytes   = 1 << 20
	maxSummaryBytes  = 1 << 20
	maxSegmentBytes  = 8 << 20
	maxEnvelopeBytes = 13 << 20
	defaultSpoolMax  = 1 << 30
	maxUploadBackoff = time.Minute
	maxRetryAfter    = 5 * time.Minute
)

var errCollectionPressure = errors.New("collection paused by node budget")
var receiptIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

type config struct {
	CaptureDir          string
	SpoolDir            string
	APIURL              string
	TokenFile           string
	ClusterID           string
	AttemptID           string
	ProducerID          string
	DeletionGeneration  uint64
	Compression         string
	MaxSpoolBytes       int64
	SummaryReserveBytes int64
	MinSpoolFreeBytes   int64
	MaxAgentMemoryBytes int64
	Interval            time.Duration
	Once                bool
}

type fileCursor struct {
	Offset int64  `json:"offset"`
	Digest string `json:"digest,omitempty"`
}

type agentState struct {
	Identity       *spoolIdentity        `json:"identity,omitempty"`
	TransportEpoch string                `json:"transport_epoch"`
	NextSequence   map[string]uint64     `json:"next_sequence_by_stream"`
	Files          map[string]fileCursor `json:"files"`
}

type spoolIdentity struct {
	ClusterID          string `json:"cluster_id"`
	AttemptID          string `json:"attempt_id"`
	ProducerID         string `json:"producer_id"`
	DeletionGeneration uint64 `json:"deletion_generation"`
}

type segmentUpload struct {
	spoolIdentity
	EnvelopeMajor     int                `json:"envelope_major"`
	TransportEpoch    string             `json:"transport_epoch"`
	StreamID          string             `json:"stream_id"`
	FirstSequence     uint64             `json:"first_sequence"`
	LastSequence      uint64             `json:"last_sequence"`
	RecordCount       int                `json:"record_count"`
	Compression       string             `json:"compression"`
	ContentType       string             `json:"content_type"`
	ExpandedSizeBytes int                `json:"expanded_size_bytes"`
	PayloadSHA256     string             `json:"payload_sha256"`
	PayloadBase64     string             `json:"payload_base64"`
	NodeBudget        nodeBudgetSnapshot `json:"node_budget"`
}

type nodeBudgetSnapshot struct {
	AgentMemoryBytes    int64 `json:"agent_memory_bytes"`
	MaxAgentMemoryBytes int64 `json:"max_agent_memory_bytes"`
	SpoolFreeBytes      int64 `json:"spool_free_bytes"`
	MinSpoolFreeBytes   int64 `json:"min_spool_free_bytes"`
	MaxSpoolBytes       int64 `json:"max_spool_bytes"`
}

type durableReceipt struct {
	ReceiptID     string `json:"receipt_id"`
	Status        string `json:"status"`
	PayloadSHA256 string `json:"payload_sha256"`
}

type agent struct {
	config        config
	state         agentState
	client        *http.Client
	uploadRetryAt time.Time
	uploadBackoff time.Duration
}

func randomID() (string, error) {
	value := make([]byte, 16)
	if _, err := rand.Read(value); err != nil {
		return "", err
	}
	return hex.EncodeToString(value), nil
}

func writeAtomic(path string, content []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), ".ranklens-")
	if err != nil {
		return err
	}
	temporaryName := temporary.Name()
	defer os.Remove(temporaryName)
	if err := temporary.Chmod(mode); err != nil {
		temporary.Close()
		return err
	}
	if _, err := temporary.Write(content); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Sync(); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporaryName, path); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func loadOrCreateState(spoolDir string, identity spoolIdentity) (agentState, error) {
	path := filepath.Join(spoolDir, "state.json")
	content, err := os.ReadFile(path)
	if err == nil {
		var state agentState
		if err := json.Unmarshal(content, &state); err != nil {
			return agentState{}, fmt.Errorf("decode state: %w", err)
		}
		if state.TransportEpoch == "" || state.Files == nil || state.NextSequence == nil {
			return agentState{}, errors.New("state is missing required identity")
		}
		if state.Identity != nil && *state.Identity != identity {
			return agentState{}, errors.New("spool identity does not match cluster, attempt, producer, or deletion generation; use the spool directory for this identity")
		}
		return state, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return agentState{}, err
	}
	epoch, err := randomID()
	if err != nil {
		return agentState{}, err
	}
	state := agentState{
		Identity:       &identity,
		TransportEpoch: epoch,
		NextSequence:   map[string]uint64{},
		Files:          map[string]fileCursor{},
	}
	if err := saveState(spoolDir, state); err != nil {
		return agentState{}, err
	}
	return state, nil
}

func saveState(spoolDir string, state agentState) error {
	content, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	content = append(content, '\n')
	return writeAtomic(filepath.Join(spoolDir, "state.json"), content, 0o640)
}

func newAgent(configuration config) (*agent, error) {
	if configuration.Compression == "" {
		configuration.Compression = "identity"
	}
	if configuration.Compression != "identity" && configuration.Compression != "gzip" {
		return nil, errors.New("compression must be identity or gzip")
	}
	if configuration.ClusterID == "" || configuration.AttemptID == "" || configuration.ProducerID == "" {
		return nil, errors.New("cluster, attempt, and producer identities are required")
	}
	if configuration.MaxSpoolBytes <= 0 {
		return nil, errors.New("max spool bytes must be positive")
	}
	if configuration.SummaryReserveBytes < 0 || configuration.SummaryReserveBytes >= configuration.MaxSpoolBytes {
		return nil, errors.New("summary reserve bytes must be nonnegative and smaller than max spool bytes")
	}
	if configuration.MinSpoolFreeBytes < 0 {
		return nil, errors.New("minimum spool free bytes cannot be negative")
	}
	if configuration.MaxAgentMemoryBytes < 0 {
		return nil, errors.New("max agent memory bytes cannot be negative")
	}
	identity := spoolIdentity{
		ClusterID: configuration.ClusterID, AttemptID: configuration.AttemptID,
		ProducerID: configuration.ProducerID, DeletionGeneration: configuration.DeletionGeneration,
	}
	state, err := loadOrCreateState(configuration.SpoolDir, identity)
	if err != nil {
		return nil, err
	}
	instance := &agent{
		config: configuration,
		state:  state,
		client: &http.Client{Timeout: 30 * time.Second},
	}
	legacy := state.Identity == nil
	if legacy {
		if err := instance.verifyLegacySpoolIdentity(identity); err != nil {
			return nil, err
		}
		instance.state.Identity = &identity
	}
	if err := instance.recoverSpoolWrite(); err != nil {
		return nil, fmt.Errorf("recover spool write: %w", err)
	}
	if legacy {
		if err := saveState(configuration.SpoolDir, instance.state); err != nil {
			return nil, fmt.Errorf("bind legacy spool identity: %w", err)
		}
	}
	return instance, nil
}

func agentMemoryBytes() int64 {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	if stats.Sys > uint64(^uint(0)>>1) {
		return int64(^uint(0) >> 1)
	}
	return int64(stats.Sys)
}

func filesystemAvailableBytes(path string) (int64, error) {
	var stats syscall.Statfs_t
	if err := syscall.Statfs(path, &stats); err != nil {
		return 0, err
	}
	free := uint64(stats.Bavail) * uint64(stats.Bsize)
	if free > uint64(^uint(0)>>1) {
		return int64(^uint(0) >> 1), nil
	}
	return int64(free), nil
}

func (a *agent) measureNodeBudgets() (nodeBudgetSnapshot, error) {
	snapshot := nodeBudgetSnapshot{
		AgentMemoryBytes:    agentMemoryBytes(),
		MaxAgentMemoryBytes: a.config.MaxAgentMemoryBytes,
		MinSpoolFreeBytes:   a.config.MinSpoolFreeBytes,
		MaxSpoolBytes:       a.config.MaxSpoolBytes,
	}
	free, err := filesystemAvailableBytes(a.config.SpoolDir)
	if err != nil {
		return snapshot, fmt.Errorf("measure spool filesystem free space: %w", err)
	}
	snapshot.SpoolFreeBytes = free
	return snapshot, nil
}

func (a *agent) enforceNodeBudgets() (nodeBudgetSnapshot, error) {
	snapshot, err := a.measureNodeBudgets()
	if err != nil {
		return snapshot, err
	}
	if a.config.MaxAgentMemoryBytes > 0 {
		if snapshot.AgentMemoryBytes > a.config.MaxAgentMemoryBytes {
			return snapshot, fmt.Errorf("%w: agent memory budget exceeded: used=%d limit=%d", errCollectionPressure, snapshot.AgentMemoryBytes, a.config.MaxAgentMemoryBytes)
		}
	}
	if a.config.MinSpoolFreeBytes > 0 {
		if snapshot.SpoolFreeBytes < a.config.MinSpoolFreeBytes {
			return snapshot, fmt.Errorf("%w: spool filesystem free budget violated: free=%d required=%d", errCollectionPressure, snapshot.SpoolFreeBytes, a.config.MinSpoolFreeBytes)
		}
	}
	return snapshot, nil
}

func (a *agent) spoolPayload(streamID string, payload []byte, records int, cursor *captureAdvance) error {
	if records <= 0 || len(payload) == 0 {
		return nil
	}
	if len(payload) > maxSegmentBytes {
		return errors.New("sealed segment exceeds 8 MiB admission budget")
	}
	nodeBudget, err := a.enforceNodeBudgets()
	if err != nil {
		return err
	}
	digest := sha256.Sum256(payload)
	wirePayload, compression := payload, "identity"
	if a.config.Compression == "gzip" {
		var compressed bytes.Buffer
		writer, err := gzip.NewWriterLevel(&compressed, gzip.BestSpeed)
		if err != nil {
			return err
		}
		if _, err := writer.Write(payload); err != nil {
			return err
		}
		if err := writer.Close(); err != nil {
			return err
		}
		if compressed.Len() < len(payload) {
			wirePayload, compression = compressed.Bytes(), "gzip"
		}
	}
	first := a.state.NextSequence[streamID]
	last := first + uint64(records) - 1
	upload := segmentUpload{
		spoolIdentity:     *a.state.Identity,
		EnvelopeMajor:     2,
		TransportEpoch:    a.state.TransportEpoch,
		StreamID:          streamID,
		FirstSequence:     first,
		LastSequence:      last,
		RecordCount:       records,
		Compression:       compression,
		ContentType:       "application/x-ndjson",
		ExpandedSizeBytes: len(payload),
		PayloadSHA256:     hex.EncodeToString(digest[:]),
		PayloadBase64:     base64.StdEncoding.EncodeToString(wirePayload),
		NodeBudget:        nodeBudget,
	}
	encoded, err := json.Marshal(upload)
	if err != nil {
		return err
	}
	path := a.segmentPath(upload)
	if existing, err := readBoundedFile(path, maxEnvelopeBytes); err == nil {
		if !bytes.Equal(existing, encoded) {
			return errors.New("existing spool range has different content")
		}
	} else if errors.Is(err, os.ErrNotExist) {
		limit := a.config.MaxSpoolBytes
		if streamID != "rank-summary" {
			limit -= a.config.SummaryReserveBytes
		}
		used, err := directoryBytes(filepath.Join(a.config.SpoolDir, "pending"), limit)
		if err != nil {
			return err
		}
		size := int64(len(encoded))
		if size > limit-used && size <= limit && a.config.Once && a.config.APIURL != "" {
			// Keep the current capture window and cursor. A successful drain
			// can free capacity, even when the rest of the capture cannot fit.
			if err := a.drain(); err != nil {
				return fmt.Errorf("upload pending segments to free spool capacity: %w", err)
			}
			used, err = directoryBytes(filepath.Join(a.config.SpoolDir, "pending"), limit)
			if err != nil {
				return err
			}
		}
		if size > limit-used {
			return fmt.Errorf("%w: spool quota exceeded: stream=%s used=%d limit=%d", errCollectionPressure, streamID, used, limit)
		}
	} else {
		return err
	}
	if cursor != nil {
		entry := spoolWrite{Advance: *cursor, Envelope: encoded}
		journal, err := json.Marshal(entry)
		if err != nil {
			return err
		}
		if err := writeAtomic(a.spoolJournalPath(), journal, 0o640); err != nil {
			return err
		}
		return a.finishSpoolWrite(entry, upload)
	}
	if err := writeAtomic(path, encoded, 0o640); err != nil {
		return err
	}
	a.state.NextSequence[streamID] = last + 1
	return nil
}

func directoryBytes(path string, limit int64) (int64, error) {
	entries, err := os.ReadDir(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var total int64
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return 0, err
		}
		if info.Size() > limit-total {
			return limit, nil
		}
		total += info.Size()
	}
	return total, nil
}

func readBoundedFile(path string, limit int64) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	content, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(content)) > limit {
		return nil, fmt.Errorf("%s exceeds %d-byte limit", filepath.Base(path), limit)
	}
	return content, nil
}

func compactSummary(path string, content []byte) ([]byte, error) {
	var summary map[string]any
	if err := json.Unmarshal(content, &summary); err != nil {
		return nil, fmt.Errorf("invalid summary %s: %w", filepath.Base(path), err)
	}
	record := map[string]any{
		"record_kind": "rank_summary_file",
		"source_file": filepath.Base(path),
		"payload":     summary,
	}
	encoded, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	return append(encoded, '\n'), nil
}

func completeNDJSON(content []byte) ([]byte, int, error) {
	lastNewline := bytes.LastIndexByte(content, '\n')
	if len(content)-lastNewline-1 > maxRecordBytes {
		return nil, 0, errors.New("unterminated event record exceeds 1 MiB")
	}
	if lastNewline < 0 {
		return nil, 0, nil
	}
	complete := content[:lastNewline+1]
	count := 0
	for remaining := complete; len(remaining) > 0; {
		var line []byte
		line, remaining, _ = bytes.Cut(remaining, []byte{'\n'})
		if len(line) > maxRecordBytes {
			return nil, 0, errors.New("event record exceeds 1 MiB")
		}
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		if line[0] != '{' || !json.Valid(line) {
			return nil, 0, errors.New("event record must be a JSON object")
		}
		count++
	}
	return complete, count, nil
}

func (a *agent) collectEvents(path string, cursor fileCursor) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	name := filepath.Base(path)
	end := info.Size()
	if end < cursor.Offset {
		return fmt.Errorf("capture file %s was truncated; refusing identity reuse", name)
	}
	for cursor.Offset < end {
		remaining := end - cursor.Offset
		window := min(int64(maxSegmentBytes), remaining)
		content, err := io.ReadAll(io.NewSectionReader(file, cursor.Offset, window))
		if err != nil {
			return err
		}
		if int64(len(content)) != window {
			return fmt.Errorf("capture file %s was truncated during collection", name)
		}
		payload, records, err := completeNDJSON(content)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if len(payload) == 0 {
			// The producer has not yet finished the last record.
			break
		}
		cursor.Offset += int64(len(payload))
		if records == 0 {
			// Blank lines do not use sequence numbers, but must not pin
			// the cursor at the start of an otherwise empty window.
			a.state.Files[name] = cursor
			if err := saveState(a.config.SpoolDir, a.state); err != nil {
				return err
			}
		} else if err := a.spoolPayload("mpi-events", payload, records, &captureAdvance{name, cursor}); err != nil {
			return err
		}
		if !a.config.Once || window == remaining {
			break
		}
	}
	return nil
}

func (a *agent) collect() error {
	entries, err := os.ReadDir(a.config.CaptureDir)
	if err != nil {
		return err
	}
	if a.config.SummaryReserveBytes > 0 {
		// ReadDir already sorts names. Keep that order within each class so
		// existing capture cursors remain deterministic.
		sort.SliceStable(entries, func(i, j int) bool {
			return strings.HasSuffix(entries[i].Name(), "-summary.json") &&
				!strings.HasSuffix(entries[j].Name(), "-summary.json")
		})
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		path := filepath.Join(a.config.CaptureDir, name)
		cursor := a.state.Files[name]
		switch {
		case strings.HasSuffix(name, "-summary.json"):
			content, err := readBoundedFile(path, maxSummaryBytes)
			if err != nil {
				return err
			}
			digest := sha256.Sum256(content)
			rendered := hex.EncodeToString(digest[:])
			if cursor.Digest == rendered {
				continue
			}
			payload, err := compactSummary(path, content)
			if err != nil {
				return err
			}
			cursor.Digest = rendered
			if err := a.spoolPayload("rank-summary", payload, 1, &captureAdvance{name, cursor}); err != nil {
				return err
			}
		case strings.HasSuffix(name, "-events.jsonl"):
			if err := a.collectEvents(path, cursor); err != nil {
				return err
			}
		}
	}
	return nil
}

func readToken(path string) (string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return "", errors.New("token path must be a regular file, not a link")
	}
	if info.Mode().Perm()&0o077 != 0 {
		return "", errors.New("token file must not be accessible by group or other users")
	}
	content, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(content))
	if len(token) < 24 {
		return "", errors.New("machine token is too short")
	}
	return token, nil
}

func validateEndpoint(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" {
		return errors.New("invalid API URL")
	}
	if parsed.Scheme == "https" {
		return nil
	}
	host := parsed.Hostname()
	if parsed.Scheme == "http" && (host == "127.0.0.1" || host == "localhost" || host == "::1") {
		return nil
	}
	return errors.New("non-loopback API endpoints require HTTPS")
}

type uploadRejected struct {
	status     int
	retryAfter string
}

func (e *uploadRejected) Error() string {
	return fmt.Sprintf("ingest returned HTTP %d; pending segment retained", e.status)
}

func retryAfterDelay(value string, now time.Time) time.Duration {
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil {
		return time.Duration(min(seconds, uint64(maxRetryAfter/time.Second))) * time.Second
	}
	if when, err := http.ParseTime(value); err == nil {
		return min(maxRetryAfter, max(0, when.Sub(now)))
	}
	return 0
}

func (a *agent) cycle(now func() time.Time) (warning, fatal error) {
	collectionErr := a.collect()
	if collectionErr != nil && !errors.Is(collectionErr, errCollectionPressure) {
		return nil, collectionErr
	}
	if !a.config.Once && now().Before(a.uploadRetryAt) {
		return nil, nil
	}
	uploadErr := a.drain()
	if a.config.Once {
		return nil, errors.Join(collectionErr, uploadErr)
	}
	if uploadErr == nil {
		a.uploadBackoff = 0
		a.uploadRetryAt = time.Time{}
	} else {
		a.uploadBackoff = min(maxUploadBackoff, max(time.Second, 2*a.uploadBackoff))
		// Equal jitter limits synchronized retries while keeping delay bounded.
		delay := a.uploadBackoff/2 + time.Duration(mathrand.Int63n(int64(a.uploadBackoff/2)))
		var rejected *uploadRejected
		failedAt := now()
		if errors.As(uploadErr, &rejected) {
			delay = max(delay, retryAfterDelay(rejected.retryAfter, failedAt))
		}
		a.uploadRetryAt = failedAt.Add(delay)
	}
	return errors.Join(collectionErr, uploadErr), nil
}

func (a *agent) drain() error {
	if a.config.APIURL == "" {
		return nil
	}
	if err := validateEndpoint(a.config.APIURL); err != nil {
		return err
	}
	token, err := readToken(a.config.TokenFile)
	if err != nil {
		return err
	}
	entries, err := a.pendingSegments()
	if err != nil {
		return err
	}
	for _, path := range entries {
		content, err := readBoundedFile(path, maxEnvelopeBytes)
		if err != nil {
			return err
		}
		expected, err := decodePendingHeader(content, *a.state.Identity, a.state.TransportEpoch)
		if err != nil {
			return err
		}
		digest, err := hex.DecodeString(expected.PayloadSHA256)
		if err != nil || len(digest) != sha256.Size {
			return errors.New("pending segment does not declare a valid checksum")
		}
		request, err := http.NewRequest(http.MethodPost, strings.TrimRight(a.config.APIURL, "/")+"/v1/segments", bytes.NewReader(content))
		if err != nil {
			return err
		}
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-Request-ID", a.state.TransportEpoch+":"+filepath.Base(path))
		response, err := a.client.Do(request)
		if err != nil {
			return err
		}
		const maxReceiptBytes = 64 * 1024
		body, readErr := io.ReadAll(io.LimitReader(response.Body, maxReceiptBytes+1))
		response.Body.Close()
		if readErr != nil {
			return readErr
		}
		if response.StatusCode != http.StatusCreated && response.StatusCode != http.StatusOK {
			return &uploadRejected{status: response.StatusCode, retryAfter: response.Header.Get("Retry-After")}
		}
		if len(body) > maxReceiptBytes {
			return errors.New("ingest receipt exceeds the response size limit")
		}
		var receipt durableReceipt
		if err := json.Unmarshal(body, &receipt); err != nil || receipt.Status != "DURABLE" ||
			!receiptIDPattern.MatchString(receipt.ReceiptID) {
			return errors.New("ingest response did not contain a durable receipt")
		}
		if receipt.PayloadSHA256 != expected.PayloadSHA256 {
			return errors.New("ingest receipt checksum did not match the pending segment")
		}
		receiptPath := filepath.Join(a.config.SpoolDir, "receipts", receipt.ReceiptID+".json")
		if err := writeAtomic(receiptPath, append(body, '\n'), 0o640); err != nil {
			return err
		}
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	configuration := config{}
	flag.StringVar(&configuration.CaptureDir, "capture-dir", "", "RankLens capture directory")
	flag.StringVar(&configuration.SpoolDir, "spool-dir", "", "private durable spool directory")
	flag.StringVar(&configuration.APIURL, "api-url", "", "enterprise API base URL; empty keeps data local")
	flag.StringVar(&configuration.TokenFile, "token-file", "", "0600 machine token file")
	flag.StringVar(&configuration.ClusterID, "cluster-id", "", "registered cluster identity")
	flag.StringVar(&configuration.AttemptID, "attempt-id", "", "reconciled scheduler-attempt identity")
	flag.StringVar(&configuration.ProducerID, "producer-id", "", "registered node-agent identity")
	flag.Uint64Var(&configuration.DeletionGeneration, "deletion-generation", 0, "current attempt deletion generation")
	flag.StringVar(&configuration.Compression, "compression", "identity", "telemetry encoding: identity or gzip when smaller")
	flag.Int64Var(&configuration.MaxSpoolBytes, "max-spool-bytes", defaultSpoolMax, "maximum pending spool bytes")
	flag.Int64Var(&configuration.SummaryReserveBytes, "summary-reserve-bytes", 0, "pending spool bytes reserved for rank summaries")
	flag.Int64Var(&configuration.MinSpoolFreeBytes, "min-spool-free-bytes", 0, "minimum filesystem free bytes required before sealing a segment")
	flag.Int64Var(&configuration.MaxAgentMemoryBytes, "max-agent-memory-bytes", 0, "maximum Go runtime memory bytes allowed before sealing a segment; 0 disables the check")
	flag.DurationVar(&configuration.Interval, "interval", time.Second, "collection and replay interval")
	flag.BoolVar(&configuration.Once, "once", false, "collect and replay once, then exit")
	flag.Parse()
	if configuration.CaptureDir == "" || configuration.SpoolDir == "" || configuration.Interval < 100*time.Millisecond {
		fmt.Fprintln(os.Stderr, "capture-dir, spool-dir, and interval >=100ms are required")
		os.Exit(2)
	}
	lock, err := lockSpool(configuration.SpoolDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer lock.Close()
	instance, err := newAgent(configuration)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	for {
		warning, fatal := instance.cycle(time.Now)
		if fatal != nil {
			fmt.Fprintln(os.Stderr, fatal)
			os.Exit(1)
		}
		if warning != nil {
			fmt.Fprintln(os.Stderr, warning)
		}
		if configuration.Once {
			return
		}
		time.Sleep(configuration.Interval)
	}
}
