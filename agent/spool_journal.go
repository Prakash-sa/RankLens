package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

type captureAdvance struct {
	File string     `json:"file"`
	Next fileCursor `json:"next"`
}

type spoolWrite struct {
	Advance  captureAdvance  `json:"advance"`
	Envelope json.RawMessage `json:"envelope"`
}

func lockSpool(directory string) (*os.File, error) {
	if err := os.MkdirAll(directory, 0o750); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(filepath.Join(directory, "agent.lock"), os.O_CREATE|os.O_RDWR, 0o640)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		file.Close()
		return nil, fmt.Errorf("cannot acquire spool lock: %w", err)
	}
	return file, nil
}

func (a *agent) spoolJournalPath() string {
	return filepath.Join(a.config.SpoolDir, "spool-write.json")
}

func (a *agent) segmentPath(upload segmentUpload) string {
	digest := sha256.Sum256([]byte(upload.StreamID))
	name := fmt.Sprintf("%s-%020d-%020d.segment.json", hex.EncodeToString(digest[:4]),
		upload.FirstSequence, upload.LastSequence)
	return filepath.Join(a.config.SpoolDir, "pending", name)
}

func (a *agent) verifyLegacySpoolIdentity(identity spoolIdentity) error {
	entries, err := a.pendingSegments()
	if err != nil {
		return err
	}
	for _, path := range entries {
		content, err := readBoundedFile(path, maxEnvelopeBytes)
		if err != nil {
			return err
		}
		if _, err := decodePendingHeader(content, identity, a.state.TransportEpoch); err != nil {
			return fmt.Errorf("bind legacy spool: %w", err)
		}
	}
	return nil
}

type pendingHeader struct {
	spoolIdentity
	TransportEpoch string `json:"transport_epoch"`
	PayloadSHA256  string `json:"payload_sha256"`
}

func decodePendingHeader(content []byte, identity spoolIdentity, epoch string) (pendingHeader, error) {
	var header pendingHeader
	if err := json.Unmarshal(content, &header); err != nil {
		return header, fmt.Errorf("decode pending segment: %w", err)
	}
	if header.spoolIdentity != identity || header.TransportEpoch != epoch {
		return header, errors.New("pending segment does not match the configured spool identity or transport epoch")
	}
	return header, nil
}

func (a *agent) pendingSegments() ([]string, error) {
	directory := filepath.Join(a.config.SpoolDir, "pending")
	entries, err := os.ReadDir(directory)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".segment.json") {
			paths = append(paths, filepath.Join(directory, entry.Name()))
		}
	}
	return paths, nil
}

func (a *agent) recoverSpoolWrite() error {
	content, err := readBoundedFile(a.spoolJournalPath(), maxEnvelopeBytes+maxRecordBytes)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var entry spoolWrite
	var upload segmentUpload
	if err := json.Unmarshal(content, &entry); err != nil {
		return err
	}
	if len(entry.Envelope) > maxEnvelopeBytes {
		return errors.New("journaled envelope exceeds spool read limit")
	}
	if err := json.Unmarshal(entry.Envelope, &upload); err != nil {
		return err
	}
	return a.finishSpoolWrite(entry, upload)
}

func (a *agent) finishSpoolWrite(entry spoolWrite, upload segmentUpload) error {
	if upload.TransportEpoch != a.state.TransportEpoch ||
		upload.spoolIdentity != *a.state.Identity ||
		upload.StreamID == "" || upload.LastSequence < upload.FirstSequence ||
		upload.LastSequence == ^uint64(0) || entry.Advance.File == "" {
		return errors.New("journaled spool write does not match agent identity or range")
	}
	next := upload.LastSequence + 1
	current := a.state.NextSequence[upload.StreamID]
	if current >= next {
		// State is already durable. The pending segment may have been uploaded
		// and reclaimed since the journal was removed.
		return os.Remove(a.spoolJournalPath())
	}
	if current != upload.FirstSequence {
		return errors.New("journaled spool write does not match next sequence")
	}
	path := a.segmentPath(upload)
	existing, err := readBoundedFile(path, maxEnvelopeBytes)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if err := writeAtomic(path, entry.Envelope, 0o640); err != nil {
			return err
		}
	case err != nil:
		return err
	case !bytes.Equal(existing, entry.Envelope):
		return errors.New("existing spool range conflicts with journaled envelope")
	default:
		if err := syncDirectory(filepath.Dir(path)); err != nil {
			return err
		}
	}
	a.state.NextSequence[upload.StreamID] = next
	a.state.Files[entry.Advance.File] = entry.Advance.Next
	if err := saveState(a.config.SpoolDir, a.state); err != nil {
		return err
	}
	return os.Remove(a.spoolJournalPath())
}
