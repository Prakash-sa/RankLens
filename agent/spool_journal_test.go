package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSpoolIdentityBindingAndLegacyUpgrade(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		name := "bound"
		if legacy {
			name = "legacy"
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			cfg := config{CaptureDir: root, SpoolDir: filepath.Join(root, "spool[1]"),
				ClusterID: "cluster", AttemptID: "attempt", ProducerID: "agent", DeletionGeneration: 4,
				MaxSpoolBytes: defaultSpoolMax}
			a, err := newAgent(cfg)
			if err != nil {
				t.Fatal(err)
			}
			const event = "rank-00000-events.jsonl"
			const line = "{\"rank\":0}\n"
			if err := os.WriteFile(filepath.Join(root, event), []byte(line), 0o640); err != nil {
				t.Fatal(err)
			}
			if err := a.collect(); err != nil {
				t.Fatal(err)
			}
			if legacy {
				oldState := a.state
				oldState.Identity = nil
				if err := saveState(cfg.SpoolDir, oldState); err != nil {
					t.Fatal(err)
				}
			}
			statePath := filepath.Join(cfg.SpoolDir, "state.json")
			before, err := os.ReadFile(statePath)
			if err != nil {
				t.Fatal(err)
			}
			for _, change := range []func(*config){
				func(c *config) { c.ClusterID = "other" },
				func(c *config) { c.AttemptID = "other" },
				func(c *config) { c.ProducerID = "other" },
				func(c *config) { c.DeletionGeneration++ },
			} {
				wrong := cfg
				change(&wrong)
				if _, err := newAgent(wrong); err == nil || !strings.Contains(err.Error(), "spool identity") {
					t.Fatalf("mismatched spool identity was not rejected: %v", err)
				}
			}
			after, err := os.ReadFile(statePath)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatalf("rejected restart changed spool state: %v", err)
			}
			restarted, err := newAgent(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if *restarted.state.Identity != *a.state.Identity || restarted.state.TransportEpoch != a.state.TransportEpoch ||
				restarted.state.Files[event].Offset != int64(len(line)) || restarted.state.NextSequence["mpi-events"] != 1 {
				t.Fatal("matching restart changed the identity, epoch, cursor or sequence")
			}
			if err := os.Remove(a.segmentPath(segmentUpload{StreamID: "mpi-events"})); err != nil {
				t.Fatal(err)
			}
			cfg.AttemptID = "other"
			if _, err := newAgent(cfg); err == nil || !strings.Contains(err.Error(), "spool identity") {
				t.Fatalf("persisted identity was lost after drain: %v", err)
			}
		})
	}
}

func TestSpoolLockPreventsConcurrentWriters(t *testing.T) {
	root := t.TempDir()
	first, err := lockSpool(root)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if second, err := lockSpool(root); err == nil {
		second.Close()
		t.Fatal("a second writer acquired the spool lock")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := lockSpool(root)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
}

func TestRestartCompletesInterruptedSpoolWrite(t *testing.T) {
	for _, stage := range []string{"journal-only", "segment-sealed", "state-saved-and-drained", "conflicting-segment"} {
		t.Run(stage, func(t *testing.T) {
			root := t.TempDir()
			cfg := config{CaptureDir: root, SpoolDir: filepath.Join(root, "spool"),
				ClusterID: "cluster", AttemptID: "attempt", ProducerID: "agent",
				MaxSpoolBytes: defaultSpoolMax}
			a, err := newAgent(cfg)
			if err != nil {
				t.Fatal(err)
			}
			const name = "rank-00000-events.jsonl"
			const line = "{\"rank\":0}\n"
			initial, err := os.ReadFile(filepath.Join(cfg.SpoolDir, "state.json"))
			if err != nil {
				t.Fatal(err)
			}
			mustWrite := func(path string, content []byte) {
				t.Helper()
				if err := writeAtomic(path, content, 0o640); err != nil {
					t.Fatal(err)
				}
			}
			mustRemove := func(path string) {
				t.Helper()
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			}
			capture := filepath.Join(root, name)
			mustWrite(capture, []byte(line))
			if err := a.collect(); err != nil {
				t.Fatal(err)
			}
			segment := a.segmentPath(segmentUpload{StreamID: "mpi-events"})
			envelope, err := os.ReadFile(segment)
			if err != nil {
				t.Fatal(err)
			}
			journal, err := json.Marshal(spoolWrite{
				Advance: captureAdvance{name, a.state.Files[name]}, Envelope: envelope,
			})
			if err != nil {
				t.Fatal(err)
			}
			mustWrite(a.spoolJournalPath(), journal)
			if stage != "state-saved-and-drained" {
				mustWrite(filepath.Join(cfg.SpoolDir, "state.json"), initial)
			}
			if stage == "journal-only" || stage == "state-saved-and-drained" {
				mustRemove(segment)
			}
			if stage == "conflicting-segment" {
				mustWrite(segment, []byte("{}"))
				if _, err := newAgent(cfg); err == nil {
					t.Fatal("conflicting pending bytes must stop recovery")
				}
				return
			}

			// The producer appended after the interruption.
			mustWrite(capture, []byte(line+line))
			restarted, err := newAgent(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if restarted.state.Files[name].Offset != int64(len(line)) ||
				restarted.state.NextSequence["mpi-events"] != 1 {
				t.Fatal("recovered cursor or sequence is incorrect")
			}
			recovered, err := os.ReadFile(segment)
			if stage == "state-saved-and-drained" {
				if !errors.Is(err, os.ErrNotExist) {
					t.Fatal("recovery resurrected an already drained segment")
				}
			} else if err != nil || !bytes.Equal(recovered, envelope) {
				t.Fatalf("recovery changed sealed bytes: %v", err)
			}
			if _, err := os.Stat(restarted.spoolJournalPath()); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("journal was not cleared: %v", err)
			}
			if err := restarted.collect(); err != nil {
				t.Fatal(err)
			}
			if restarted.state.NextSequence["mpi-events"] != 2 ||
				restarted.state.Files[name].Offset != int64(2*len(line)) {
				t.Fatal("appended record was skipped or replayed")
			}
		})
	}
}
