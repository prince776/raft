package raft

import (
	"github.com/prince776/go-dst-kit/dstbugs"
	"os"
	"path/filepath"
	"testing"
)

// TestFileSS_UnreadableMetaIsNotMissing is 6.22 as an upstream-style test
// on a real disk: a snapshot whose meta.json can't be read (here: no read
// permission; on the bug's path, EIO) must not be listed as if it didn't
// exist. Upstream skips it, List returns no snapshots and no error, and a
// node whose log was compacted past it starts empty. With
// snapshot-read-error-fails on, List fails. On this fork it checks both
// ways: with the fix off (any build without it, upstream's code) it
// asserts the bug reproduces, so the repro can't go stale; with it on, that
// List fails. For upstream, keep only the fixed-side assertion.
func TestFileSS_UnreadableMetaIsNotMissing(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads files without read permission")
	}
	dir := t.TempDir()
	snap, err := NewFileSnapshotStoreWithLogger(dir, 3, newTestLogger(t))
	if err != nil {
		t.Fatal(err)
	}
	_, trans := NewInmemTransport(NewInmemAddr())
	var conf Configuration
	conf.Servers = []Server{{Suffrage: Voter, ID: "a", Address: "a"}}
	sink, err := snap.Create(SnapshotVersionMax, 79, 9, conf, 1, trans)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write([]byte("state")); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	meta := filepath.Join(dir, snapPath, sink.ID(), metaFilePath)
	if err := os.Chmod(meta, 0); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(meta, 0o600)

	snaps, err := snap.List()
	absent := err == nil && len(snaps) == 0
	if fixed := dstbugs.Fix("snapshot-read-error-fails"); fixed && absent {
		t.Fatalf("snapshot %s with an unreadable meta.json was listed as absent (no snapshots, no error): a node compacted past it would start empty", sink.ID())
	} else if !fixed && !absent {
		t.Fatalf("with the fix off, want upstream's behaviour (listed as absent); got %d snapshots, err %v: the repro no longer reproduces", len(snaps), err)
	}
	t.Logf("List: %d snapshots, err %v", len(snaps), err)
}
