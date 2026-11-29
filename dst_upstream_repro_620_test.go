package raft

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/prince776/go-dst-kit/dstbugs"
)

// failOnceLogStore is a LogStore whose StoreLogs fails once, when armed:
// an append the disk refused (an fsync EIO, say).
type failOnceLogStore struct {
	LogStore
	failNext atomic.Bool
}

var errStoreFailed = errors.New("store failed (test)")

func (s *failOnceLogStore) StoreLogs(logs []*Log) error {
	if s.failNext.CompareAndSwap(true, false) {
		return errStoreFailed
	}
	return s.LogStore.StoreLogs(logs)
}

// TestRaft_FailedAppendAfterTruncationKeepsLastLogStored is 6.20 as an
// upstream-style test (real goroutines, no simulation): a follower whose
// log conflicts with the leader's deletes the conflicting suffix
// (DeleteRange), then the store of the leader's entries fails. The handler
// returns with lastLog still naming the deleted entries (the "TODO:
// leaving r.getLastLog() in the wrong state if there was a truncation
// above" in appendEntries). The next AppendEntries commits up to
// min(LeaderCommitIndex, lastIndex), into the deleted entries, and
// processLogs panics: "log not found". The test asserts the cause, a last
// index past what the store holds, rather than crash the test binary.
// With truncate-sets-last-log on, lastLog is set to the entry before the
// suffix once it's deleted.
//
// The follower is a lone raft with no configuration, so it never
// campaigns; the test plays the leader by sending it AppendEntries.
//
// On this fork it checks both ways: with the fix off (any build without
// it, upstream's code) it asserts the bug reproduces, so the repro can't
// go stale; with it on, that the last index is one the store holds. For
// upstream, keep only the fixed-side assertion.
func TestRaft_FailedAppendAfterTruncationKeepsLastLogStored(t *testing.T) {
	conf := inmemConfig(t)
	store := NewInmemStore()
	logs := &failOnceLogStore{LogStore: store}
	addr, trans := NewInmemTransport("")
	conf.LocalID = ServerID(addr)
	r, err := NewRaft(conf, &MockFSM{}, logs, store, NewInmemSnapshotStore(), trans)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Shutdown()

	leaderAddr, leaderTrans := NewInmemTransport("")
	leaderTrans.Connect(addr, trans)
	leader := leaderTrans.EncodePeer("leader", leaderAddr)
	appendEntries := func(term, prev, prevTerm uint64, entries []*Log, commit uint64) AppendEntriesResponse {
		t.Helper()
		req := AppendEntriesRequest{
			RPCHeader:         RPCHeader{ProtocolVersion: ProtocolVersionMax, ID: []byte("leader"), Addr: leader},
			Term:              term,
			PrevLogEntry:      prev,
			PrevLogTerm:       prevTerm,
			Entries:           entries,
			LeaderCommitIndex: commit,
		}
		var resp AppendEntriesResponse
		if err := leaderTrans.AppendEntries(conf.LocalID, addr, &req, &resp); err != nil {
			t.Fatalf("AppendEntries: %v", err)
		}
		return resp
	}
	command := func(index, term uint64) *Log {
		return &Log{Index: index, Term: term, Type: LogCommand, Data: []byte("x")}
	}

	// Term 1's leader gives the follower entries 1-5 and commits 1-2.
	if resp := appendEntries(1, 0, 0, []*Log{command(1, 1), command(2, 1), command(3, 1), command(4, 1), command(5, 1)}, 2); !resp.Success {
		t.Fatal("test setup: the follower refused entries 1-5")
	}
	if last := r.getLastIndex(); last != 5 {
		t.Fatalf("test setup: follower's last index %d, want 5", last)
	}

	// Term 2's leader holds a different entry 4: the follower deletes 4-5,
	// then the store of the new entry 4 fails.
	logs.failNext.Store(true)
	if resp := appendEntries(2, 3, 1, []*Log{command(4, 2)}, 2); resp.Success {
		t.Fatal("test setup: the append succeeded although its store failed")
	}
	if logs.failNext.Load() {
		t.Fatal("test setup: the follower never stored the conflicting entry (no truncation happened)")
	}
	stored, err := store.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if stored != 3 {
		t.Fatalf("test setup: the store's last index is %d, want 3 (entries 4-5 deleted)", stored)
	}

	last := r.getLastIndex()
	stale := last > stored
	if fixed := dstbugs.Fix("truncate-sets-last-log"); fixed && stale {
		t.Fatalf("after the failed append, the follower's last index is %d but its store holds only through %d: the next commit names deleted entries (processLogs panics: log not found)", last, stored)
	} else if !fixed && !stale {
		t.Fatalf("with the fix off, want upstream's behaviour (the last index left at the deleted 5); got %d, store through %d: the repro no longer reproduces", last, stored)
	}
	t.Logf("store holds through %d; the follower's last index after the failed append: %d", stored, last)
}
