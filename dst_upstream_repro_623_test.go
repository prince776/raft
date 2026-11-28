package raft

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dstbugs"
)

// gatedFSM is a MockFSM whose snapshots, once armed, block in Persist
// until released: a local snapshot that is slow to write.
type gatedFSM struct {
	*MockFSM
	mu      sync.Mutex
	gate    chan struct{} // nil: Persist doesn't block
	started chan struct{} // closed when a gated Persist begins
}

func (f *gatedFSM) Underlying() FSM { return f.MockFSM }

// arm makes the next snapshot's Persist block until release.
func (f *gatedFSM) arm() (started <-chan struct{}, release func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gate, f.started = make(chan struct{}), make(chan struct{})
	gate := f.gate
	return f.started, func() { close(gate) }
}

func (f *gatedFSM) Snapshot() (FSMSnapshot, error) {
	s, err := f.MockFSM.Snapshot()
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gate == nil {
		return s, nil
	}
	g := &gatedSnapshot{FSMSnapshot: s, gate: f.gate, started: f.started}
	f.gate, f.started = nil, nil
	return g, nil
}

type gatedSnapshot struct {
	FSMSnapshot
	gate, started chan struct{}
}

func (s *gatedSnapshot) Persist(sink SnapshotSink) error {
	close(s.started)
	<-s.gate
	return s.FSMSnapshot.Persist(sink)
}

// TestRaft_LocalSnapshotDoesNotRewindInstalledOne is 6.23 as an
// upstream-style test, on upstream's test cluster (real goroutines, no
// simulation): a follower's local snapshot is slow to persist; meanwhile
// the leader installs a newer snapshot on it; when the local one
// completes, takeSnapshot sets the last snapshot to its own, older index
// unconditionally, so the last snapshot goes backwards while the log
// was compacted through the installed one. (Once that node leads, a
// follower needing an entry between the two can't get it: the leader
// resends its snapshot forever.) With snapshot-index-only-advances on,
// a completed snapshot only moves the last snapshot forward.
//
// On this fork it checks both ways: with the fix off (any build without
// it, upstream's code) it asserts the bug reproduces, so the repro can't
// go stale; with it on, that the index holds. For upstream, keep only the
// fixed-side assertion.
func TestRaft_LocalSnapshotDoesNotRewindInstalledOne(t *testing.T) {
	conf := inmemConfig(t)
	conf.TrailingLogs = 0            // a snapshot compacts the whole log behind it
	conf.SnapshotThreshold = 1 << 40 // only the test's snapshots
	conf.SnapshotInterval = time.Hour
	var fsms []*gatedFSM
	c := MakeClusterCustom(t, &MakeClusterOpts{Peers: 3, Bootstrap: true, Conf: conf, MakeFSMFunc: func() FSM {
		f := &gatedFSM{MockFSM: &MockFSM{}}
		fsms = append(fsms, f)
		return f
	}})
	defer c.Close()

	apply := func(n int) {
		leader := c.Leader()
		for i := 0; i < n; i++ {
			if err := leader.Apply([]byte(fmt.Sprintf("entry %d", i)), time.Second).Error(); err != nil {
				t.Fatalf("apply: %v", err)
			}
		}
	}
	apply(10)
	c.WaitForReplication(10)

	// A follower starts a local snapshot that blocks while persisting.
	f := c.Followers()[0]
	started, release := fsms[c.IndexOf(f)].arm()
	done := make(chan error, 1)
	go func() { done <- f.Snapshot().Error() }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the follower's snapshot never started persisting")
	}
	local := f.getLastApplied() // what the local snapshot covers (nothing newer was applied since)

	// Cut it off; the others go on, snapshot and compact their logs, so
	// whichever leads must install its snapshot on the follower.
	c.Disconnect(f.localAddr)
	apply(10)
	var installed uint64
	for _, r := range c.rafts {
		if r == f {
			continue
		}
		for {
			err := r.Snapshot().Error()
			if err == nil || err == ErrNothingNewToSnapshot {
				break
			}
			time.Sleep(10 * time.Millisecond) // e.g. not applied yet
		}
		if idx, _ := r.getLastSnapshot(); idx > installed {
			installed = idx
		}
	}
	if installed <= local {
		t.Fatalf("the cluster's snapshot (%d) isn't newer than the follower's local one (%d)", installed, local)
	}
	c.FullyConnect()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if idx, _ := f.getLastSnapshot(); idx >= installed {
			break
		}
		if time.Now().After(deadline) {
			idx, _ := f.getLastSnapshot()
			t.Fatalf("the leader's snapshot %d was never installed on the follower (its last snapshot: %d)", installed, idx)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// The local snapshot completes, after the install.
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Logf("the follower's local snapshot: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the follower's local snapshot never completed")
	}
	last, _ := f.getLastSnapshot()
	rewound := last < installed
	if fixed := dstbugs.Fix("snapshot-index-only-advances"); fixed && rewound {
		t.Fatalf("the follower's last snapshot went back from %d (installed from the leader) to %d (its own, completed after)", installed, last)
	} else if !fixed && !rewound {
		t.Fatalf("with the fix off, want upstream's behaviour (the last snapshot set back to the local %d); got %d, installed %d: the repro no longer reproduces", local, last, installed)
	}
	t.Logf("local snapshot at %d, installed %d, last snapshot after the local one completed: %d", local, installed, last)
}
