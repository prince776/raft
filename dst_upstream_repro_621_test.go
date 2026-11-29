package raft

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dstbugs"
)

// TestRaft_RemovedVoterWithNewestLogLetsClusterElect is 6.21 as an
// upstream-style test, on upstream's test cluster (real goroutines, no
// simulation). Voters {a, b, c}, a leading, add a fourth voter d. Then a
// removes d, and the removal reaches d alone: a and d are cut off from b
// and c first, and a's final replication to a server it removes sends d
// the entry. a is then lost for good. d holds the newest log, the only
// copy of the pending change, but its latest configuration excludes it,
// so runFollower won't let it campaign. b and c, voting by the committed
// configuration {a, b, c, d}, need three votes, so d's, which the
// election restriction denies (their logs are behind d's). No leader is
// ever elected. With removed-voter-campaigns on (and pre-vote on, the
// default), a voter of the committed configuration may campaign while a
// change is pending: d wins with b's and c's votes, commits its own
// removal and steps down, and b or c leads.
//
// The delivery is forced, not raced: d is the only peer a can reach once
// the removal is appended, and the test checks d has it and b and c
// don't before going on.
//
// On this fork it checks both ways: with the fix off (any build without
// it, upstream's code) it asserts no leader is elected over 40 election
// timeouts, so the repro can't go stale; with it on, that one is elected
// within that time. For upstream, keep only the fixed-side assertion.
func TestRaft_RemovedVoterWithNewestLogLetsClusterElect(t *testing.T) {
	conf := inmemConfig(t)
	c := MakeCluster(3, t, conf)
	defer c.Close()
	extra := MakeClusterNoBootstrap(1, t, conf)
	c.Merge(extra)
	c.FullyConnect()
	d := extra.rafts[0]

	a := c.Leader()
	add := a.AddVoter(d.localID, d.localAddr, 0, 0)
	if err := add.Error(); err != nil {
		t.Fatalf("AddVoter: %v", err)
	}
	addIdx := add.Index()
	waitFor := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("test setup: %s never happened", what)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	waitFor("every server committing d's addition", func() bool {
		for _, r := range c.rafts {
			if r.getCommitIndex() < addIdx {
				return false
			}
		}
		return true
	})
	var others []*Raft // b and c
	for _, r := range c.rafts {
		if r != a && r != d {
			others = append(others, r)
		}
	}

	// a and d are cut off from b and c; a removes d, and only d hears it.
	c.Partition([]ServerAddress{a.localAddr, d.localAddr})
	remove := a.RemoveServer(d.localID, 0, 0)
	waitFor("the removal reaching d", func() bool {
		return a.getLastIndex() > addIdx && d.getLastIndex() == a.getLastIndex()
	})
	removeIdx := d.getLastIndex()
	for _, r := range others {
		if last := r.getLastIndex(); last >= removeIdx {
			t.Fatalf("test setup: %s has entry %d (the removal is %d): it should reach d alone", r.localID, last, removeIdx)
		}
	}

	// a is lost for good; b, c and d can reach each other again.
	if err := a.Shutdown().Error(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	_ = remove.Error() // the removal never committed under a
	c.FullyConnect()
	c.Disconnect(a.localAddr)

	live := []*Raft{others[0], others[1], d}
	var elected atomic.Value // the first live server seen becoming leader
	for _, r := range live {
		r := r
		r.RegisterObserver(NewObserver(dst.Chan[Observation]{}, false, func(o *Observation) bool {
			if s, ok := o.Data.(RaftState); ok && s == Leader {
				elected.CompareAndSwap(nil, r.localID)
			}
			return false // only watching: nothing is sent
		}))
		if r.State() == Leader { // before the observer was registered
			elected.CompareAndSwap(nil, r.localID)
		}
	}
	window := 40 * conf.ElectionTimeout
	deadline := time.Now().Add(window)
	for elected.Load() == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	leader := elected.Load()
	if fixed := dstbugs.Fix("removed-voter-campaigns"); fixed && leader == nil {
		t.Fatalf("no leader elected within %v: d (%s) holds the only copy of the removal at %d and won't campaign; b and c need its vote", window, d.localID, removeIdx)
	} else if !fixed && leader != nil {
		t.Fatalf("with the fix off, want upstream's behaviour (no leader, ever); %v was elected: the repro no longer reproduces", leader)
	}
	t.Logf("removal at %d on d (%s) alone; leader elected within %v: %v", removeIdx, d.localID, window, leader)
}
