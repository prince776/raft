<!-- DRAFTS for hashicorp/raft. Not posted; Prince decides. One section per
     issue or comment. Each was found by deterministic simulation on the
     prince776/raft fork (branch dst); DST.md section 6 has the full traces. -->

# Drafts for 6.19–6.23

| | Kind | Upstream state | Draft |
|---|---|---|---|
| 6.19 | availability (power loss) | issue #744, open PR #745 | a comment on #745 |
| 6.20 | availability (panic) | a 2016 TODO in the code, never filed | an issue |
| 6.21 | liveness | relates to open #635 | an issue (a design question) |
| 6.22 | safety | not filed | an issue, with a test that fails on upstream |
| 6.23 | liveness | not filed | an issue |

---

## 6.19: a comment on PR #745

> Confirming this from deterministic simulation with a disk that may keep
> a directory change without an earlier one (POSIX allows it): a power
> loss kept the renamed snapshot directory but dropped `state.bin` and
> `meta.json`, raft skipped the snapshot, and with the log already
> compacted past it the node couldn't start. Syncing the snapshot
> directory before the rename, as this PR does, fixes those seeds.
>
> One more spot with the same gap: `NewFileSnapshotStore`'s `MkdirAll`
> of `<base>/snapshots` isn't synced into its parent either. A crash right
> after creating the store dropped the directory on one seed (the next
> snapshot's `Create` then fails). Syncing the parents after `MkdirAll`
> closed it.

---

## 6.20: a failed append after a truncation leaves lastLog naming deleted entries (panic)

### Summary

In `appendEntries`, a follower whose log conflicts with the leader's
deletes the conflicting suffix (`DeleteRange`), then stores the leader's
entries with `StoreLogs`. If `StoreLogs` fails, the handler returns, and
`lastLog` still names the old last index: entries that no longer exist.
The code says so:

```go
// TODO: leaving r.getLastLog() in the wrong state if there was a truncation above
```

(added in 9c5c0a3, 2016). The next AppendEntries commits up to
`min(LeaderCommitIndex, lastIndex)`, which names deleted entries, and
`processLogs` panics:

```
[ERROR] n4: failed to get log: index=23 error="log not found"
panic: log not found   (processLogs: panic(err))
```

### Sequence

1. Follower `n4` has entries 1–25; entries 23–25 conflict with the new
   leader's.
2. The leader's AppendEntries arrives: `n4` deletes 23–25, then
   `StoreLogs` fails (an fsync EIO: `sync raft.log: input/output error`).
3. `lastLog` is still 25. The next AppendEntries carries a
   `LeaderCommitIndex` of 23 or more, `n4` commits up to it, and
   `processLogs` asks for entry 23.

No crash is involved: only one failed fsync.

### Proposed fix

After a successful `DeleteRange`, set `lastLog` to the entry before the
deleted suffix, before storing the new entries:

```go
if err := r.logs.DeleteRange(entry.Index, lastLogIdx); err != nil { ... }
// The suffix is gone: lastLog must not name it, whether or not the
// StoreLogs below succeeds.
prevTerm := a.PrevLogTerm
if i > 0 {
	prevTerm = a.Entries[i-1].Term
}
r.setLastLog(entry.Index-1, prevTerm)
```

(`i` is the position of `entry` in `a.Entries`.)

### A test that fails on upstream

A lone raft with no configuration (so it never campaigns) plays the
follower; the test plays the leader, sending AppendEntries over an
in-memory transport. Its log store's `StoreLogs` fails once, on cue.
Entries 1–5 (term 1) are stored; then a term-2 entry 4 conflicts, 4–5 are
deleted, and the store fails. On upstream the last index stays 5 while the
store holds through 3 (in 20 runs of 20); with the fix it is 3. The test
checks the cause rather than the panic, which would crash the test binary.
Imports: `errors`, `sync/atomic`, `testing`.

```go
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

// TestRaft_FailedAppendAfterTruncationKeepsLastLogStored: a follower whose
// log conflicts with the leader's deletes the conflicting suffix
// (DeleteRange), then the store of the leader's entries fails. The handler
// returns with lastLog still naming the deleted entries (the "TODO:
// leaving r.getLastLog() in the wrong state if there was a truncation
// above" in appendEntries). The next AppendEntries commits up to
// min(LeaderCommitIndex, lastIndex), into the deleted entries, and
// processLogs panics: "log not found". The test asserts the cause, a last
// index past what the store holds, rather than crash the test binary.
// With the fix, lastLog is set to the entry before the suffix once it's
// deleted.
//
// The follower is a lone raft with no configuration, so it never
// campaigns; the test plays the leader by sending it AppendEntries.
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

	if last := r.getLastIndex(); last > stored {
		t.Fatalf("after the failed append, the follower's last index is %d but its store holds only through %d: the next commit names deleted entries (processLogs panics: log not found)", last, stored)
	}
}
```

---

## 6.21: a voter that a pending change removes holds the only copy of it, and won't campaign: no leader, ever

### Summary

`runFollower` refuses to start an election on a node that isn't a voter
in its **latest** configuration. While a removal is uncommitted, the
removed voter may hold the newest log, the only copy of the change, and
the other voters can't win without its vote. It never campaigns; the
others are refused by the election restriction. The cluster stays
leaderless for good.

This is the branch #635 asks about; #635 names no failure. Here is one.

### Sequence

Voters `{n0, n1, n2}`, `n1` leading:

1. `AddVoter(n5)` commits: `{n0, n1, n2, n5}`.
2. `RemoveServer(n5)`: `n1` appends `{n0, n1, n2}` at index 22, and
   replicates it to `n5` only.
3. `n1` is lost for good.
4. `n5` has the newest log (22), but its latest configuration excludes it:

   ```
   [WARN]  n5: not part of stable configuration, aborting election
   ```

5. `n0` (log 20) and `n2` (further behind) campaign. Under the committed
   configuration, four voters with `n1` gone, they need three votes, so
   `n5`'s, and `n5` refuses each of them (their logs are behind its log).

### Proposed fix (a question for the maintainers)

Raft already lets a leader that a pending configuration removes go on
leading until the change commits. The same reasoning lets a voter of the
**committed** configuration campaign while a change is pending. Votes are
still counted by its latest configuration, so single-server changes'
overlapping majorities keep one leader per term:

```go
removedPending := !r.preVoteDisabled &&
	r.configurations.latestIndex != r.configurations.committedIndex &&
	hasVote(r.configurations.committed, r.localID)
if !hasVote(r.configurations.latest, r.localID) && !removedPending {
	// not part of a stable configuration: don't campaign
}
```

`n5` then wins with `n0`'s and `n2`'s votes, commits its own removal and
steps down.

The pre-vote condition matters. Without it, a server removed long ago,
which never learned that its removal committed, campaigns forever with
rising terms and deposes every leader (dissertation §4.2.3). With pre-vote
on, that server's stale log gets its pre-votes refused and it raises no
terms. Meanwhile `n5`, whose log is the newest, wins its pre-vote. With
pre-vote off, the hazard in this issue stays as it is today.

In simulation, 1000 seeds with this change and every other fix on: none
failing. Found only by guided exploration (forking from rare states); a
plain 1000-seed sweep never reached it.

### A test that fails on upstream

On upstream's own test cluster (`MakeCluster`, real goroutines). The
delivery is forced, not raced: once `a` and `d` are cut off from `b` and
`c`, `a`'s `RemoveServer(d)` can reach only `d` (the final replication to
a server being removed), and the test checks `d` has the entry and `b`
and `c` don't before shutting `a` down. On upstream no leader is elected
in 40 election timeouts (in 20 runs of 20); with the fix `d` is elected
first in every run (each whole test took under 0.9 s). Imports:
`sync/atomic`, `testing`, `time`.

```go
// TestRaft_RemovedVoterWithNewestLogLetsClusterElect: voters {a, b, c},
// a leading, add a fourth voter d. Then a removes d, and the removal
// reaches d alone: a and d are cut off from b and c first, and a's final
// replication to a server it removes sends d the entry. a is then lost
// for good. d holds the newest log, the only copy of the pending change,
// but its latest configuration excludes it, so runFollower won't let it
// campaign. b and c, voting by the committed
// configuration {a, b, c, d}, need three votes, so d's, which the
// election restriction denies (their logs are behind d's). No leader is
// ever elected. With the fix (pre-vote on, the default), a voter of the
// committed configuration may campaign while a change is pending: d wins
// with b's and c's votes, commits its own removal and steps down, and b
// or c leads.
//
// The delivery is forced, not raced: d is the only peer a can reach once
// the removal is appended, and the test checks d has it and b and c
// don't before going on.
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
		r.RegisterObserver(NewObserver(nil, false, func(o *Observation) bool {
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
	if elected.Load() == nil {
		t.Fatalf("no leader elected within %v: d (%s) holds the only copy of the removal at %d and won't campaign; b and c need its vote", window, d.localID, removeIdx)
	}
}
```

---

## 6.22: a transient read error on a snapshot's metadata makes raft forget the snapshot; an empty node then votes away committed entries

### Summary

`FileSnapshotStore.getSnapshots` skips any snapshot whose `meta.json` it
can't read, whatever the error, as if the snapshot didn't exist. That's
right for an incomplete snapshot (missing or malformed `meta.json`). It's
wrong for a read that failed: EIO, EACCES, EMFILE. If the log was
compacted past that snapshot, the node restarts with an empty log and only
its term, and its vote can elect a leader that lacks committed entries.

### Sequence

1. `n0` takes snapshot 9-79 and compacts its log through 79; its log is
   now empty.
2. `n0` restarts; reading `9-79/meta.json` fails with EIO. `getSnapshots`
   logs it and skips the snapshot, and `List` returns no snapshots and no
   error.
3. `n0` starts empty. It votes for `n1`, which lacks committed entries
   76–79, and `n1` leads term 11 without them.

### A test that fails on upstream

On a real disk, with a permission error standing in for EIO:

```go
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
	if err == nil && len(snaps) == 0 {
		t.Fatalf("snapshot %s with an unreadable meta.json was listed as absent", sink.ID())
	}
}
```

Upstream fails it: `List` returns 0 snapshots and no error.

### Proposed fix

Skip only a snapshot that is incomplete. Fail the listing on any other
error, so `NewRaft` fails and the operator or supervisor retries, as for
any start on a failing disk:

```go
meta, err := f.readMeta(snapName)
if err != nil {
	if !metaUnusable(err) {
		return nil, err // the disk failed: don't forget the snapshot
	}
	f.logger.Warn("failed to read metadata", "name", snapName, "error", err)
	continue
}

// metaUnusable: the snapshot is incomplete, not unreadable.
func metaUnusable(err error) bool {
	var syntax *json.SyntaxError
	var typ *json.UnmarshalTypeError
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.As(err, &syntax) || errors.As(err, &typ)
}
```

---

## 6.23: a follower's last-snapshot index goes backwards; as leader it then resends one snapshot forever

### Summary

`takeSnapshot` sets the last snapshot to the one it just wrote,
unconditionally:

```go
// Update the last stable snapshot info.
r.setLastSnapshot(snapReq.index, snapReq.term)
```

On a follower, the leader's InstallSnapshot runs on the main goroutine
while a local snapshot is being persisted on the snapshot goroutine. If
the install lands first, the local snapshot's completion sets the
last-snapshot index **back**, below where the log now starts. Nothing
breaks until that node leads. Then, for a follower that needs the entry at
the installed snapshot's index, `setPreviousLog` finds neither the entry
(compacted) nor a matching last snapshot. The leader falls back to sending
its snapshot, the follower installs it and asks for the same entry again,
and so on forever.

### Sequence

1. Follower `n2`'s FSM snapshot at index 15 starts; `Persist` is running.
2. The leader installs snapshot 4-18 on `n2`. `n2` sets its last snapshot
   to 18 and compacts its log through 18.
3. `n2`'s own snapshot at 15 completes. `setLastSnapshot(15, 3)` runs, and
   snapshot 3-15's files are reaped as older than 4-18.
4. `n2` is elected. Follower `n0` needs entry 19, so `nextIndex` is 19 and
   `setPreviousLog` needs entry 18. Entry 18 was compacted, and the last
   snapshot is 15, not 18, so it logs `failed to get log: index=18` and
   falls back to sending snapshot 4-18.
5. `n0` installs 4-18, the next AppendEntries again needs entry 18, and
   the loop repeats: 27,593 rounds in one 50-second run. `n0` never
   catches up.

`n2`'s state shows it: the last snapshot in memory is 15 (term 3), while
its store lists only `4-18-…`.

### A test that fails on upstream

On upstream's own test cluster (`MakeClusterCustom`, real goroutines): a
follower's FSM snapshot blocks in `Persist`; the follower is cut off while
the others apply, snapshot and compact (`TrailingLogs` 0), so the leader
must install its snapshot on it once it's back; then the local snapshot
completes. On upstream the follower's last snapshot goes back from the
installed 22 to its own 12 (in 20 runs of 20); with the fix it stays 22.
Imports: `fmt`, `sync`, `testing`, `time`.

```go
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
// resends its snapshot forever.) With the fix below, a completed
// snapshot only moves the last snapshot forward.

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
	if last < installed {
		t.Fatalf("the follower's last snapshot went back from %d (installed from the leader) to %d (its own, completed after)", installed, last)
	}
	t.Logf("local snapshot at %d, installed %d, last snapshot after the local one completed: %d", local, installed, last)
}
```

### Proposed fix

A completed snapshot only moves the last snapshot forward:

```go
if last, _ := r.getLastSnapshot(); snapReq.index > last {
	r.setLastSnapshot(snapReq.index, snapReq.term)
}
```

In simulation, with this change and every other fix on: 1000 seeds, none
failing; the seed that found it passes.
