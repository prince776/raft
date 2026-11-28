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

### Proposed fix

A completed snapshot only moves the last snapshot forward:

```go
if last, _ := r.getLastSnapshot(); snapReq.index > last {
	r.setLastSnapshot(snapReq.index, snapReq.term)
}
```

In simulation, with this change and every other fix on: 1000 seeds, none
failing; the seed that found it passes.
