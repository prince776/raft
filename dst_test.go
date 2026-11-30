package raft

// The deterministic simulation sweeps (go-dst-kit) of a raft cluster
// (dst_cluster_test.go), its workloads and checks.

import (
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
	"github.com/prince776/go-dst-kit/faults"
)

func dstOpts(f fault.Mix) dsttest.Options {
	return dsttest.Options{Seeds: 50, Faults: f, FaultPhase: 10 * time.Second, RecoveryPhase: 10 * time.Second}
}

// TestDSTSmoke: three nodes, scheduling only.
func TestDSTSmoke(t *testing.T) {
	dsttest.Run(t, dstOpts(fault.Mix{}), func(h *dsttest.Harness) { sweepCluster(h, 3) })
}

// TestDSTCrashes: nodes crash and restart; their disks lose what wasn't
// fsynced, tear writes and lose power mid-call.
func TestDSTCrashes(t *testing.T) {
	dsttest.Run(t, dstOpts(fault.Enable("host.power-loss", "points.latency").Enable(faults.Disk...)), func(h *dsttest.Harness) {
		sweepCluster(h, 3)
		h.Expect("an FSM was restored from a snapshot")
	})
}

// TestDSTPartitions: the network partitions (sometimes one way), with
// latency spikes and connection resets.
func TestDSTPartitions(t *testing.T) {
	dsttest.Run(t, dstOpts(fault.Enable("link.cut").Enable(faults.Network...)), func(h *dsttest.Harness) { sweepCluster(h, 3) })
}

// TestDSTEverything: crashes, disk faults, partitions, pauses and network
// faults at once, five nodes.
func TestDSTEverything(t *testing.T) {
	dsttest.Run(t, dstOpts(fault.Enable("host.power-loss", "link.cut", "host.pause", "points.latency").Enable(faults.Disk...).Enable(faults.Network...)),
		func(h *dsttest.Harness) { sweepCluster(h, 5) })
}

// TestDSTDiskErrors: full disks and I/O errors (a failed fsync losing its
// data, as on Linux) with crashes and disk faults, five nodes. raft panics
// when it can't persist its term or vote (fail-stop; the harness restarts
// it). Nodes keep one snapshot: with two, an unreadable newest snapshot
// makes raft fall back to the older one and panic (DST.md 6.12), left to
// TestDSTDiskErrorsFixed (dstbugs).
func TestDSTDiskErrors(t *testing.T) {
	dsttest.Run(t, dstOpts(fault.Enable("host.power-loss", "disk.full", "disk.errors", "points.latency").Enable(faults.Disk...)),
		func(h *dsttest.Harness) {
			newCluster(h, clusterSpec{voters: 5, drawConfig: true, clients: 2, oneSnapshot: true})
		})
}

// TestDSTFourNodes: an even-sized cluster (its quorum is 3 of 4, not
// half), with crashes and partitions.
func TestDSTFourNodes(t *testing.T) {
	dsttest.Run(t, dstOpts(fault.Enable("host.power-loss", "link.cut", "points.latency").Enable(faults.Disk...).Enable(faults.Network...)),
		func(h *dsttest.Harness) { sweepCluster(h, 4) })
}

// membershipCluster is a cluster whose size is drawn per seed (1, 3, 5
// or 7 voters, as deployed), with 3 spare machines and the membership
// operator: even sizes and non-voters happen in passing, as changes go.
func membershipCluster(h *dsttest.Harness, loss bool) *simCluster {
	return membershipClusterWith(h, false, loss)
}

// loss: the sweep loses servers for good (host.lose), which the
// operator replaces.
func membershipClusterWith(h *dsttest.Harness, defaultTimeouts, loss bool) *simCluster {
	return membershipClusterSpec(h, loss, clusterSpec{defaultTimeouts: defaultTimeouts})
}

// membershipClusterSpec is membershipClusterWith with more of the spec
// given (phase 3 forces TrailingLogs 0 on some seeds).
func membershipClusterSpec(h *dsttest.Harness, loss bool, spec clusterSpec) *simCluster {
	voters := []int{1, 3, 5, 7}[h.World().Rand().Stream("cluster size").IntN(4)]
	spec.voters, spec.spares, spec.operator, spec.drawConfig, spec.clients = voters, 3, true, true, 2
	c := newCluster(h, spec)
	h.Expect("membership: AddNonvoter", "membership: AddVoter", "membership: DemoteVoter", "membership: RemoveServer",
		"a removed server was shut down")
	if loss {
		h.Expect("a server was lost for good", "a lost server was removed")
	}
	return c
}

// TestDSTMembership: membership changes under crashes, disk faults,
// partitions and network faults. Servers lost for good and replaced are
// left to TestDSTMembershipFixed (dstbugs build): with them, correct raft
// stalls on some seeds (the stale-configuration stall, DST.md 6.1).
func TestDSTMembership(t *testing.T) {
	dsttest.Run(t, dstOpts(fault.Enable("host.power-loss", "link.cut", "points.latency").Enable(faults.Disk...).Enable(faults.Network...)),
		func(h *dsttest.Harness) { membershipCluster(h, false) })
}

// TestDSTGray: five nodes under gray failure (slow and lossy links,
// connections reset at heal, slow machines, slow disks) with crashes, disk
// faults, partitions, network faults and pauses, on raft's default
// timeouts: slow links take longer than a fifth of them (with the fifth,
// 6 of 200 seeds never recovered, and all 6 did with the defaults).
func TestDSTGray(t *testing.T) {
	dsttest.Run(t, dstOpts(fault.Enable("host.power-loss", "link.cut", "host.pause", "points.latency").Enable(faults.Disk...).Enable(faults.Network...).Enable(faults.Gray...)),
		func(h *dsttest.Harness) {
			newCluster(h, clusterSpec{voters: 5, defaultTimeouts: true, drawConfig: true})
		})
}

// TestDSTClocks: five nodes whose clocks are far from true time: offsets
// up to an hour, rates up to 20% fast or slow (go-dst-kit's defaults are
// NTP-like: 10ms and 100ppm), with crashes, disk faults, partitions,
// network faults and pauses. Raft's safety must not depend on clocks, and
// its randomized timeouts should keep it live. (Phase 1 item 6: up to 40%
// drift passed 100 seeds too.)
func TestDSTClocks(t *testing.T) {
	o := dstOpts(fault.Enable("host.power-loss", "link.cut", "host.pause", "points.latency").Enable(faults.Disk...).Enable(faults.Network...))
	o.Clock = dsttest.ClockOptions{MaxOffset: time.Hour, MaxDrift: 0.2}
	dsttest.Run(t, o, func(h *dsttest.Harness) { sweepCluster(h, 5) })
}

// Membership changes under gray failure find two raft bugs (DST.md 6.1,
// 6.2) on a few seeds, so that sweep is TestDSTMembershipGrayFixed
// (dst_bugs_test.go, -tags dstbugs), with the proposed fixes on.

// The store's guarantees matter: with fsync skipped (a store that returns
// before its writes are durable), crashes lose acknowledged writes, and
// the checks catch it. Fails if no seed does.
func TestDSTCatchesUnsyncedStore(t *testing.T) {
	o := dstOpts(fault.Enable("host.power-loss", "points.latency").Enable(faults.Disk...))
	o.KeepGoing, o.DeterminismChecks = true, -1
	rep := dsttest.Sweep(o, func(h *dsttest.Harness) { dstClusterWith(h, 3, dstScenario{noSync: true}) })
	if len(rep.Failed) == 0 {
		t.Fatalf("no seed of %d caught a store that doesn't fsync", rep.Runs)
	}
	t.Logf("%d of %d seeds caught it; first: seed %d: %v", len(rep.Failed), rep.Runs, rep.Failed[0].Seed, rep.Failed[0].Err)
}

// The linearizability check catches the classic ReadIndex mistake: a new
// leader serving reads from its commit index before it has committed an
// entry in its own term, when that index can lag writes already
// acknowledged. Fails if no seed catches it.
func TestDSTCatchesNaiveReadIndex(t *testing.T) {
	o := dstOpts(fault.Enable("host.power-loss", "link.cut", "host.pause", "points.latency").Enable(faults.Disk...).Enable(faults.Network...))
	o.KeepGoing, o.DeterminismChecks = true, -1
	rep := dsttest.Sweep(o, func(h *dsttest.Harness) { dstClusterWith(h, 3, dstScenario{naiveReadIndex: true}) })
	if len(rep.Failed) == 0 {
		t.Fatalf("no seed of %d caught ReadIndex without a barrier", rep.Runs)
	}
	t.Logf("%d of %d seeds caught it", len(rep.Failed), rep.Runs)
}
