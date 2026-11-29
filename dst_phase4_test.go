//go:build dstbugs

package raft

// Phase 4 (DST.md 12): guided exploration against plain exploration, used
// as a hunt, not bug by bug. The same combined sweep as phase 3, the same
// budget for both: a plain sweep of N seeds, and Explore with N runs
// (every signal: markers, order, interleaving pairs, abstract states).
// Two benchmarks:
//   - A, upstream raft: every known fix off (strict-checks on, so 6.13 and
//     6.14 fail instead of being counted), so every real bug found so far
//     is present and each arm finds what it finds;
//   - B, every known fix on: a hunt for new bugs.
//
// Each arm reports its failing runs, its distinct failures (by check, and
// by dsttest.Signature), the run at which each kind first appeared, the
// distinct abstract states reached, and the CPU it took. A run stops at its
// first failure in both arms, so a common bug hides rarer ones equally.
//
// Skipped unless DST_PHASE4=1; DST_PHASE4_RUNS sets N (default 500),
// DST_PHASE4_BENCH picks A, B or both (default both), DST_PHASE4_SEED the
// first seed (default 1).

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/experimental/shrink"
)

func TestDSTPhase4(t *testing.T) {
	if os.Getenv("DST_PHASE4") != "1" {
		t.Skip("phase 4 measurement: set DST_PHASE4=1")
	}
	defer setSwitches("")
	n := 500
	if v, err := strconv.Atoi(os.Getenv("DST_PHASE4_RUNS")); err == nil && v > 0 {
		n = v
	}
	first := uint64(1)
	if v, err := strconv.ParseUint(os.Getenv("DST_PHASE4_SEED"), 10, 64); err == nil && v > 0 {
		first = v
	}
	benches := []struct{ name, switches string }{
		{"A (upstream raft)", "strict-checks"},
		{"B (every fix on)", knownFixes},
	}
	// DST_PHASE4_CELLS: instead, each named bug alone (phase 3's cells:
	// a plant, or fix-off:F), through the same combined sweep.
	if v := os.Getenv("DST_PHASE4_CELLS"); v != "" {
		benches = benches[:0]
		for _, c := range strings.Split(v, ",") {
			benches = append(benches, struct{ name, switches string }{c, phase3Switches(c)})
		}
	}
	for _, b := range benches {
		if pick := os.Getenv("DST_PHASE4_BENCH"); pick != "" && !strings.HasPrefix(b.name, pick) {
			continue
		}
		setSwitches(b.switches)
		o := dsttest.Options{Faults: phase3Faults, FaultPhase: 10 * time.Second, RecoveryPhase: 10 * time.Second,
			FirstSeed: first, Seeds: n, Explore: n, KeepGoing: os.Getenv("DST_PHASE4_STOP") != "1", DeterminismChecks: -1}
		arms := []string{"plain", "guided"}
		if os.Getenv("DST_PHASE4_GUIDED_ONLY") == "1" {
			arms = arms[1:]
		}
		if os.Getenv("DST_PHASE4_PLAIN_ONLY") == "1" {
			arms = arms[:1]
		}
		if v, err := strconv.ParseFloat(os.Getenv("DST_PHASE4_FRESH"), 64); err == nil {
			o.ExploreFresh = v // the share of guided runs that are fresh seeds (default 0.5)
		}
		if v, err := strconv.ParseFloat(os.Getenv("DST_PHASE4_STRIKE"), 64); err == nil {
			o.ExploreStrike = v // the share of forks that strike (default 0.5)
		}
		if by := os.Getenv("DST_PHASE4_BY"); by != "" {
			o.ExploreBy = by // the signals guided runs steer by (default all)
		}
		for _, arm := range arms {
			cpu0 := cpuTime()
			var rep dsttest.Report
			if arm == "plain" {
				rep = dsttest.Sweep(o, phase3Setup)
			} else {
				rep = dsttest.Explore(o, phase3Setup)
			}
			cpu := cpuTime() - cpu0
			kinds := map[string]int{}
			firstAt := map[string]int{}
			failed, inconclusive := 0, 0
			forks, depth := 0, 0
			perRoot := map[uint64]int{}
			for _, r := range rep.Results {
				if k := len(r.Path.Forks); k > 0 {
					forks++
					depth += k
					perRoot[r.Path.Seed]++
				}
			}
			if os.Getenv("DST_PHASE4_LOGS") != "" {
				var logs []string
				for k, v := range rep.Coverage {
					if strings.HasPrefix(k, "log: ") {
						logs = append(logs, fmt.Sprintf("%6d %s", v, k))
					}
				}
				sort.Strings(logs)
				t.Logf("    %d distinct log templates:\n%s", len(logs), strings.Join(logs, "\n"))
			}
			most := 0
			for _, n := range perRoot {
				if n > most {
					most = n
				}
			}
			if forks > 0 {
				t.Logf("    forks came from %d roots; the most forked root had %d", len(perRoot), most)
			}
			for i, r := range rep.Results {
				if r.Err == nil {
					continue
				}
				if strings.Contains(r.Err.Error(), "linearizability inconclusive") {
					inconclusive++
					continue
				}
				failed++
				// The kind: the check that caught it, or for anything else (a
				// panic, a hang) its normalized signature: phase3Why names a
				// panic by its goroutine, which would count one bug many times.
				k := phase3Why(r.Err)
				if strings.HasPrefix(k, "other: ") {
					k = "other: " + dsttest.Signature(r.Err)
				}
				if len(k) > 160 {
					k = k[:160]
				}
				if kinds[k] == 0 {
					firstAt[k] = i + 1
					t.Logf("    first %q: run %d, path %v, via %q", k, i+1, r.Path, r.Via)
				}
				kinds[k]++
			}
			keys := make([]string, 0, len(kinds))
			for k := range kinds {
				keys = append(keys, k)
			}
			sort.Slice(keys, func(i, j int) bool { return firstAt[keys[i]] < firstAt[keys[j]] })
			t.Logf("%s, %s (by %q): %d runs (%d forks, %.1f forks deep), %d failing (%d inconclusive apart), %d distinct, %d abstract states, cpu %.0fs",
				b.name, arm, o.ExploreBy, rep.Runs, forks, float64(depth)/float64(max(uint64(forks), 1)) /* raft's uint64 max */, failed, inconclusive, len(kinds), rep.States, cpu.Seconds())
			var curve []string
			for _, at := range []int{250, 500, 1000, 2000, 4000} {
				if at > rep.Runs {
					break
				}
				c := 0
				for _, k := range keys {
					if firstAt[k] <= at {
						c++
					}
				}
				curve = append(curve, fmt.Sprintf("%d by run %d", c, at))
			}
			t.Logf("    distinct kinds: %s", strings.Join(curve, ", "))
			for _, k := range keys {
				t.Logf("    run %4d first, %3d runs: %s", firstAt[k], kinds[k], k)
			}
			fmt.Fprintln(os.Stderr) // keep sections apart in -v output
		}
	}
}

// TestDSTPhase4Replay replays one path (DST_PHASE4_PATH, as Path.String
// prints it) through the combined sweep with DST_SWITCHES (setSwitches'
// list): to check what a guided failure was.
func TestDSTPhase4Replay(t *testing.T) {
	ps := os.Getenv("DST_PHASE4_PATH")
	if ps == "" {
		t.Skip("set DST_PHASE4_PATH")
	}
	p, err := dsttest.ParsePath(ps)
	if err != nil {
		t.Fatal(err)
	}
	setSwitches(os.Getenv("DST_SWITCHES"))
	defer setSwitches("")
	o := dsttest.Options{Faults: phase3Faults, FaultPhase: 10 * time.Second, RecoveryPhase: 10 * time.Second, DeterminismChecks: -1}
	var logf func(string, ...any)
	if os.Getenv("DST_PHASE4_V") != "" { // the run's event log
		logf = t.Logf
	}
	r := dsttest.RunPath(p, o, phase3Setup, logf)
	t.Logf("path %v with %q: %v", p, os.Getenv("DST_SWITCHES"), r.Err)
}

// TestDSTPhase4NoReturn finds a failing path's point of no return: forks
// at DST_PHASE4_POINTS (default 16) steps along it, DST_PHASE4_PER (10)
// each with fresh randomness, and how many fail the same way, through the
// combined sweep with DST_SWITCHES. The step where that jumps is where the
// run became doomed; what happened just before it is the precursor a
// guidance signal should see (replay with DST_RAFT_LOG=1 around it).
func TestDSTPhase4NoReturn(t *testing.T) {
	ps := os.Getenv("DST_PHASE4_PATH")
	if ps == "" {
		t.Skip("set DST_PHASE4_PATH")
	}
	p, err := dsttest.ParsePath(ps)
	if err != nil {
		t.Fatal(err)
	}
	points, per := 16, 10
	if v, err := strconv.Atoi(os.Getenv("DST_PHASE4_POINTS")); err == nil && v > 0 {
		points = v
	}
	if v, err := strconv.Atoi(os.Getenv("DST_PHASE4_PER")); err == nil && v > 0 {
		per = v
	}
	setSwitches(os.Getenv("DST_SWITCHES"))
	defer setSwitches("")
	o := dsttest.Options{Faults: phase3Faults, FaultPhase: 10 * time.Second, RecoveryPhase: 10 * time.Second, DeterminismChecks: -1}
	base := dsttest.RunPath(p, o, phase3Setup, nil)
	if base.Err == nil {
		t.Fatalf("path %v passes", p)
	}
	kind := phase4Kind(base.Err)
	t.Logf("path %v: %d steps, %s", p, base.Steps, kind)
	for i := 0; i < points; i++ {
		at := base.Steps * uint64(i) / uint64(points)
		if at == 0 {
			at = 1
		}
		// The path's forks before at, then a fork at at.
		q := dsttest.Path{Seed: p.Seed}
		for _, f := range p.Forks {
			if f.Step < at {
				q.Forks = append(q.Forks, f)
			}
		}
		same := 0
		var wg sync.WaitGroup
		var mu sync.Mutex
		sem := make(chan struct{}, 4)
		for k := range per {
			wg.Add(1)
			sem <- struct{}{}
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				r := dsttest.RunPath(q.Then(dsttest.Fork{Step: at, Seed: uint64(1000*i + k + 1)}), o, phase3Setup, nil)
				if r.Err != nil && phase4Kind(r.Err) == kind {
					mu.Lock()
					same++
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		t.Logf("  step %7d (%3d%%): %2d/%d fail the same way", at, 100*i/points, same, per)
	}
}

// TestDSTPhase4Shrink shrinks a failing path (DST_PHASE4_PATH, with
// DST_SWITCHES) with go-dst-kit's experimental/shrink: fewer fault
// classes, forks, fault events and fault phase, failing the same way.
// Skipped without DST_PHASE4_PATH.
func TestDSTPhase4Shrink(t *testing.T) {
	ps := os.Getenv("DST_PHASE4_PATH")
	if ps == "" {
		t.Skip("set DST_PHASE4_PATH (and DST_SWITCHES)")
	}
	p, err := dsttest.ParsePath(ps)
	if err != nil {
		t.Fatal(err)
	}
	setSwitches(os.Getenv("DST_SWITCHES"))
	defer setSwitches("")
	o := dsttest.Options{Faults: phase3Faults, FaultPhase: 10 * time.Second, RecoveryPhase: 10 * time.Second, DeterminismChecks: -1}
	s := shrink.Run(o, phase3Setup, p, 150)
	t.Logf("%v", s)
	t.Logf("from: %.200v", s.From.Err)
	t.Logf("to:   %.200v", s.Shrunk.Err)
}
