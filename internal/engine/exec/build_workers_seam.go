// SPDX-License-Identifier: MIT

package exec

import (
	"runtime"
	"sync/atomic"
)

// forceSerialJoinBuild, when set, makes HashJoin.Build take the routes a
// one-CPU host takes: the SERIAL key-only build (which records the build keys'
// min/max for the dynamic range filter) instead of the parallel one (which does
// not). CI and the gate run on many cores, so without it the serial route —
// and with it the dynamic range filter on semi/anti joins — is exercised only
// by `taskset -c 0` runs (#1677).
var forceSerialJoinBuild atomic.Bool

// joinBuildCPUsForTest, when positive, replaces runtime.NumCPU() as the CPU
// count HashJoin.Build routes by, so this package's tests can build a key-only
// join on 32 workers on a smaller host (the gate runner has 32 cores). Zero:
// the host's CPUs. Unexported: only this package's tests set it.
var joinBuildCPUsForTest atomic.Int32

// ForceSerialJoinBuildForTest makes every hash-join build take the one-CPU
// routes until restore is called. TEST ONLY.
func ForceSerialJoinBuildForTest() (restore func()) {
	prev := forceSerialJoinBuild.Swap(true)
	return func() { forceSerialJoinBuild.Store(prev) }
}

// setJoinBuildCPUsForTest makes HashJoin.Build route as on a host with n CPUs
// until restore is called (n <= 0: the host's own). ForceSerialJoinBuildForTest
// still wins. TEST ONLY.
func setJoinBuildCPUsForTest(n int) (restore func()) {
	if n < 0 {
		n = 0
	}
	prev := joinBuildCPUsForTest.Swap(int32(n))
	return func() { joinBuildCPUsForTest.Store(prev) }
}

// joinBuildWorkers is the most workers HashJoin.Build may use; one selects the
// serial routes. It is runtime.NumCPU(), which follows the process's CPU
// affinity but neither GOMAXPROCS nor the planner's WADJET_SCAN_WORKERS; one
// under ForceSerialJoinBuildForTest; the test's count under
// setJoinBuildCPUsForTest. Under a budget, a key-only build may use fewer, or
// the serial route: keyOnlyWorkersFor decides, before a key is inserted.
func joinBuildWorkers() int {
	if forceSerialJoinBuild.Load() {
		return 1
	}
	if n := joinBuildCPUsForTest.Load(); n > 0 {
		return int(n)
	}
	return runtime.NumCPU()
}
