package tests

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/backend"
	"github.com/microsoft/durabletask-go/backend/postgres"
	"github.com/microsoft/durabletask-go/tests/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func Test_TaskHubWorkerStartsDependencies(t *testing.T) {
	ctx := context.Background()

	be := mocks.NewBackend(t)
	orchWorker := mocks.NewTaskWorker(t)
	actWorker := mocks.NewTaskWorker(t)

	be.EXPECT().CreateTaskHub(ctx).Return(nil).Once()
	be.EXPECT().Start(ctx).Return(nil).Once()
	orchWorker.EXPECT().Start(ctx).Return().Once()
	actWorker.EXPECT().Start(ctx).Return().Once()

	w := backend.NewTaskHubWorker(be, orchWorker, actWorker, logger)
	err := w.Start(ctx)
	assert.NoError(t, err)
}

// stopCtxKey is the key type for the sentinel value used to prove that
// Backend.Stop receives a context DERIVED from the caller's, not a fresh one.
type stopCtxKey struct{}

// sentinelStopValue is the payload stored under stopCtxKey{}.
const sentinelStopValue = "caller-value"

// Mirrors of backend.minStopTimeout / backend.defaultStopTimeout, which are
// unexported and live in another package. If Shutdown's budgets change, these
// must change with them — the assertions below are what pin the fact that
// Backend.Stop gets a FINITE budget at all.
const (
	minStopTimeoutForTest     = 5 * time.Second
	defaultStopTimeoutForTest = 30 * time.Second
)

// stopCtxSnapshot records what Backend.Stop was handed, so the assertions can
// run on the TEST goroutine.
//
// Why not just assert inside the mock's Run callback: in the tests that race
// Shutdown against a timeout, that callback executes on the spawned Shutdown
// goroutine. A failing require.* there calls t.FailNow, whose runtime.Goexit
// unwinds that goroutine before it can ever send on `done` — so a real,
// specific assertion failure surfaces ten seconds later as a generic "Shutdown
// did not return", pointing at the wrong defect entirely.
type stopCtxSnapshot struct {
	err         error
	deadline    time.Time
	hasDeadline bool
	// value is the caller's stopCtxKey{} sentinel, which proves Stop's context
	// was DERIVED from the caller's (context.WithoutCancel) rather than built
	// fresh from context.Background(). Snapshotted on the non-clean paths too:
	// pinning it only in the clean/no-deadline test left
	// `WithTimeout(context.Background(), …)` in the ctx-done branch surviving the
	// whole suite, silently dropping trace spans and request-scoped data on
	// exactly the cancelled and drain-timeout paths this patch exists for.
	value any
	// observedAt is the instant Backend.Stop was entered. Together with a
	// timestamp taken before Shutdown was called it BRACKETS the unobservable
	// instant at which stopContext computed the deadline. See assertStopBudget.
	observedAt time.Time
}

func snapshotStopCtx(stopCtx context.Context) stopCtxSnapshot {
	deadline, ok := stopCtx.Deadline()
	return stopCtxSnapshot{
		err:         stopCtx.Err(),
		deadline:    deadline,
		hasDeadline: ok,
		value:       stopCtx.Value(stopCtxKey{}),
		observedAt:  time.Now(),
	}
}

// LOCAL PATCH(uphillit): assert the stop budget by BRACKETING, never by
// wall-clock tolerance.
//
// stopContext sets the deadline to `time.Now().Add(budget)` at an instant T
// inside Shutdown that the test cannot observe directly. The obvious assertion —
// `WithinDuration(time.Now().Add(budget), deadline, tolerance)` — compares the
// deadline against a clock read at some LATER instant, so what it actually
// measures is `T - observedAt`: pure scheduling delay between stopContext
// returning and the mock callback running. It asserts nothing about the budget
// that the bracket below does not assert better.
//
// That delay is not bounded by anything the test controls. Under `-race` with
// the full package running it exceeded a 500ms tolerance often enough to fail
// these tests in roughly one run in five, with the production code computing
// exactly the right budget every time. Widening the tolerance only moves the
// threshold, and it trades away real detection: the max() floor being dropped is
// a 4s error at the "positive but below the floor" case, so any tolerance in the
// seconds — where a loaded machine would need it — starts letting genuine
// budget regressions through.
//
// Bracketing removes the guesswork. T is known to lie within
// [before, snap.observedAt]: `before` is sampled on the test goroutine before
// Shutdown is invoked, and observedAt inside Backend.Stop, which runs strictly
// after stopContext returned. The deadline is therefore constrained, exactly and
// with no fudge factor, to [before+budget, observedAt+budget]. This holds on an
// arbitrarily slow or loaded machine — the window widens with the delay instead
// of failing — while still rejecting any budget that is wrong by more than that
// same delay, which on the mutants that matter (5s vs 30s, 5s vs 5m, 1s vs 5s,
// 30s vs 90m) it never is.
func assertStopBudget(t *testing.T, before time.Time, snap stopCtxSnapshot, budget time.Duration, msg string) {
	t.Helper()
	if !assert.True(t, snap.hasDeadline,
		"backend.Stop must receive a context WITH a deadline; without one a ctx-respecting backend makes Shutdown unbounded again") {
		return
	}
	assertDeadlineBetween(t, snap.deadline, before.Add(budget), snap.observedAt.Add(budget), msg)
}

// assertDeadlineBetween checks earliest <= deadline <= latest, reporting the
// signed miss so a failure says how far off the budget was rather than just
// naming two timestamps.
func assertDeadlineBetween(t *testing.T, deadline, earliest, latest time.Time, msg string) {
	t.Helper()
	if deadline.Before(earliest) {
		assert.Fail(t, msg, "stop deadline is %v too EARLY: a smaller budget than expected was used",
			earliest.Sub(deadline))
		return
	}
	if deadline.After(latest) {
		assert.Fail(t, msg, "stop deadline is %v too LATE: a larger budget than expected was used",
			deadline.Sub(latest))
	}
}

func Test_TaskHubWorkerStopsDependencies(t *testing.T) {
	// No deadline and never cancelled: this is the DEFAULT branch of the stop
	// budget, and this test is what pins it.
	ctx := context.WithValue(context.Background(), stopCtxKey{}, sentinelStopValue)

	be := mocks.NewBackend(t)
	orchWorker := mocks.NewTaskWorker(t)
	actWorker := mocks.NewTaskWorker(t)

	// Stop is handed a context DERIVED from ctx (WithoutCancel, then a fresh
	// WithTimeout), which is not the same value as ctx, so match on any context
	// here and assert the properties that matter inside Run instead. The value
	// check is what distinguishes that derivation from a bare context.Background()
	// or a bare context.WithTimeout(context.Background(), ...): both compile, pass
	// every other assertion in this file, and silently drop the caller's ctx
	// values (trace spans, request-scoped data) on the shutdown path.
	var snap stopCtxSnapshot
	be.EXPECT().Stop(mock.Anything).Run(func(stopCtx context.Context) {
		snap = snapshotStopCtx(stopCtx)
	}).Return(nil).Once()
	orchWorker.EXPECT().StopAndDrain().Return().Once()
	actWorker.EXPECT().StopAndDrain().Return().Once()

	w := backend.NewTaskHubWorker(be, orchWorker, actWorker, logger)

	before := time.Now()
	err := w.Shutdown(ctx)
	assert.NoError(t, err)

	assert.Equal(t, sentinelStopValue, snap.value,
		"Backend.Stop must receive a context derived from the caller's (context.WithoutCancel), preserving its values")

	// LOCAL PATCH(uphillit): pins defaultStopTimeout itself, not merely the fact
	// that SOME deadline exists.
	//
	// Every other Shutdown test hands Shutdown a ctx that is cancelled or carries
	// its own deadline, so all of them land on the floor or on the carry-forward
	// branch. That left the default branch asserted by nothing: stretching
	// defaultStopTimeout to 90 minutes, or deleting the branch so it collapses
	// onto the floor, both kept the whole suite green. A no-deadline caller —
	// cmd/worker's context.Background() shape — could then hand a ctx-respecting
	// backend an effectively unbounded stop budget with no test noticing, which
	// is exactly the hazard the constant exists to close.
	assertStopBudget(t, before, snap, defaultStopTimeoutForTest,
		"a caller with no deadline must get exactly defaultStopTimeout — not the floor, and not an inflated budget")
}

// LOCAL PATCH(uphillit): regression test for the shutdown-ordering bug.
//
// Upstream Shutdown stopped the backend BEFORE draining the workers, so
// in-flight work items raced the backend's DB handle being torn down and could
// no longer persist their completion or abandonment (ErrNotInitialized). This
// asserts the backend outlives both drains.
func Test_TaskHubWorkerDrainsWorkersBeforeStoppingBackend(t *testing.T) {
	ctx := context.Background()

	be := mocks.NewBackend(t)
	orchWorker := mocks.NewTaskWorker(t)
	actWorker := mocks.NewTaskWorker(t)

	var mu sync.Mutex
	var order []string
	record := func(what string) {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, what)
	}

	orchWorker.EXPECT().StopAndDrain().Run(func() { record("drain-orchestration") }).Return().Once()
	actWorker.EXPECT().StopAndDrain().Run(func() { record("drain-activity") }).Return().Once()
	be.EXPECT().Stop(mock.Anything).Run(func(context.Context) { record("stop-backend") }).Return(nil).Once()

	w := backend.NewTaskHubWorker(be, orchWorker, actWorker, logger)
	require.NoError(t, w.Shutdown(ctx))

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, order, 3)
	assert.Equal(t, "stop-backend", order[2],
		"backend must be stopped only after BOTH workers have drained; got order %v", order)
}

// LOCAL PATCH(uphillit): the drain must stay bounded by the shutdown context.
//
// Now that the backend outlives the drain, nothing aborts a wedged in-flight
// complete/abandon (those deliberately run on a non-cancellable context), so
// Shutdown races the drain against ctx and stops the backend either way. Without
// that bound a single stuck work item would hang shutdown forever.
//
// This asserts BOTH halves of that contract:
//   - liveness: Shutdown still returns once ctx expires (must not regress), and
//   - observability: it returns an error wrapping ctx.Err(). This assertion used
//     to be assert.NoError, which encoded the bug — Backend.Stop returns nil on
//     both in-tree backends, so a partially-drained shutdown was indistinguishable
//     from a clean one. Concretely, cmd/worker/main.go's `if err :=
//     eng.Shutdown(shutdownCtx); err != nil { logr.Error("Engine shutdown
//     failed", ...) }` never fired, so a shutdown that abandoned work mid-flight
//     was logged as an ordinary "worker shutdown complete". This is a
//     diagnosability fix only: main.go logs and falls through either way, so the
//     process exit code is the same with and without it.
func Test_TaskHubWorkerShutdownIsBoundedByContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		context.WithValue(context.Background(), stopCtxKey{}, sentinelStopValue), 100*time.Millisecond)
	defer cancel()

	be := mocks.NewBackend(t)
	orchWorker := mocks.NewTaskWorker(t)
	actWorker := mocks.NewTaskWorker(t)

	release := make(chan struct{})
	defer close(release)

	// Simulate a drain that never finishes within the shutdown budget.
	orchWorker.EXPECT().StopAndDrain().Run(func() { <-release }).Return().Once()
	actWorker.EXPECT().StopAndDrain().Return().Once()

	// The backend must still be stopped on the timeout path, it must NOT be handed
	// the already-expired ctx, and — the half this test used to miss — it must not
	// be handed an INFINITE one either. context.WithoutCancel alone satisfies the
	// Err()==nil assertion while stripping the deadline, which silently makes
	// Shutdown unbounded for any backend that honours the parameter.
	var snap stopCtxSnapshot
	be.EXPECT().Stop(mock.Anything).Run(func(stopCtx context.Context) {
		snap = snapshotStopCtx(stopCtx)
	}).Return(nil).Once()

	w := backend.NewTaskHubWorker(be, orchWorker, actWorker, logger)

	done := make(chan error, 1)
	before := time.Now()
	go func() { done <- w.Shutdown(ctx) }()

	select {
	case err := <-done:
		require.Error(t, err, "a drain that exceeded the shutdown budget must be reported to the caller")
		assert.ErrorIs(t, err, context.DeadlineExceeded,
			"the returned error must expose why the drain stopped early; got %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Shutdown did not return once the shutdown context expired; the drain is unbounded")
	}

	// Receiving from `done` happens-after the Stop callback, so `snap` is safely
	// visible here without further synchronisation.
	assert.NoError(t, snap.err,
		"backend.Stop must not receive an already-cancelled context on the drain-timeout path")
	assert.Equal(t, sentinelStopValue, snap.value,
		"Backend.Stop must still receive a context derived from the caller's on this path, preserving its values")
	assertStopBudget(t, before, snap, minStopTimeoutForTest,
		"an expired caller budget must floor to the minimum stop timeout, not extend to infinity")
}

// LOCAL PATCH(uphillit): pins the deliberate semantic of an already-expired
// shutdown context.
//
// The drain/ctx select prefers the drain when BOTH are ready, but that check is
// a single non-blocking poll — it buys no extra drain time. A caller that hands
// Shutdown a ctx that is already dead (the parent repo's engine tests do this:
// `defer cancel()` runs before the t.Cleanup that calls Shutdown) therefore gets
// no drain wait, by design: a zero shutdown budget means zero waiting.
//
// What must hold regardless is that Shutdown still RETURNS, still reports the
// truncated drain, and still stops the backend with a live context.
//
// Note what this test must NOT assert: that either StopAndDrain was called.
// Shutdown deliberately abandons those two goroutines on the timeout path, and
// with a dead-on-arrival ctx it can reach that path before the runtime has even
// scheduled them — so a `.Once()` expectation here fails nondeterministically
// (reproduced under GOMAXPROCS=1). They are `.Maybe()` because "did this
// abandoned goroutine get a turn?" is genuinely not part of the contract.
//
// Everything asserted below IS deterministic: the orchestration drain parks on
// `release` for the whole test, and Shutdown's wg.Add happens on the calling
// goroutine before the spawn, so the internal `drained` channel cannot close
// during the test whether or not either goroutine has run. The ctx branch, the
// error, and the Stop call are therefore forced, not raced.
func Test_TaskHubWorkerShutdownWithExpiredContextStillStopsBackend(t *testing.T) {
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), stopCtxKey{}, sentinelStopValue))
	cancel()

	be := mocks.NewBackend(t)
	orchWorker := mocks.NewTaskWorker(t)
	actWorker := mocks.NewTaskWorker(t)

	release := make(chan struct{})
	defer close(release)

	orchWorker.EXPECT().StopAndDrain().Run(func() { <-release }).Return().Maybe()
	actWorker.EXPECT().StopAndDrain().Return().Maybe()

	var snap stopCtxSnapshot
	be.EXPECT().Stop(mock.Anything).Run(func(stopCtx context.Context) {
		snap = snapshotStopCtx(stopCtx)
	}).Return(nil).Once()

	w := backend.NewTaskHubWorker(be, orchWorker, actWorker, logger)

	done := make(chan error, 1)
	before := time.Now()
	go func() { done <- w.Shutdown(ctx) }()

	select {
	case err := <-done:
		require.Error(t, err, "an undrained shutdown must be reported to the caller")
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("Shutdown did not return with an already-cancelled context")
	}

	assert.NoError(t, snap.err,
		"backend.Stop must not receive an already-cancelled context, even when the caller's ctx was dead on arrival")
	assert.Equal(t, sentinelStopValue, snap.value,
		"Backend.Stop must still receive a context derived from the caller's on this path, preserving its values")
	// This caller CANCELLED, so its budget is spent and Stop gets the floor —
	// not the default, and certainly not infinity. It must still be FINITE: a
	// cancel-only caller previously left Stop unbounded.
	assertStopBudget(t, before, snap, minStopTimeoutForTest,
		"a cancelled caller must yield the floor, not the full default budget")
}

// LOCAL PATCH(uphillit): pins the CARRY-FORWARD half of the stop budget.
//
// The other two Shutdown tests only ever exercise the degenerate budgets: one
// hands Shutdown an already-expired ctx (floor) and the other a ctx with no
// deadline at all (default). Neither runs the arithmetic that carries the
// caller's REMAINING budget forward, so replacing that branch with a flat
// `budget = minStopTimeout` used to leave the whole suite green while silently
// shrinking a caller's 10s shutdown budget to 5s.
//
// The caller's deadline here (10s) is deliberately distinct from BOTH the floor
// (5s) and the default (30s), so this cannot pass by accidentally hitting either.
func Test_TaskHubWorkerStopInheritsRemainingCallerBudget(t *testing.T) {
	const callerBudget = 10 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), callerBudget)
	defer cancel()
	callerDeadline, ok := ctx.Deadline()
	require.True(t, ok)

	be := mocks.NewBackend(t)
	orchWorker := mocks.NewTaskWorker(t)
	actWorker := mocks.NewTaskWorker(t)

	// Both drains return immediately, so essentially the whole budget is left.
	orchWorker.EXPECT().StopAndDrain().Return().Once()
	actWorker.EXPECT().StopAndDrain().Return().Once()

	var snap stopCtxSnapshot
	be.EXPECT().Stop(mock.Anything).Run(func(stopCtx context.Context) {
		snap = snapshotStopCtx(stopCtx)
	}).Return(nil).Once()

	w := backend.NewTaskHubWorker(be, orchWorker, actWorker, logger)
	before := time.Now()
	require.NoError(t, w.Shutdown(ctx))

	// The carry-forward branch is `budget = time.Until(callerDeadline)`, read at
	// some instant T1 and applied by WithTimeout at some T2 >= T1, so Stop's
	// deadline is callerDeadline + (T2 - T1) — the caller's own deadline, pushed
	// out by at most the time Shutdown spent between those two statements. Both
	// instants lie in [before, snap.observedAt], which brackets it exactly.
	//
	// This single bracket subsumes the "not the floor" and "not the default"
	// assertions this test used to make separately: callerBudget is deliberately
	// distinct from both, so a flat 5s budget lands before the bracket and a flat
	// 30s one lands after it. Those separate assertions were also phrased against
	// `time.Until(...)` at assertion time, which made them fail on a machine
	// merely slow enough to burn 5s of the caller's budget — a property of the
	// test host, not of the code.
	require.True(t, snap.hasDeadline, "backend.Stop must receive a context WITH a deadline")
	assertDeadlineBetween(t, snap.deadline, callerDeadline, callerDeadline.Add(snap.observedAt.Sub(before)),
		"Stop's deadline must carry the caller's REMAINING budget, not a flat floor or default")
}

// fixedDeadlineCtx reports an arbitrary caller deadline while Err() stays nil
// and Done() stays open — i.e. a live, un-cancelled, deadline-carrying caller
// whose remaining budget is whatever the test says it is.
//
// This exists because the interesting inputs to stopContext's has-deadline
// branch are budgets at or below the floor, and a real context.WithTimeout
// cannot deliver them reliably. Go's timerCtx (which embeds a cancelCtx) does
// briefly occupy the deadline-passed-but-Err-nil state, since the deadline
// instant and the timer callback that sets Err() are separate events — but that
// window is unschedulable from a test, and WithTimeout's own `dur <= 0` fast
// path cancels synchronously before returning, so it never exhibits the window
// at all. Aiming for a small-but-positive budget instead just trades a race for
// a sleep. Modelling the state directly is deterministic.
//
// Nothing production-side is stubbed out or bypassed: stopContext reads only
// Err() and Deadline(), and Shutdown's select reads only Done(). Embedding
// context.Background() gives a nil Done() channel, so Shutdown's ctx branch
// cannot fire and the CLEAN drain path — the one under test — is forced rather
// than raced.
type fixedDeadlineCtx struct {
	context.Context
	deadline time.Time
}

func (c fixedDeadlineCtx) Deadline() (time.Time, bool) { return c.deadline, true }

// LOCAL PATCH(uphillit): pins the max() FLOOR inside the has-deadline branch.
//
// The carry-forward test above only proves the arithmetic for a caller with
// budget to spare, so the floor clamping that arithmetic was asserted by
// nothing: rewriting the branch as a bare `budget = time.Until(deadline)` left
// the entire suite green, and so did the subtler "floor only when the remainder
// is negative" variant.
//
// Both are reachable in production on the CLEAN drain path, where the caller's
// ctx is still live but its budget has been largely or entirely consumed by the
// drain that just finished. Hence two cases:
//   - already elapsed: a negative budget makes context.WithTimeout hand
//     Backend.Stop a context that is born expired, so a ctx-respecting backend
//     does not stop at all — the precise failure the floor exists to prevent.
//   - positive but under the floor: no dead context, but Stop is handed a budget
//     too small to finish in, which is the same failure with extra steps. This
//     is the case that kills the negative-only variant.
func Test_TaskHubWorkerStopBudgetFloorsSmallRemainingBudget(t *testing.T) {
	cases := []struct {
		name      string
		remaining time.Duration
	}{
		{"deadline already elapsed", -time.Minute},
		{"positive but below the floor", time.Second},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := fixedDeadlineCtx{
				Context:  context.Background(),
				deadline: time.Now().Add(tc.remaining),
			}

			be := mocks.NewBackend(t)
			orchWorker := mocks.NewTaskWorker(t)
			actWorker := mocks.NewTaskWorker(t)

			orchWorker.EXPECT().StopAndDrain().Return().Once()
			actWorker.EXPECT().StopAndDrain().Return().Once()

			var snap stopCtxSnapshot
			be.EXPECT().Stop(mock.Anything).Run(func(stopCtx context.Context) {
				snap = snapshotStopCtx(stopCtx)
			}).Return(nil).Once()

			w := backend.NewTaskHubWorker(be, orchWorker, actWorker, logger)
			before := time.Now()
			require.NoError(t, w.Shutdown(ctx))

			assert.NoError(t, snap.err,
				"a remaining budget under the floor must be floored, not passed through: Stop was handed a dead context")
			assertStopBudget(t, before, snap, minStopTimeoutForTest,
				"a caller budget below minStopTimeout must be raised to it, not carried forward")
		})
	}
}

// LOCAL PATCH(uphillit): a cancelled caller must not smuggle in a long budget.
//
// ctx.Deadline() reports the NOMINAL deadline even for a context cancelled long
// before reaching it. Reading the deadline without first checking ctx.Err()
// therefore let a caller that did WithTimeout(5*time.Minute) then cancel() —
// i.e. "stop now" — hand Backend.Stop a budget of nearly five minutes. That is
// the same unbounded-Stop hazard the deadline floor exists to close, merely
// finite, and it is the exact shape of the parent repo's engine tests
// (`defer cancel()` firing before the t.Cleanup that calls Shutdown).
func Test_TaskHubWorkerStopBudgetIgnoresDeadlineOfCancelledContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		context.WithValue(context.Background(), stopCtxKey{}, sentinelStopValue), 5*time.Minute)
	cancel()

	be := mocks.NewBackend(t)
	orchWorker := mocks.NewTaskWorker(t)
	actWorker := mocks.NewTaskWorker(t)

	release := make(chan struct{})
	defer close(release)

	// Same rationale as the expired-ctx test: these goroutines are abandoned on
	// the timeout path and may never be scheduled, so they cannot be `.Once()`.
	orchWorker.EXPECT().StopAndDrain().Run(func() { <-release }).Return().Maybe()
	actWorker.EXPECT().StopAndDrain().Return().Maybe()

	var snap stopCtxSnapshot
	be.EXPECT().Stop(mock.Anything).Run(func(stopCtx context.Context) {
		snap = snapshotStopCtx(stopCtx)
	}).Return(nil).Once()

	w := backend.NewTaskHubWorker(be, orchWorker, actWorker, logger)

	done := make(chan error, 1)
	go func() { done <- w.Shutdown(ctx) }()

	select {
	case err := <-done:
		require.Error(t, err)
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("Shutdown did not return with an already-cancelled context")
	}

	assert.NoError(t, snap.err)
	assert.Equal(t, sentinelStopValue, snap.value,
		"Backend.Stop must still receive a context derived from the caller's on this path, preserving its values")
	require.True(t, snap.hasDeadline, "backend.Stop must receive a context WITH a deadline")
	assert.WithinDuration(t, snap.observedAt.Add(minStopTimeoutForTest), snap.deadline, 500*time.Millisecond,
		"a cancelled caller's spent budget must floor, not carry its nominal 5-minute deadline forward")
}

// LOCAL PATCH(uphillit): regression guard for F1 — postgresBackend.Stop must not
// hold dbMu across pgxpool.Pool.Close, and must not block on it.
//
// pgxpool.Pool.Close blocks until every in-flight pool resource is destroyed
// (puddle/v2 waits on its destruct WaitGroup), INCLUDING connections still being
// constructed. Closing synchronously inside Stop therefore re-introduced exactly
// the unbounded hang that taskhub.Shutdown's ctx race exists to prevent: the
// drain escaped the wedged work item only to block one line later in Stop. The
// fix swaps the pool out under the lock and Closes it in a detached goroutine.
//
// How this test wedges a connection without a real postgres server: it stands up
// a minimal fake that speaks just enough of the wire protocol to complete the
// startup handshake (decline SSL, AuthenticationOk, a few ParameterStatus,
// BackendKeyData, ReadyForQuery) and then goes silent on the first query. The
// handshake must SUCCEED for this to be a valid guard — puddle's Close cancels
// its base acquire context, which aborts connections still being CONSTRUCTED, so
// a connection merely stuck mid-handshake is torn down promptly and would not
// reproduce the hang.
//
// Note the distinction is about DURATION, not about whether destructWG is held:
// createNewResource does destructWG.Add(1) the moment the resource enters
// resourceStatusConstructing (puddle/v2 pool.go), so Close waits on constructing
// resources too. It just does not wait LONG, because cancelBaseAcquireCtx aborts
// the dial. Only a fully constructed, ACQUIRED resource holds destructWG for an
// unbounded time, and that is what reproduces the hang.
//
// What this proves: with a connection checked out and a query outstanding, Stop
// returns promptly and the backend is immediately unusable rather than blocked
// behind dbMu.
// What it does NOT prove: that the detached Close ever finishes (it cannot here —
// the fake never answers), nor anything about a real postgres server.
// Its failure mode is a HANG rather than a race report, which is why -race alone
// cannot catch this regression.
func Test_PostgresBackendStopDoesNotBlockOnWedgedPool(t *testing.T) {
	addr, queryReceived := startStallingFakePostgres(t)

	opts := postgres.NewPostgresOptions("127.0.0.1", uint16(addr.Port), "postgres", "postgres", "postgres")
	opts.PgOptions.ConnConfig.ConnectTimeout = 60 * time.Second

	be := postgres.NewPostgresBackend(opts, logger)
	require.NoError(t, be.Start(context.Background()))

	// Trigger a pool acquire so a connection is checked out with a query in flight.
	go func() {
		_, _ = be.GetOrchestrationMetadata(context.Background(), api.InstanceID("does-not-exist"))
	}()

	// Precondition: the handshake completed and a query arrived, which means the
	// pool resource is constructed and acquired (not merely constructing).
	select {
	case <-queryReceived:
	case <-time.After(20 * time.Second):
		t.Fatal("fake postgres never received a query; the connection was never acquired, " +
			"so this test would not exercise the Close-blocks-on-acquired-resource path")
	}

	stopped := make(chan error, 1)
	go func() { stopped <- be.Stop(context.Background()) }()

	// The 10s bound IS the assertion here: if Stop blocked on the pool Close, the
	// time.After case wins and the test fails.
	select {
	case err := <-stopped:
		assert.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Stop blocked on pgxpool.Close while a connection was wedged; " +
			"the pool must be swapped out under the lock and closed in a detached goroutine")
	}

	// The backend must be immediately unusable, and getDB must not be stuck
	// behind a Close still holding dbMu.
	unusable := make(chan error, 1)
	go func() {
		_, err := be.GetOrchestrationMetadata(context.Background(), api.InstanceID("does-not-exist"))
		unusable <- err
	}()
	select {
	case err := <-unusable:
		assert.ErrorIs(t, err, backend.ErrNotInitialized,
			"after Stop the backend must fail fast with ErrNotInitialized")
	case <-time.After(10 * time.Second):
		t.Fatal("a call after Stop blocked on dbMu; Stop must not hold the lock across Close")
	}
}

// LOCAL PATCH(uphillit): pins the RESIDUAL work loss that survives the shutdown
// reordering, so it stays a documented, tested tradeoff rather than a comment.
//
// taskhub.Shutdown drains the workers before stopping the backend precisely so
// that an in-flight item's abandon reaches a live backend and releases the
// work-item lock for immediate redelivery. On the DRAIN-TIMEOUT path that
// guarantee does not hold: Shutdown stops the backend with stragglers still
// running, and a straggler that had not yet reached getDB finds the handle gone.
//
// The bite is that worker.processWorkItem deliberately re-runs the abandon on
// context.Background() SPECIFICALLY so a cancelled shutdown context cannot stop
// it from being persisted — but ErrNotInitialized defeats it anyway. The abandon
// is lost and the item stays locked for the full lock timeout, which is verbatim
// the failure mode the reordering eliminates on the clean path.
//
// This asserts the mechanism directly on the production backend: after Stop, an
// abandon on a non-cancellable context still fails fast with ErrNotInitialized.
// It is a characterization test — it encodes accepted behaviour, not a bug. If
// it ever starts failing because the abandon SUCCEEDS, the residual has been
// closed and taskhub.Shutdown's comment should be updated to say so.
//
// No server, fake or real, is involved and none is needed. postgresBackend.Start
// only builds a pgxpool via pgxpool.NewWithConfig, and the assertion below is
// that the abandon fails BEFORE any dial could happen — AbandonActivityWorkItem
// calls getDB() as its first statement, which returns ErrNotInitialized the
// moment Stop nils the handle. A fake listener here would only mislead a reader
// into looking for a network race that this test does not and cannot contain.
//
// The invariant that keeps NewWithConfig from dialling is MinConns == 0, which
// NewPostgresOptions leaves at the zero value: NewWithConfig spawns a goroutine
// that calls createIdleResources(MinConns), so a future default of MinConns > 0
// would start background dials against the address below. Nothing here would
// FAIL if that happened — the assertion does not depend on the dial — but the
// port is deliberately the postgres default so such a dial hits a refused
// connection or a real local server fast, rather than a black-holed address
// where it would sit for the two-minute ConnectTimeout that NewPostgresOptions
// sets.
func Test_PostgresBackendAbandonAfterStopIsLost(t *testing.T) {
	opts := postgres.NewPostgresOptions("127.0.0.1", 5432, "postgres", "postgres", "postgres")

	be := postgres.NewPostgresBackend(opts, logger)
	require.NoError(t, be.Start(context.Background()))
	require.NoError(t, be.Stop(context.Background()))

	// context.Background() is the point: this is the context the worker uses to
	// make the abandon un-cancellable. It does not help here.
	err := be.AbandonActivityWorkItem(context.Background(), &backend.ActivityWorkItem{
		SequenceNumber: 1,
		InstanceID:     api.InstanceID("straggler"),
	})
	assert.ErrorIs(t, err, backend.ErrNotInitialized,
		"a straggler's abandon after Stop is lost; if this now succeeds, the residual documented in taskhub.Shutdown is gone")
}

// startStallingFakePostgres serves the minimum postgres startup handshake needed
// for pgx to consider a connection established, then stops responding. The
// returned channel is closed once a post-handshake message (the first query)
// arrives, which is the signal that the pool holds a fully constructed, acquired
// resource.
//
// Cleanup closes the listener and every accepted conn. That is what lets each
// handler goroutine return (it is parked in a read on the conn, which fails once
// the conn is closed) rather than staying parked for the life of the test binary,
// and it is also what lets the wedged query fail so the detached pool Close can
// unwind.
func startStallingFakePostgres(t *testing.T) (*net.TCPAddr, <-chan struct{}) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var mu sync.Mutex
	var conns []net.Conn
	queryReceived := make(chan struct{})
	var once sync.Once

	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			c.Close()
		}
	})

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
			go func() {
				if err := fakePostgresHandshake(conn); err != nil {
					return
				}
				// Handshake done. Wait for the first query, then never answer it.
				buf := make([]byte, 1)
				if _, err := io.ReadFull(conn, buf); err == nil {
					once.Do(func() { close(queryReceived) })
				}
				// Never answer the query, but stay wakeable: this read returns
				// when cleanup closes the conn, so the goroutine does not outlive
				// the test. (A bare `select {}` would park it forever — closing
				// the conn cannot wake a select with no cases.)
				_, _ = io.Copy(io.Discard, conn)
			}()
		}
	}()

	return ln.Addr().(*net.TCPAddr), queryReceived
}

func fakePostgresHandshake(conn net.Conn) error {
	readStartup := func() ([]byte, error) {
		var lenBuf [4]byte
		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			return nil, err
		}
		n := binary.BigEndian.Uint32(lenBuf[:])
		if n < 4 || n > 1<<20 {
			return nil, errors.New("bad startup length")
		}
		body := make([]byte, n-4)
		_, err := io.ReadFull(conn, body)
		return body, err
	}

	body, err := readStartup()
	if err != nil {
		return err
	}
	// sslmode=prefer sends an SSLRequest first; decline it and read the real one.
	const sslRequestCode = 80877103
	if len(body) == 4 && binary.BigEndian.Uint32(body) == sslRequestCode {
		if _, err := conn.Write([]byte{'N'}); err != nil {
			return err
		}
		if _, err := readStartup(); err != nil {
			return err
		}
	}

	msg := func(typ byte, payload []byte) []byte {
		out := []byte{typ}
		out = binary.BigEndian.AppendUint32(out, uint32(4+len(payload)))
		return append(out, payload...)
	}
	param := func(k, v string) []byte {
		p := append([]byte(k), 0)
		p = append(p, []byte(v)...)
		return msg('S', append(p, 0))
	}

	var out []byte
	out = append(out, msg('R', []byte{0, 0, 0, 0})...) // AuthenticationOk
	out = append(out, param("server_version", "15.0")...)
	out = append(out, param("client_encoding", "UTF8")...)
	out = append(out, param("DateStyle", "ISO, MDY")...)
	out = append(out, param("TimeZone", "UTC")...)
	out = append(out, param("standard_conforming_strings", "on")...)
	out = append(out, param("integer_datetimes", "on")...)
	out = append(out, msg('K', []byte{0, 0, 0, 1, 0, 0, 0, 1})...) // BackendKeyData
	out = append(out, msg('Z', []byte{'I'})...)                    // ReadyForQuery
	_, err = conn.Write(out)
	return err
}
