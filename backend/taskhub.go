package backend

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// LOCAL PATCH(uphillit): budgets for the Backend.Stop context. See Shutdown.
const (
	// minStopTimeout is the FLOOR on Backend.Stop's budget. A caller whose
	// shutdown context is already DONE — expired, or cancelled outright well
	// before its nominal deadline — still gets this much, because the
	// alternative — handing Stop a dead context — means a ctx-respecting backend
	// does not stop at all, on exactly the path where stopping matters most. It
	// is also the floor under a deadline-carrying caller whose remaining budget
	// has run down to less than this.
	minStopTimeout = 5 * time.Second

	// defaultStopTimeout bounds Backend.Stop when the caller's context carries no
	// deadline of its own. Without it "Shutdown is bounded" would hold only for
	// deadline-carrying callers, and the cancel-only caller would still be able to
	// hang forever inside a ctx-respecting Stop.
	defaultStopTimeout = 30 * time.Second
)

// stopContext derives the context handed to Backend.Stop from the caller's.
//
// It keeps the caller's VALUES (trace spans, request-scoped data) but detaches
// from its cancellation, then re-imposes a fresh deadline carrying whatever is
// left of the caller's budget. context.WithoutCancel ALONE would strip the
// deadline as well as the cancellation, handing Stop an infinite budget.
//
// Note the floor can OVERSHOOT the caller's own deadline by up to
// minStopTimeout: a drain that burned the entire budget is still followed by a
// Stop that gets the floor. That is deliberate — a Stop with no time to run is
// indistinguishable from not stopping — but callers sharing one deadline across
// several shutdown steps should size it with that in mind.
func stopContext(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, hasDeadline := ctx.Deadline()

	var budget time.Duration
	switch {
	case ctx.Err() != nil:
		// The caller's budget is SPENT — it either expired or was cancelled
		// outright. Check this before consulting the deadline, because
		// ctx.Deadline reports the nominal deadline even for a context that was
		// cancelled long before reaching it: a caller that did
		// WithTimeout(5*time.Minute) and then cancel() after 3s still reports
		// ~4m57s remaining, and carrying that would hand Stop minutes it was
		// explicitly told not to take. A cancelled caller said "stop now", so it
		// gets the floor and nothing more.
		//
		// The two branches converge for a merely-EXPIRED deadline, so the narrow
		// window where the deadline has passed but the cancellation timer has not
		// yet set Err() is harmless: falling through to the case below yields
		// max(negative, minStopTimeout), which is the same floor.
		budget = minStopTimeout
	case hasDeadline:
		budget = max(time.Until(deadline), minStopTimeout)
	default:
		budget = defaultStopTimeout
	}

	return context.WithTimeout(context.WithoutCancel(ctx), budget)
}

type TaskHubWorker interface {
	// Start starts the backend and the configured internal workers.
	Start(context.Context) error

	// Shutdown stops the backend and all internal workers.
	Shutdown(context.Context) error
}

type taskHubWorker struct {
	backend             Backend
	orchestrationWorker TaskWorker
	activityWorker      TaskWorker
	logger              Logger
}

func NewTaskHubWorker(be Backend, orchestrationWorker TaskWorker, activityWorker TaskWorker, logger Logger) TaskHubWorker {
	return &taskHubWorker{
		backend:             be,
		orchestrationWorker: orchestrationWorker,
		activityWorker:      activityWorker,
		logger:              logger,
	}
}

func (w *taskHubWorker) Start(ctx context.Context) error {
	// TODO: Check for already started worker
	if err := w.backend.CreateTaskHub(ctx); err != nil && !errors.Is(err, ErrTaskHubExists) {
		return err
	}
	if err := w.backend.Start(ctx); err != nil {
		return err
	}
	w.logger.Infof("worker started with backend %v", w.backend)

	w.orchestrationWorker.Start(ctx)
	w.activityWorker.Start(ctx)
	return nil
}

// LOCAL PATCH(uphillit): drain the workers BEFORE stopping the backend.
//
// Upstream stopped the backend first, which is wrong in two ways:
//  1. Data race — Backend.Stop nils out the backend's *sql.DB while worker
//     goroutines are still inside ProcessNext -> FetchWorkItem -> the backend,
//     reading that same field (confirmed by -race: sqlite.go ensureDB read vs
//     sqlite.go Stop write).
//  2. Shutdown-time work loss — in-flight work items could no longer persist
//     their completion/abandonment, because CompleteActivityWorkItem and
//     friends hit ErrNotInitialized once the DB handle was gone. Draining
//     first keeps the backend live for exactly as long as its users need it.
//
// Termination argument: StopAndDrain sets the stop flag, cancels the poller
// context, then waits on the pending WaitGroup. Nothing in that path waits on
// Backend.Stop having happened, so moving Stop after it introduces no new wait
// edge and cannot deadlock.
//
// What this actually buys, stated precisely: in-flight items do NOT get to
// complete. StopAndDrain cancels the poller context, and that same context is
// the one handed to processWorkItem, so ProcessWorkItem/CompleteWorkItem fail
// context-canceled and control falls through to AbandonWorkItem — which
// worker.processWorkItem deliberately re-runs on context.Background(). The win
// is that this ABANDON now reaches a live backend and persists, releasing the
// work-item lock for immediate redelivery. Under the old ordering the abandon
// hit ErrNotInitialized, so the item stayed locked and was stranded for the
// full lock timeout before any other worker could pick it up.
//
// Keep this ordering if this fork is ever re-vendored.
func (w *taskHubWorker) Shutdown(ctx context.Context) error {
	w.logger.Info("workers stopping and draining...")

	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		w.orchestrationWorker.StopAndDrain()
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		w.activityWorker.StopAndDrain()
	}()

	// LOCAL PATCH(uphillit): bound the drain by the shutdown context.
	//
	// Upstream's bare wg.Wait() ignores ctx entirely, so the caller's shutdown
	// budget was never enforced. The old Stop-first ordering did not mask this
	// on either backend, and in particular pgxpool.Pool.Close does NOT abort
	// in-flight queries — it BLOCKS until every checked-out resource is returned
	// (puddle/v2 pool.go: `defer p.destructWG.Wait()`), which is the same fact
	// postgres.Stop's comment relies on. So under the old ordering the running
	// query survived on both backends and both were pure work loss: the very
	// next backend call — the complete or the abandon — hit ErrNotInitialized
	// because the handle was already gone. Now that the backend outlives the
	// drain, the opposite hazard appears: a wedged complete/abandon — which
	// deliberately runs on a non-cancellable context.Background(), see
	// worker.processWorkItem — could block shutdown forever. Racing the drain
	// against ctx keeps shutdown bounded.
	//
	// Falling through to Stop with workers still running is MEMORY-safe, and that
	// is all it is. Do not read it as "no work is lost".
	//
	// What is guaranteed: the backends synchronise their DB handle, so a
	// straggler that has not yet called getDB gets a clean ErrNotInitialized
	// instead of a data race or a nil dereference. Both backends nil the handle
	// under the lock and return immediately (postgres closes its pool off this
	// path precisely so Stop cannot re-block on the work the ctx bound just
	// escaped).
	//
	// What is LOST, stated plainly because the whole point of the reordering
	// above was to stop losing it: a straggler that had not reached getDB by the
	// time Stop nils the handle can no longer persist its abandon. That abandon
	// runs on context.Background() (see worker.processWorkItem) SPECIFICALLY so
	// that a cancelled shutdown ctx cannot stop it from being written — but
	// ErrNotInitialized defeats it anyway, so the work item stays locked for the
	// full lock timeout before redelivery. That is verbatim the failure mode the
	// reordering eliminates on the CLEAN path; on the timeout path it survives as
	// a residual. It is bounded (one lock timeout, not forever) and it is the
	// price of keeping shutdown bounded at all, so it is accepted deliberately —
	// but it is real, and shrinking it means giving the drain a bigger budget,
	// not changing anything here.
	//
	// A straggler that already holds a handle keeps using it. On sqlite that is
	// harmless. On postgres it depends on WHAT it holds, and the difference
	// matters. One that already holds a checked-out *pgxpool.Conn or an open
	// pgx.Tx keeps issuing queries with NO error at all, because Close does not
	// reclaim acquired resources — that straggler is precisely what makes
	// postgres's detached pool Close block, and it is why that Close is detached.
	// One that only holds the *pgxpool.Pool fares better but not uniformly: it
	// gets puddle's ErrClosedPool — an error, not a panic — on its next acquire
	// only if a slot is free, because puddle checks closed-ness AFTER acquiring
	// its semaphore and Close does not wake existing waiters. With this fork's
	// default MaxConns of 1 (see NewPostgresOptions), a second straggler
	// therefore BLOCKS behind the wedged first one instead of failing fast, and
	// on a non-cancellable context.Background() abandon it blocks until the first
	// releases. Either way it is an error or a wait, never memory-unsafe.
	drained := make(chan struct{})
	go func() {
		wg.Wait()
		close(drained)
	}()

	// LOCAL PATCH(uphillit): a timed-out drain must be visible to the caller.
	//
	// Previously this path logged a warning and then returned Backend.Stop's
	// error, which is unconditionally nil on both backends. That made a
	// partially-drained shutdown indistinguishable from a clean one to the
	// caller: cmd/worker/main.go does `if err := eng.Shutdown(shutdownCtx); err
	// != nil { logr.Error("Engine shutdown failed", ...) }`, so a shutdown that
	// abandoned work mid-flight logged nothing at all. Join ctx.Err() into the
	// result so the caller can see the drain did not finish, while still
	// stopping the backend either way.
	var drainErr error
	select {
	case <-drained:
		w.logger.Info("finished stopping and draining workers!")
	case <-ctx.Done():
		// LOCAL PATCH(uphillit): prefer the drain when both cases are ready.
		//
		// A select with several ready cases picks uniformly at random, so a drain
		// that completed in the same scheduling instant the ctx expired had a 50%
		// chance of being reported as a timeout — making cmd/worker log "Engine
		// shutdown failed" for a fully clean SIGTERM. Re-checking drained here
		// makes the clean outcome win that tie.
		//
		// Scope, stated precisely: this is ONE non-blocking poll. It grants no
		// extra drain time. A caller that passes an already-expired ctx (the
		// parent repo's engine tests do — `defer cancel()` runs before the
		// t.Cleanup that calls Shutdown) will still, in practice, observe an
		// unfinished drain here and still get the timeout error. That is the
		// intended semantic: a caller offering a zero shutdown budget asked for
		// zero waiting. Backend.Stop below runs either way.
		select {
		case <-drained:
			w.logger.Info("finished stopping and draining workers!")
		default:
			w.logger.Warnf("shutdown context done before workers finished draining (%v); stopping backend anyway", ctx.Err())
			drainErr = fmt.Errorf("workers did not finish draining before shutdown context expired: %w", ctx.Err())
		}
	}

	// LOCAL PATCH(uphillit): Stop must inherit neither the already-expired ctx
	// nor an infinite one.
	//
	// On the timeout branch above ctx is dead, and handing it to Backend.Stop
	// would ask a ctx-respecting Backend to shut down using a context that is
	// already cancelled — failing to stop on exactly the path where stopping
	// matters most. context.WithoutCancel fixes that but overshoots: it strips
	// the DEADLINE too, so a Backend that actually honours the parameter — the
	// very case this patch is written for — would receive an unbounded budget and
	// make Shutdown unbounded again. The bounded-shutdown guarantee would then
	// hold only BY ACCIDENT, because both in-tree backends ignore the parameter.
	//
	// stopContext keeps the caller's values, drops its cancellation, and carries
	// the remaining budget as a fresh deadline. See stopContext above.
	stopCtx, cancelStop := stopContext(ctx)
	defer cancelStop()

	w.logger.Info("backend stopping...")
	stopErr := w.backend.Stop(stopCtx)

	// errors.Join returns nil when both are nil, so the clean path is unchanged.
	return errors.Join(drainErr, stopErr)
}
