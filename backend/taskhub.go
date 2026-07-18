package backend

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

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
	// Falling through to Stop with workers still running is safe because the
	// backends now synchronise their DB handle: a straggler that has not yet
	// called getDB gets a clean ErrNotInitialized instead of a data race or a nil
	// dereference. Both backends nil the handle under the lock and return
	// immediately (postgres closes its pool off this path precisely so Stop
	// cannot re-block on the work the ctx bound just escaped). A straggler that
	// already holds a handle keeps using it: harmless on sqlite, and on postgres
	// it surfaces as a "closed pool" error rather than a panic.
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

	// LOCAL PATCH(uphillit): Stop must not inherit the already-expired ctx.
	//
	// On the timeout branch above ctx is dead, and handing it to Backend.Stop
	// would ask a ctx-respecting Backend to shut down using a context that is
	// already cancelled — failing to stop on exactly the path where stopping
	// matters most. Inert for the two in-tree backends (both ignore the
	// parameter), but the contract shouldn't depend on that.
	w.logger.Info("backend stopping...")
	stopErr := w.backend.Stop(context.WithoutCancel(ctx))

	// errors.Join returns nil when both are nil, so the clean path is unchanged.
	return errors.Join(drainErr, stopErr)
}
