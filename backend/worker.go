package backend

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/marusama/semaphore/v2"
)

type TaskWorker interface {
	// Start starts background polling for the activity work items.
	Start(context.Context)

	// ProcessNext attempts to fetch and process a work item. This method returns
	// true if a work item was found and processing started; false otherwise. An
	// error is returned if the context is cancelled.
	ProcessNext(context.Context) (bool, error)

	// StopAndDrain stops the worker and waits for all outstanding work items to finish.
	StopAndDrain()
}

type TaskProcessor interface {
	Name() string
	FetchWorkItem(context.Context) (WorkItem, error)
	ProcessWorkItem(context.Context, WorkItem) error
	AbandonWorkItem(context.Context, WorkItem) error
	CompleteWorkItem(context.Context, WorkItem) error
}

type worker struct {
	options *WorkerOptions
	logger  Logger
	// dispatchSemaphore is for throttling orchestration concurrency.
	dispatchSemaphore semaphore.Semaphore

	// pending is for keeping track of outstanding orchestration executions.
	pending *sync.WaitGroup

	// cancel is used to cancel background polling.
	// It will be nil if background polling isn't started.
	cancel    context.CancelFunc
	processor TaskProcessor
	waiting   bool
	stop      atomic.Bool

	// LOCAL PATCH(uphillit): serialises "observe stop flag + pending.Add(1)"
	// against "set stop flag" so that no Add can race pending.Wait(). See
	// ProcessNext and StopAndDrain below.
	stopMu sync.RWMutex
}

type NewTaskWorkerOptions func(*WorkerOptions)

type WorkerOptions struct {
	MaxParallelWorkItems int32
}

func NewWorkerOptions() *WorkerOptions {
	return &WorkerOptions{
		MaxParallelWorkItems: 1,
	}
}

func WithMaxParallelism(n int32) NewTaskWorkerOptions {
	return func(o *WorkerOptions) {
		o.MaxParallelWorkItems = n
	}
}

func NewTaskWorker(p TaskProcessor, logger Logger, opts ...NewTaskWorkerOptions) TaskWorker {
	options := &WorkerOptions{MaxParallelWorkItems: 1}
	for _, configure := range opts {
		configure(options)
	}
	return &worker{
		processor:         p,
		logger:            logger,
		dispatchSemaphore: semaphore.New(int(options.MaxParallelWorkItems)),
		pending:           &sync.WaitGroup{},
		cancel:            nil, // assigned later
		options:           options,
	}
}

func (w *worker) Name() string {
	return w.processor.Name()
}

func (w *worker) Start(ctx context.Context) {
	// TODO: Check for already started worker
	ctx, cancel := context.WithCancel(ctx)

	// LOCAL PATCH(uphillit): w.cancel and w.stop are both read by StopAndDrain
	// from another goroutine; upstream wrote them here unsynchronised. Publish
	// them under the same lock that guards the stop flag.
	w.stopMu.Lock()
	w.cancel = cancel
	w.stop.Store(false)
	w.stopMu.Unlock()

	go func() {
		var b backoff.BackOff = &backoff.ExponentialBackOff{
			InitialInterval:     50 * time.Millisecond,
			MaxInterval:         5 * time.Second,
			Multiplier:          1.05,
			RandomizationFactor: 0.05,
			Stop:                backoff.Stop,
			Clock:               backoff.SystemClock,
		}
		b = backoff.WithContext(b, ctx)
		b.Reset()

	loop:
		for {
			// returns right away, with "ok" if a work item was found
			ok, err := w.ProcessNext(ctx)

			switch {
			case ok:
				// found a work item - reset the backoff and check for the next item
				b.Reset()
			case err != nil && errors.Is(err, ctx.Err()):
				// there's an error and it's due to the context being canceled
				w.logger.Infof("%v: received cancellation signal", w.Name())
				break loop
			case err != nil:
				// another error was encountered
				// log the error and inject some extra sleep to avoid tight failure loops
				w.logger.Errorf("unexpected worker error: %v. Adding 5 extra seconds of backoff.", err)
				t := time.NewTimer(5 * time.Second)
				select {
				case <-t.C:
					// nop - all good
				case <-ctx.Done():
					if !t.Stop() {
						<-t.C
					}
					w.logger.Infof("%v: received cancellation signal", w.Name())
					break loop
				}
			default:
				// no work item found, so sleep until the next backoff
				t := time.NewTimer(b.NextBackOff())
				select {
				case <-t.C:
					// nop - all good
				case <-ctx.Done():
					if !t.Stop() {
						<-t.C
					}
					w.logger.Infof("%v: received cancellation signal", w.Name())
					break loop
				}
			}
		}

		w.logger.Infof("%v: stopped listening for new work items", w.Name())
	}()
}

func (w *worker) ProcessNext(ctx context.Context) (bool, error) {
	if !w.dispatchSemaphore.TryAcquire(1) {
		w.logger.Debugf("%v: waiting for one of %v in-flight execution(s) to complete", w.Name(), w.dispatchSemaphore.GetCount())
		if err := w.dispatchSemaphore.Acquire(ctx, 1); err != nil {
			// cancelled
			return false, err
		}
	}
	// LOCAL PATCH(uphillit): sync.WaitGroup forbids a positive delta that starts
	// when the counter is zero from running concurrently with Wait. The poller
	// goroutine could previously call pending.Add(1) here after StopAndDrain had
	// already entered pending.Wait(), which -race reports as a genuine race
	// (worker.go pending.Add vs pending.Wait). Checking w.stop under the read
	// lock makes the Add and the stop-flag store mutually exclusive: once
	// StopAndDrain has stored stop=true under the write lock, no further Add can
	// begin, so Wait() is never concurrent with an Add-from-zero.
	//
	// Latent hazard, not currently reachable: Start stores stop=false under the
	// same lock, so a Start racing a StopAndDrain that is already inside
	// pending.Wait() would re-open exactly this window. Nothing does that today —
	// taskHubWorker calls Start and Shutdown in sequence, and there is an
	// upstream "TODO: Check for already started worker" on Start — but a worker
	// restart would need a proper lifecycle state machine here, not just this
	// lock.
	//
	// The deferred release below is not installed yet, so the semaphore token
	// acquired above must be released by hand on this early return.
	w.stopMu.RLock()
	if w.stop.Load() {
		w.stopMu.RUnlock()
		w.dispatchSemaphore.Release(1)
		// nil (not ctx.Err()) takes the caller's `default` branch, which selects
		// on both the backoff timer and ctx.Done(), so the loop exits cleanly
		// once the cancel that follows the stop-flag store lands. Note the
		// backoff is context-wrapped, so after cancel NextBackOff returns
		// backoff.Stop (-1) and the timer fires immediately — the loop spins a
		// couple of cheap iterations rather than sleeping, then takes ctx.Done().
		// Returning ctx.Err() here would be wrong: between the stop store and the
		// cancel it is still nil, and a non-nil non-ctx error would trigger the
		// caller's 5-second penalty sleep and an ERROR log on a clean shutdown.
		return false, nil
	}
	w.pending.Add(1)
	w.stopMu.RUnlock()

	processing := false
	defer func() {
		if !processing {
			w.pending.Done()
			w.dispatchSemaphore.Release(1)
		}
	}()

	wi, err := w.processor.FetchWorkItem(ctx)
	switch {
	case errors.Is(err, ErrNoWorkItems) || wi == nil:
		if !w.waiting {
			w.logger.Debugf("%v: waiting for new work items...", w.Name())
			w.waiting = true
		}
		return false, nil
	case err != nil:
		if !errors.Is(err, ctx.Err()) {
			w.logger.Errorf("%v: failed to fetch work item: %v", w.Name(), err)
		}
		return false, err
	default:
		// process the work-item in the background
		w.waiting = false
		processing = true
		go w.processWorkItem(ctx, wi)
		return true, nil
	}
}

func (w *worker) StopAndDrain() {
	w.logger.Debugf("%v: stop and drain...", w.Name())
	defer w.logger.Debugf("%v: finished stop and drain...", w.Name())

	// LOCAL PATCH(uphillit): store the stop flag under the write lock so it
	// cannot interleave with the pending.Add(1) in ProcessNext. Once this
	// returns, every subsequent ProcessNext observes stop==true and skips the
	// Add, so the pending.Wait() below can never race an Add-from-zero.
	w.stopMu.Lock()
	w.stop.Store(true)
	cancel := w.cancel
	w.stopMu.Unlock()

	// Cancel the background poller and dispatcher(s)
	if cancel != nil {
		cancel()
	}

	// Wait for outstanding work-items to finish processing.
	// TODO: Need to find a way to cancel this if it takes too long for some reason.
	w.pending.Wait()
}

func (w *worker) processWorkItem(ctx context.Context, wi WorkItem) {
	defer w.dispatchSemaphore.Release(1)
	defer w.pending.Done()

	w.logger.Debugf("%v: processing work item: %s", w.Name(), wi)

	if w.stop.Load() {
		if err := w.processor.AbandonWorkItem(context.Background(), wi); err != nil {
			w.logger.Errorf("%v: failed to abandon work item: %v", w.Name(), err)
		}
		return
	}

	if err := w.processor.ProcessWorkItem(ctx, wi); err != nil {
		if errors.Is(err, ctx.Err()) {
			w.logger.Warnf("%v: abandoning work item due to cancellation", w.Name())
		} else {
			w.logger.Errorf("%v: failed to process work item: %v", w.Name(), err)
		}
		if w.stop.Load() {
			ctx = context.Background()
		}
		if err := w.processor.AbandonWorkItem(ctx, wi); err != nil {
			w.logger.Errorf("%v: failed to abandon work item: %v", w.Name(), err)
		}
		return
	}

	if err := w.processor.CompleteWorkItem(ctx, wi); err != nil {
		if errors.Is(err, ctx.Err()) {
			w.logger.Warnf("%v: failed to complete work item due to cancellation", w.Name())
		} else {
			w.logger.Errorf("%v: failed to complete work item: %v", w.Name(), err)
		}
		if w.stop.Load() {
			ctx = context.Background()
		}
		if err := w.processor.AbandonWorkItem(ctx, wi); err != nil {
			w.logger.Errorf("%v: failed to abandon work item: %v", w.Name(), err)
		}
	}

	w.logger.Debugf("%v: work item processed successfully", w.Name())
}
