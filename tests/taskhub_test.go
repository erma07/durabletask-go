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

func Test_TaskHubWorkerStopsDependencies(t *testing.T) {
	const sentinel = "caller-value"
	ctx := context.WithValue(context.Background(), stopCtxKey{}, sentinel)

	be := mocks.NewBackend(t)
	orchWorker := mocks.NewTaskWorker(t)
	actWorker := mocks.NewTaskWorker(t)

	// Stop is handed context.WithoutCancel(ctx), which is not the same value as
	// ctx, so match on any context here and assert the properties that matter
	// inside Run instead. The value check is what distinguishes WithoutCancel
	// from a bare context.Background(): the latter compiles, passes every other
	// assertion in this file, and silently drops the caller's ctx values (trace
	// spans, request-scoped data) on the shutdown path.
	be.EXPECT().Stop(mock.Anything).Run(func(stopCtx context.Context) {
		assert.Equal(t, sentinel, stopCtx.Value(stopCtxKey{}),
			"Backend.Stop must receive a context derived from the caller's (context.WithoutCancel), preserving its values")
	}).Return(nil).Once()
	orchWorker.EXPECT().StopAndDrain().Return().Once()
	actWorker.EXPECT().StopAndDrain().Return().Once()

	w := backend.NewTaskHubWorker(be, orchWorker, actWorker, logger)
	err := w.Shutdown(ctx)
	assert.NoError(t, err)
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
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	be := mocks.NewBackend(t)
	orchWorker := mocks.NewTaskWorker(t)
	actWorker := mocks.NewTaskWorker(t)

	release := make(chan struct{})
	defer close(release)

	// Simulate a drain that never finishes within the shutdown budget.
	orchWorker.EXPECT().StopAndDrain().Run(func() { <-release }).Return().Once()
	actWorker.EXPECT().StopAndDrain().Return().Once()

	// The backend must still be stopped on the timeout path, and it must NOT be
	// handed the already-expired ctx.
	be.EXPECT().Stop(mock.Anything).Run(func(stopCtx context.Context) {
		assert.NoError(t, stopCtx.Err(),
			"backend.Stop must not receive an already-cancelled context on the drain-timeout path")
	}).Return(nil).Once()

	w := backend.NewTaskHubWorker(be, orchWorker, actWorker, logger)

	done := make(chan error, 1)
	go func() { done <- w.Shutdown(ctx) }()

	select {
	case err := <-done:
		require.Error(t, err, "a drain that exceeded the shutdown budget must be reported to the caller")
		assert.ErrorIs(t, err, context.DeadlineExceeded,
			"the returned error must expose why the drain stopped early; got %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Shutdown did not return once the shutdown context expired; the drain is unbounded")
	}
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
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	be := mocks.NewBackend(t)
	orchWorker := mocks.NewTaskWorker(t)
	actWorker := mocks.NewTaskWorker(t)

	release := make(chan struct{})
	defer close(release)

	orchWorker.EXPECT().StopAndDrain().Run(func() { <-release }).Return().Maybe()
	actWorker.EXPECT().StopAndDrain().Return().Maybe()

	be.EXPECT().Stop(mock.Anything).Run(func(stopCtx context.Context) {
		assert.NoError(t, stopCtx.Err(),
			"backend.Stop must not receive an already-cancelled context, even when the caller's ctx was dead on arrival")
	}).Return(nil).Once()

	w := backend.NewTaskHubWorker(be, orchWorker, actWorker, logger)

	done := make(chan error, 1)
	go func() { done <- w.Shutdown(ctx) }()

	select {
	case err := <-done:
		require.Error(t, err, "an undrained shutdown must be reported to the caller")
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("Shutdown did not return with an already-cancelled context")
	}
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
// reproduce the hang. Only a fully constructed, ACQUIRED resource keeps
// destructWG held, and destructWG is what Close waits on.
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
