package pipes

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.xchunk.org/anvil/v2/worker"
)

func recv[T any](t *testing.T, ch <-chan T) (T, bool) {
	t.Helper()
	select {
	case v, ok := <-ch:
		return v, ok
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for value")
		panic("unreachable")
	}
}

func TestPipeSyncForwardsMiddlewareResult(t *testing.T) {
	in, out := make(chan int), make(chan int)
	p := NewPipe(in, out, WithMiddleware(pure(func(v int) int { return v * 2 })))

	go p.Start(context.Background())

	in <- 21
	if got, _ := recv(t, out); got != 42 {
		t.Fatalf("got %d, want 42", got)
	}
	close(in)
}

func TestPipeWorkerPoolForwardsResults(t *testing.T) {
	wp := worker.New[int](2, 1)
	wp.Start(context.Background())
	defer wp.Shutdown()

	in, out := make(chan int), make(chan int)
	p := NewPipe(in, out,
		WithWorkerPool[int, int](wp),
		WithMiddleware(pure(func(v int) int { return v + 1 })),
	)
	go p.Start(context.Background())

	// More items than pool size + queue: used to hang once workers
	// blocked on an unread result channel.
	const n = 10
	go func() {
		for i := 0; i < n; i++ {
			in <- i
		}
		close(in)
	}()

	sum := 0
	for i := 0; i < n; i++ {
		v, _ := recv(t, out)
		sum += v
	}
	if want := n*(n-1)/2 + n; sum != want {
		t.Fatalf("sum = %d, want %d", sum, want)
	}
	if _, ok := recv(t, out); ok {
		t.Fatal("out should be closed after in is closed")
	}
}

func TestPipeAsyncForwardsResults(t *testing.T) {
	in, out := make(chan int), make(chan int)
	p := NewPipe(in, out,
		WithConcurrency[int, int](4),
		WithMiddleware(pure(func(v int) int { return v * 10 })),
	)
	go p.Start(context.Background())

	in <- 1
	in <- 2
	close(in)

	got := 0
	for v := range out {
		got += v
	}
	if got != 30 {
		t.Fatalf("sum = %d, want 30", got)
	}
}

func TestPipeCancelDoesNotCloseIn(t *testing.T) {
	in, out := make(chan int, 1), make(chan string)
	p := NewPipe(in, out, WithMiddleware(pure(func(v int) string { return "x" })))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Start(ctx) }()

	cancel()
	if err, _ := recv(t, done); err != context.Canceled {
		t.Fatalf("Start returned %v, want context.Canceled", err)
	}

	// Writing after cancellation must not panic on a closed channel.
	p.Write(1)
}

func TestStartReturnsOnCancelWithoutConsumer(t *testing.T) {
	cases := map[string]func(ctx context.Context, in chan int) error{
		"pipe": func(ctx context.Context, in chan int) error {
			return NewPipe(in, make(chan int)).Start(ctx)
		},
		"pipe-sync-middleware": func(ctx context.Context, in chan int) error {
			return NewPipe(in, make(chan int), WithMiddleware(pure(func(v int) int { return v }))).Start(ctx)
		},
		"pipe-async": func(ctx context.Context, in chan int) error {
			return NewPipe(in, make(chan int), WithConcurrency[int, int](2), WithMiddleware(pure(func(v int) int { return v }))).Start(ctx)
		},
		"transform": func(ctx context.Context, in chan int) error {
			return NewPipe(in, make(chan int), WithMiddleware(pure(func(v int) int { return v }))).Start(ctx)
		},
	}
	for name, start := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			in := make(chan int, 1)
			in <- 1 // nobody reads out, so the send would block forever

			done := make(chan error, 1)
			go func() { done <- start(ctx, in) }()

			time.Sleep(50 * time.Millisecond)
			cancel()
			if err, _ := recv(t, done); err != context.Canceled {
				t.Fatalf("Start returned %v, want context.Canceled", err)
			}
		})
	}
}

func TestPipeReturnsErrorWhenWorkerPoolClosed(t *testing.T) {
	wp := worker.New[int](1, 1)
	wp.Start(context.Background())
	wp.Shutdown()

	in, out := make(chan int, 1), make(chan int)
	p := NewPipe(in, out,
		WithWorkerPool[int, int](wp),
		WithMiddleware(pure(func(v int) int { return v })),
	)
	in <- 1

	done := make(chan error, 1)
	go func() { done <- p.Start(context.Background()) }()

	if err, _ := recv(t, done); !errors.Is(err, worker.ErrClosed) {
		t.Fatalf("Start returned %v, want ErrPoolClosed", err)
	}
}

func TestPipeCancelWhileWorkerPoolQueueFull(t *testing.T) {
	wp := worker.New[int](1, 0)
	wp.Start(context.Background())
	defer wp.Shutdown()

	block := make(chan struct{})
	defer close(block)

	in, out := make(chan int, 3), make(chan int, 3)
	p := NewPipe(in, out,
		WithWorkerPool[int, int](wp),
		WithMiddleware(func(ctx context.Context, v int) (int, error) {
			select {
			case <-block:
			case <-ctx.Done(): // the pipe's cancellation reaches the middleware
			}
			return v, nil
		}),
	)
	for i := 0; i < 3; i++ {
		in <- i
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Start(ctx) }()

	// The single worker is stuck in the middleware and the queue has no
	// room, so Start is blocked in Submit.
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Start returned %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after cancel")
	}
}

func TestPauseBlocksReadAndWriteUntilResume(t *testing.T) {
	in, out := make(chan int, 1), make(chan int, 1)
	p := NewPipe(in, out)

	p.Pause()

	wrote := make(chan struct{})
	go func() { p.Write(1); close(wrote) }()

	select {
	case <-wrote:
		t.Fatal("Write did not block while paused")
	case <-time.After(50 * time.Millisecond):
	}

	p.Resume()
	recv(t, wrote)

	// Same for Read.
	out <- 9
	p.Pause()
	read := make(chan int, 1)
	go func() { v, _ := p.Read(); read <- v }()
	select {
	case <-read:
		t.Fatal("Read did not block while paused")
	case <-time.After(50 * time.Millisecond):
	}
	p.Resume()
	if v, _ := recv(t, read); v != 9 {
		t.Fatalf("Read = %d, want 9", v)
	}
}

func TestPipePauseResume(t *testing.T) {
	in, out := make(chan int, 1), make(chan string, 1)
	p := NewPipe(in, out, WithMiddleware(pure(func(v int) string { return "x" })))

	p.Pause()
	wrote := make(chan struct{})
	go func() { p.Write(1); close(wrote) }()
	select {
	case <-wrote:
		t.Fatal("Write did not block while paused")
	case <-time.After(50 * time.Millisecond):
	}
	p.Resume()
	recv(t, wrote)
}

func TestPauseGateZeroValueIsUsable(t *testing.T) {
	var g pauseGate
	ctx := context.Background()
	if err := g.wait(ctx, nil, nil); err != nil { // not paused: returns at once
		t.Fatal(err)
	}

	g.pause()
	g.pause() // pausing twice is fine
	released := make(chan struct{})
	go func() { g.wait(ctx, nil, nil); close(released) }()

	select {
	case <-released:
		t.Fatal("wait returned while paused")
	case <-time.After(50 * time.Millisecond):
	}
	g.resume()
	recv(t, released)
}

func TestPauseGateWaitIsCancellable(t *testing.T) {
	var g pauseGate
	g.pause()
	defer g.resume()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := g.wait(ctx, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("wait = %v, want context.Canceled", err)
	}

	stop, errStop := make(chan struct{}), errors.New("stop")
	close(stop)
	if err := g.wait(context.Background(), stop, errStop); err != errStop {
		t.Fatalf("wait = %v, want the stop error", err)
	}
}

func TestPipeWithoutMiddlewareForwards(t *testing.T) {
	in, out := make(chan string), make(chan string)
	go NewPipe(in, out).Start(context.Background())

	in <- "a"
	if got, _ := recv(t, out); got != "a" {
		t.Fatalf("got %q, want a", got)
	}
	close(in)
}

func TestPipeWithoutMiddlewareForwardsNilInterface(t *testing.T) {
	in, out := make(chan error), make(chan error)
	go NewPipe(in, out).Start(context.Background())

	in <- nil
	if got, ok := recv(t, out); !ok || got != nil {
		t.Fatalf("got %v, %v; want nil, true", got, ok)
	}
	close(in)
}

func TestPipeWithoutMiddlewareReturnsError(t *testing.T) {
	in, out := make(chan int), make(chan string)
	p := NewPipe[int, string](in, out)

	if err := p.Start(context.Background()); !errors.Is(err, ErrMiddlewareRequired) {
		t.Fatalf("Start returned %v, want ErrMiddlewareRequired", err)
	}
	if _, ok := <-out; ok {
		t.Fatal("out should be closed after a failed Start")
	}
}

func TestPipeAsync(t *testing.T) {
	in, out := make(chan int), make(chan string)
	p := NewPipe(in, out,
		WithConcurrency[int, string](4),
		WithMiddleware(pure(func(v int) string { return strconv.Itoa(v) })),
	)
	go p.Start(context.Background())

	go func() {
		for i := 0; i < 5; i++ {
			in <- i
		}
		close(in)
	}()

	var got []string
	for v := range out {
		got = append(got, v)
	}
	sort.Strings(got)
	if want := "0 1 2 3 4"; strings.Join(got, " ") != want {
		t.Fatalf("got %v, want %s", got, want)
	}
}

func TestPipeWorkerPool(t *testing.T) {
	wp := worker.New[string](2, 1)
	wp.Start(context.Background())
	defer wp.Shutdown()

	in, out := make(chan int), make(chan string)
	p := NewPipe(in, out,
		WithWorkerPool[int, string](wp),
		WithMiddleware(pure(func(v int) string { return strconv.Itoa(v * 2) })),
	)
	go p.Start(context.Background())

	go func() {
		for i := 1; i <= 6; i++ {
			in <- i
		}
		close(in)
	}()

	n := 0
	for range out {
		n++
	}
	if n != 6 {
		t.Fatalf("received %d results, want 6", n)
	}
}

func TestWithConcurrencyLimitsInFlightCalls(t *testing.T) {
	const limit, total = 3, 12

	var cur, peak atomic.Int32
	in, out := make(chan int), make(chan int, total)
	p := NewPipe(in, out,
		WithConcurrency[int, int](limit),
		WithMiddleware(pure(func(v int) int {
			n := cur.Add(1)
			for {
				old := peak.Load()
				if n <= old || peak.CompareAndSwap(old, n) {
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
			cur.Add(-1)
			return v
		})),
	)
	go p.Start(context.Background())

	go func() {
		for i := 0; i < total; i++ {
			in <- i
		}
		close(in)
	}()

	n := 0
	for range out {
		n++
	}
	if n != total {
		t.Fatalf("got %d results, want %d", n, total)
	}
	if got := peak.Load(); got != limit {
		t.Fatalf("peak concurrency = %d, want exactly %d", got, limit)
	}
}

func TestWithConcurrencyRejectsNonPositive(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic")
		}
	}()
	WithConcurrency[int, int](0)
}

func TestWithConcurrencyAndWorkerPoolLastWins(t *testing.T) {
	wp := worker.New[int](1, 1)

	p := NewPipe(make(chan int), make(chan int), WithWorkerPool[int, int](wp), WithConcurrency[int, int](2))
	if p.executor != nil || p.concurrency != 2 {
		t.Fatalf("WithConcurrency after WithWorkerPool: pool=%v concurrency=%d", p.executor, p.concurrency)
	}

	p = NewPipe(make(chan int), make(chan int), WithConcurrency[int, int](2), WithWorkerPool[int, int](wp))
	if p.executor != Executor[int](wp) || p.concurrency != 0 {
		t.Fatalf("WithWorkerPool after WithConcurrency: pool=%v concurrency=%d", p.executor, p.concurrency)
	}
}

func parsePositive(_ context.Context, s string) (int, error) {
	n, err := strconv.Atoi(s)
	if err == nil && n < 0 {
		err = errors.New("negative")
	}
	return n, err
}

func collect[T any](ch <-chan T) []T {
	var all []T
	for v := range ch {
		all = append(all, v)
	}
	return all
}

func TestMiddlewareErrSkipsFailedValuesAndReportsThem(t *testing.T) {
	for name, opts := range map[string][]Option[string, int]{
		"sync":        nil,
		"concurrency": {WithConcurrency[string, int](2)},
	} {
		t.Run(name, func(t *testing.T) {
			var mu sync.Mutex
			var errs []error

			in, out := make(chan string), make(chan int)
			opts = append(opts,
				WithMiddleware(parsePositive),
				WithErrorHandler[string, int](func(err error) {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
				}),
			)
			go NewPipe(in, out, opts...).Start(context.Background())

			go func() {
				for _, s := range []string{"1", "x", "2", "-3", "4"} {
					in <- s
				}
				close(in)
			}()

			got := collect(out)
			sort.Ints(got)
			if fmt.Sprint(got) != "[1 2 4]" {
				t.Fatalf("results = %v, want [1 2 4]", got)
			}
			if len(errs) != 2 {
				t.Fatalf("handler got %d errors (%v), want 2", len(errs), errs)
			}
		})
	}
}

func TestMiddlewareErrWithoutHandlerDropsSilently(t *testing.T) {
	in, out := make(chan string), make(chan int)
	go NewPipe(in, out, WithMiddleware(parsePositive)).Start(context.Background())

	go func() { in <- "bad"; in <- "7"; close(in) }()

	if got := collect(out); fmt.Sprint(got) != "[7]" {
		t.Fatalf("results = %v, want [7]", got)
	}
}

func TestMiddlewareErrReceivesStartContext(t *testing.T) {
	type key struct{}
	ctx := context.WithValue(context.Background(), key{}, 99)

	in, out := make(chan int), make(chan int)
	go NewPipe(in, out, WithMiddleware(func(ctx context.Context, v int) (int, error) {
		return ctx.Value(key{}).(int), nil
	})).Start(ctx)

	in <- 0
	if got, _ := recv(t, out); got != 99 {
		t.Fatalf("got %d, want the value from the Start context", got)
	}
	close(in)
}

func TestWorkerPoolFailuresGoToErrorHandler(t *testing.T) {
	wp := worker.New[int](1, 1)
	wp.Start(context.Background())
	defer wp.Shutdown()

	errc := make(chan error, 1)
	in, out := make(chan string), make(chan int)
	p := NewPipe(in, out,
		WithWorkerPool[string, int](wp),
		WithMiddleware(parsePositive),
		WithErrorHandler[string, int](func(err error) { errc <- err }),
	)
	go p.Start(context.Background())

	go func() { in <- "nope"; in <- "5"; close(in) }()

	if got := collect(out); fmt.Sprint(got) != "[5]" {
		t.Fatalf("results = %v, want [5]", got)
	}
	if err, _ := recv(t, errc); err == nil {
		t.Fatal("handler got a nil error")
	}
}

// pure adapts a function that can't fail and doesn't need the context.
func pure[In, Out any](f func(In) Out) Middleware[In, Out] {
	return func(_ context.Context, v In) (Out, error) { return f(v), nil }
}

func TestStartTwiceReturnsErrAlreadyStarted(t *testing.T) {
	in, out := make(chan int), make(chan int)
	p := NewPipe(in, out)
	close(in)
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("first Start = %v, want nil", err)
	}
	if err := p.Start(context.Background()); !errors.Is(err, ErrAlreadyStarted) {
		t.Fatalf("second Start = %v, want ErrAlreadyStarted", err)
	}
}

func TestStartTwiceAfterMiddlewareRequired(t *testing.T) {
	p := NewPipe(make(chan int), make(chan string))
	if err := p.Start(context.Background()); !errors.Is(err, ErrMiddlewareRequired) {
		t.Fatalf("first Start = %v, want ErrMiddlewareRequired", err)
	}
	if err := p.Start(context.Background()); !errors.Is(err, ErrAlreadyStarted) {
		t.Fatalf("second Start = %v, want ErrAlreadyStarted", err)
	}
}

func TestNewPipeRejectsNilChannels(t *testing.T) {
	for name, build := range map[string]func(){
		"in":  func() { NewPipe[int, int](nil, make(chan int)) },
		"out": func() { NewPipe[int, int](make(chan int), nil) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if r, _ := recover().(string); !strings.HasPrefix(r, "pipes: ") {
					t.Fatalf("recovered %q, want a pipes: panic", r)
				}
			}()
			build()
		})
	}
}

func TestNewPipeSkipsNilOptions(t *testing.T) {
	in, out := make(chan int), make(chan int)
	go NewPipe(in, out, nil, WithMiddleware(pure(func(v int) int { return v + 1 }))).Start(context.Background())
	in <- 1
	if got, _ := recv(t, out); got != 2 {
		t.Fatalf("got %d, want 2", got)
	}
	close(in)
}

// modes lists the three ways a pipe can run its middleware. The worker
// pool is started with ctx and shut down when the test ends.
func modes(t *testing.T, ctx context.Context) map[string]Option[int, int] {
	wp := worker.New[int](2, 2)
	wp.Start(ctx)
	t.Cleanup(wp.Shutdown)
	return map[string]Option[int, int]{
		"sequential":  nil,
		"concurrency": WithConcurrency[int, int](2),
		"worker-pool": WithWorkerPool[int, int](wp),
	}
}

func TestMiddlewareReceivesStartContextInAllModes(t *testing.T) {
	type key struct{}
	for name, mode := range modes(t, context.Background()) {
		t.Run(name, func(t *testing.T) {
			ctx := context.WithValue(context.Background(), key{}, 99)
			in, out := make(chan int), make(chan int)
			go NewPipe(in, out, mode, WithMiddleware(func(ctx context.Context, v int) (int, error) {
				n, _ := ctx.Value(key{}).(int)
				return n, nil
			})).Start(ctx)

			in <- 0
			if got, _ := recv(t, out); got != 99 {
				t.Fatalf("got %d, want the value from the Start context", got)
			}
			close(in)
		})
	}
}

func TestPipeCancelReachesRunningMiddlewareInAllModes(t *testing.T) {
	for name, mode := range modes(t, context.Background()) {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			started := make(chan struct{})
			in, out := make(chan int, 1), make(chan int)
			p := NewPipe(in, out, mode, WithMiddleware(func(ctx context.Context, v int) (int, error) {
				close(started)
				<-ctx.Done()
				return 0, ctx.Err()
			}))
			in <- 1

			done := make(chan error, 1)
			go func() { done <- p.Start(ctx) }()
			recv(t, started)
			cancel()
			if err, _ := recv(t, done); !errors.Is(err, context.Canceled) {
				t.Fatalf("Start = %v, want context.Canceled", err)
			}
		})
	}
}

func TestMiddlewarePanicIsReportedInAllModes(t *testing.T) {
	for name, mode := range modes(t, context.Background()) {
		t.Run(name, func(t *testing.T) {
			errc := make(chan error, 2)
			in, out := make(chan int), make(chan int)
			p := NewPipe(in, out, mode,
				WithMiddleware(func(_ context.Context, v int) (int, error) {
					if v == 0 {
						panic("boom")
					}
					return v, nil
				}),
				WithErrorHandler[int, int](func(err error) { errc <- err }),
			)
			done := make(chan error, 1)
			go func() { done <- p.Start(context.Background()) }()

			go func() { in <- 0; in <- 1; close(in) }()
			if got := collect(out); fmt.Sprint(got) != "[1]" {
				t.Fatalf("results = %v, want [1]", got)
			}
			var pe *worker.PanicError
			if err, _ := recv(t, errc); !errors.As(err, &pe) || pe.Value != "boom" {
				t.Fatalf("handler got %v, want a *worker.PanicError", err)
			}
			if err, _ := recv(t, done); err != nil {
				t.Fatalf("Start = %v, want nil", err)
			}
		})
	}
}

func TestErrorHandlerPanicStopsPipe(t *testing.T) {
	in, out := make(chan int), make(chan int)
	p := NewPipe(in, out,
		WithConcurrency[int, int](2),
		WithMiddleware(func(context.Context, int) (int, error) { return 0, errors.New("fail") }),
		WithErrorHandler[int, int](func(error) { panic("handler") }),
	)
	done := make(chan error, 1)
	go func() { done <- p.Start(context.Background()) }()
	in <- 1

	var pe *worker.PanicError
	if err, _ := recv(t, done); !errors.As(err, &pe) || pe.Value != "handler" {
		t.Fatalf("Start = %v, want a *worker.PanicError from the handler", err)
	}
}

func TestWorkerPoolModeHasBackpressure(t *testing.T) {
	wp := worker.New[int](2, 2)
	wp.Start(context.Background())
	defer wp.Shutdown()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	in, out := make(chan int), make(chan int) // nobody reads out
	p := NewPipe(in, out,
		WithWorkerPool[int, int](wp),
		WithMiddleware(pure(func(v int) int { return v })),
	)
	done := make(chan error, 1)
	go func() { done <- p.Start(ctx) }()

	accepted := 0
	for accepted < 100 {
		select {
		case in <- accepted:
			accepted++
			continue
		case <-time.After(50 * time.Millisecond):
		}
		break
	}
	// 2 workers blocked on the collector, 2 queued tasks, 1 value at the
	// collector and 1 in the intake waiting for room in the queue.
	if accepted > 6 {
		t.Fatalf("accepted %d values without a consumer, want at most 6", accepted)
	}

	cancel()
	if err, _ := recv(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start = %v, want context.Canceled", err)
	}
}

func TestPipeStopsWhenPoolContextIsDone(t *testing.T) {
	poolCtx, cancelPool := context.WithCancel(context.Background())
	wp := worker.New[int](1, 4)
	wp.Start(poolCtx)
	defer wp.Shutdown()
	cancelPool()

	in, out := make(chan int, 3), make(chan int, 3)
	p := NewPipe(in, out,
		WithWorkerPool[int, int](wp),
		WithMiddleware(pure(func(v int) int { return v })),
	)
	for i := range 3 {
		in <- i
	}
	close(in)

	if err := p.Start(context.Background()); !errors.Is(err, worker.ErrStopped) {
		t.Fatalf("Start = %v, want worker.ErrStopped", err)
	}
}

func TestFailureHandlerGetsTheValue(t *testing.T) {
	for name, mode := range modes(t, context.Background()) {
		t.Run(name, func(t *testing.T) {
			type key struct{}
			ctx := context.WithValue(context.Background(), key{}, "v")

			var mu sync.Mutex
			failed := map[int]bool{}
			in, out := make(chan int), make(chan int)
			go NewPipe(in, out, mode,
				WithMiddleware(func(_ context.Context, v int) (int, error) {
					if v%2 == 1 {
						return 0, errors.New("odd")
					}
					return v, nil
				}),
				WithFailureHandler[int, int](func(ctx context.Context, v int, err error) {
					if ctx.Value(key{}) != "v" || err == nil {
						t.Errorf("handler got ctx without the Start value or a nil error")
					}
					mu.Lock()
					failed[v] = true
					mu.Unlock()
				}),
			).Start(ctx)

			go func() {
				for i := range 6 {
					in <- i
				}
				close(in)
			}()
			collect(out)
			if fmt.Sprint(failed) != "map[1:true 3:true 5:true]" {
				t.Fatalf("failed = %v, want the odd values", failed)
			}
		})
	}
}

func TestStopOnErrorReturnsFirstError(t *testing.T) {
	for name, mode := range modes(t, context.Background()) {
		t.Run(name, func(t *testing.T) {
			bad := errors.New("bad")
			in, out := make(chan int), make(chan int, 10)
			p := NewPipe(in, out, mode,
				WithStopOnError[int, int](),
				WithMiddleware(func(_ context.Context, v int) (int, error) {
					if v == 3 {
						return 0, bad
					}
					return v, nil
				}),
			)
			done := make(chan error, 1)
			go func() { done <- p.Start(context.Background()) }()

			// Keep feeding until the pipe stops; in is never closed.
			stopped := make(chan struct{})
			defer close(stopped)
			go func() {
				for i := 0; ; i++ {
					select {
					case in <- i:
					case <-stopped:
						return
					}
				}
			}()
			if err, _ := recv(t, done); !errors.Is(err, bad) {
				t.Fatalf("Start = %v, want the middleware error", err)
			}
		})
	}
}

func TestCancellationReportsDroppedValues(t *testing.T) {
	for name, mode := range modes(t, context.Background()) {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			dropped := make(chan error, 10)

			in, out := make(chan int), make(chan int) // nobody reads out
			p := NewPipe(in, out, mode,
				WithMiddleware(pure(func(v int) int { return v })),
				WithFailureHandler[int, int](func(_ context.Context, v int, err error) { dropped <- err }),
			)
			done := make(chan error, 1)
			go func() { done <- p.Start(ctx) }()

			in <- 1 // taken by the pipe, but it can't reach out
			time.Sleep(20 * time.Millisecond)
			cancel()

			if err, _ := recv(t, done); !errors.Is(err, context.Canceled) {
				t.Fatalf("Start = %v, want context.Canceled", err)
			}
			if err, _ := recv(t, dropped); !errors.Is(err, ErrDropped) || !errors.Is(err, context.Canceled) {
				t.Fatalf("handler got %v, want ErrDropped wrapping context.Canceled", err)
			}
		})
	}
}

func TestStartReturnsCancellationWhenFinalValueIsDropped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	in, out := make(chan int, 1), make(chan int)
	p := NewPipe(in, out, WithConcurrency[int, int](1), WithMiddleware(pure(func(v int) int { return v })))
	in <- 1
	close(in) // the input is complete, but its only value never reaches out

	done := make(chan error, 1)
	go func() { done <- p.Start(ctx) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	if err, _ := recv(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start = %v, want context.Canceled: a value was lost", err)
	}
}

func TestDrainTimeoutLetsInFlightValuesThrough(t *testing.T) {
	for name, mode := range modes(t, context.Background()) {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			started, release := make(chan struct{}), make(chan struct{})
			in, out := make(chan int), make(chan int, 1)
			p := NewPipe(in, out, mode,
				WithDrainTimeout[int, int](time.Second),
				WithMiddleware(func(ctx context.Context, v int) (int, error) {
					close(started)
					select {
					case <-release:
						return v * 10, nil
					case <-ctx.Done():
						return 0, ctx.Err()
					}
				}),
			)
			done := make(chan error, 1)
			go func() { done <- p.Start(ctx) }()

			in <- 7
			recv(t, started)
			cancel() // the middleware must not see this
			time.Sleep(20 * time.Millisecond)
			close(release)

			if got, _ := recv(t, out); got != 70 {
				t.Fatalf("got %d, want the drained value 70", got)
			}
			if err, _ := recv(t, done); !errors.Is(err, context.Canceled) {
				t.Fatalf("Start = %v, want context.Canceled", err)
			}
		})
	}
}

func TestDrainTimeoutExpires(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	dropped := make(chan error, 1)
	in, out := make(chan int), make(chan int) // nobody reads out
	p := NewPipe(in, out,
		WithDrainTimeout[int, int](30*time.Millisecond),
		WithFailureHandler[int, int](func(_ context.Context, _ int, err error) { dropped <- err }),
	)
	done := make(chan error, 1)
	go func() { done <- p.Start(ctx) }()

	in <- 1
	cancel()
	if err, _ := recv(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start = %v, want context.Canceled", err)
	}
	if err, _ := recv(t, dropped); !errors.Is(err, ErrDropped) {
		t.Fatalf("handler got %v, want ErrDropped", err)
	}
}

func TestKeepOutOpenAllowsFanIn(t *testing.T) {
	out := make(chan int)
	var wg sync.WaitGroup
	for i := range 2 {
		in := make(chan int, 1)
		in <- i
		close(in)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := NewPipe(in, out, WithKeepOutOpen[int, int]()).Start(context.Background()); err != nil {
				t.Error(err)
			}
		}()
	}
	go func() { wg.Wait(); close(out) }()

	got := collect(out)
	sort.Ints(got)
	if fmt.Sprint(got) != "[0 1]" {
		t.Fatalf("got %v, want [0 1]", got)
	}
}

func TestDoneAndErr(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := NewPipe(make(chan int), make(chan int))
	go p.Start(ctx)

	if p.Err() != nil {
		t.Fatal("Err before Start returned is not nil")
	}
	cancel()
	recv(t, p.Done())
	if !errors.Is(p.Err(), context.Canceled) {
		t.Fatalf("Err = %v, want context.Canceled", p.Err())
	}
}

func TestWriteCtxAndReadCtx(t *testing.T) {
	in, out := make(chan int), make(chan int)
	p := NewPipe(in, out, WithMiddleware(pure(func(v int) int { return v * 2 })))
	go p.Start(context.Background())
	ctx := context.Background()

	go func() {
		if err := p.WriteCtx(ctx, 21); err != nil {
			t.Error(err)
		}
		p.CloseInput()
	}()
	if v, err := p.ReadCtx(ctx); v != 42 || err != nil {
		t.Fatalf("ReadCtx = %d, %v; want 42, nil", v, err)
	}
	if _, err := p.ReadCtx(ctx); !errors.Is(err, ErrStopped) {
		t.Fatalf("ReadCtx after the end = %v, want ErrStopped", err)
	}
	if err := p.WriteCtx(ctx, 1); !errors.Is(err, ErrStopped) && !errors.Is(err, ErrInputClosed) {
		t.Fatalf("WriteCtx after CloseInput = %v, want ErrInputClosed or ErrStopped", err)
	}
	if err := p.Err(); err != nil {
		t.Fatalf("Start = %v, want nil after CloseInput", err)
	}
}

func TestWriteCtxReturnsWhenPipeStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := NewPipe(make(chan int), make(chan int))
	go p.Start(ctx)
	cancel()
	recv(t, p.Done())

	if err := p.WriteCtx(context.Background(), 1); !errors.Is(err, ErrStopped) {
		t.Fatalf("WriteCtx = %v, want ErrStopped", err)
	}
}

func TestWriteCtxCancelledWhilePaused(t *testing.T) {
	p := NewPipe(make(chan int), make(chan int))
	p.Pause()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := p.WriteCtx(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WriteCtx = %v, want DeadlineExceeded", err)
	}
	if _, err := p.ReadCtx(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ReadCtx = %v, want DeadlineExceeded", err)
	}
}

func TestCloseInputReleasesBlockedWriter(t *testing.T) {
	p := NewPipe(make(chan int), make(chan int)) // not started: nobody reads in
	errc := make(chan error, 1)
	go func() { errc <- p.WriteCtx(context.Background(), 1) }()
	time.Sleep(20 * time.Millisecond)

	p.CloseInput()
	p.CloseInput() // idempotent
	if err, _ := recv(t, errc); !errors.Is(err, ErrInputClosed) {
		t.Fatalf("WriteCtx = %v, want ErrInputClosed", err)
	}
}

func TestPausableProcessingStopsIntake(t *testing.T) {
	in, out := make(chan int, 1), make(chan int, 1)
	p := NewPipe(in, out, WithPausableProcessing[int, int]())
	p.Pause()
	go p.Start(context.Background())

	in <- 1 // goes directly into the channel, bypassing the gate
	select {
	case <-out:
		t.Fatal("a value was processed while paused")
	case <-time.After(50 * time.Millisecond):
	}

	p.Resume()
	if got, _ := recv(t, out); got != 1 {
		t.Fatalf("got %d, want 1", got)
	}
	close(in)
}

func TestPausedPipeStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := NewPipe(make(chan int), make(chan int), WithPausableProcessing[int, int]())
	p.Pause()
	go p.Start(ctx)
	cancel()
	recv(t, p.Done())
	if !errors.Is(p.Err(), context.Canceled) {
		t.Fatalf("Err = %v, want context.Canceled", p.Err())
	}
}

func TestForward(t *testing.T) {
	in, out := make(chan string), make(chan string)
	p := Forward(in, out)
	go p.Start(context.Background())

	in <- "a"
	if got, _ := recv(t, out); got != "a" {
		t.Fatalf("got %q, want a", got)
	}
	close(in)
	recv(t, p.Done())
	if p.Err() != nil {
		t.Fatalf("Start = %v, want nil", p.Err())
	}
}

func TestForwardWithMiddleware(t *testing.T) {
	in, out := make(chan int), make(chan int)
	go Forward(in, out, WithMiddleware(pure(func(v int) int { return -v }))).Start(context.Background())
	in <- 3
	if got, _ := recv(t, out); got != -3 {
		t.Fatalf("got %d, want -3", got)
	}
	close(in)
}

// inlineExecutor runs every task on a goroutine of its own.
type inlineExecutor struct{ calls atomic.Int32 }

func (e *inlineExecutor) SubmitCtx(ctx context.Context, task worker.Task[int]) error {
	e.calls.Add(1)
	go func() {
		v, err := task.Exec(ctx)
		task.Result <- worker.Response[int]{Value: v, Err: err}
	}()
	return nil
}

func TestWithExecutorAcceptsCustomExecutor(t *testing.T) {
	e := &inlineExecutor{}
	in, out := make(chan int), make(chan int)
	go NewPipe(in, out, WithExecutor[int, int](e), WithMiddleware(pure(func(v int) int { return v + 1 }))).Start(context.Background())

	go func() { in <- 1; in <- 2; close(in) }()
	got := collect(out)
	sort.Ints(got)
	if fmt.Sprint(got) != "[2 3]" || e.calls.Load() != 2 {
		t.Fatalf("got %v with %d calls, want [2 3] with 2", got, e.calls.Load())
	}
}

func TestWithWorkerPoolNilIsSequential(t *testing.T) {
	p := NewPipe(make(chan int), make(chan int), WithWorkerPool[int, int](nil))
	if p.executor != nil {
		t.Fatal("a nil pool set a non-nil executor")
	}
}

func TestOrderedKeepsInputOrder(t *testing.T) {
	for name, mode := range modes(t, context.Background()) {
		t.Run(name, func(t *testing.T) {
			const n = 20
			in, out := make(chan int), make(chan int)
			go NewPipe(in, out, mode, WithOrdered[int, int](),
				WithMiddleware(pure(func(v int) int {
					// Later values finish first.
					time.Sleep(time.Duration(n-v) * time.Millisecond / 4)
					return v
				})),
			).Start(context.Background())

			go func() {
				for i := range n {
					in <- i
				}
				close(in)
			}()
			got := collect(out)
			for i, v := range got {
				if v != i {
					t.Fatalf("got %v, want 0..%d in order", got, n-1)
				}
			}
			if len(got) != n {
				t.Fatalf("got %d values, want %d", len(got), n)
			}
		})
	}
}

func TestOrderedBoundsTheBuffer(t *testing.T) {
	const limit = 3
	release := make(chan struct{})
	var taken atomic.Int32

	in, out := make(chan int), make(chan int)
	p := NewPipe(in, out, WithConcurrency[int, int](limit), WithOrdered[int, int](),
		WithMiddleware(func(_ context.Context, v int) (int, error) {
			if v == 0 {
				<-release // the head of the line is slow
			}
			return v, nil
		}),
	)
	go p.Start(context.Background())

	go func() {
		for i := range 10 {
			in <- i
			taken.Add(1)
		}
		close(in)
	}()
	time.Sleep(50 * time.Millisecond)
	if got := taken.Load(); got > limit+1 {
		t.Fatalf("the pipe took %d values while the oldest was pending, want at most %d", got, limit+1)
	}
	close(release)
	if got := collect(out); fmt.Sprint(got) != "[0 1 2 3 4 5 6 7 8 9]" {
		t.Fatalf("got %v, want 0..9 in order", got)
	}
}

func TestPipeReleasesPoolWorkersWhenDone(t *testing.T) {
	wp := worker.New[int](1, 0)
	wp.Start(context.Background())
	defer wp.Shutdown()

	in, out := make(chan int), make(chan int)
	p := NewPipe(in, out, WithWorkerPool[int, int](wp), WithMiddleware(pure(func(v int) int { return v })))
	go p.Start(context.Background())
	go func() { in <- 1; close(in) }()
	collect(out)
	recv(t, p.Done())

	// The only worker must be free again: it used to stay blocked on the
	// pool's Response for the last value after the pipe had finished.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if v, err := wp.Do(ctx, func(context.Context) (int, error) { return 5, nil }); v != 5 || err != nil {
		t.Fatalf("Do = %d, %v; want 5, nil", v, err)
	}
}
