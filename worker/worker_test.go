package worker

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func recv[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for response")
		panic("unreachable")
	}
}

func TestWorkerPassesContextToExec(t *testing.T) {
	type key struct{}
	ctx := context.WithValue(context.Background(), key{}, "v")

	wp := New[string](1, 1)
	wp.Start(ctx)
	defer wp.Shutdown()

	res := make(chan Response[string], 1)
	wp.Submit(Task[string]{
		Result: res,
		Exec: func(ctx context.Context) (string, error) {
			return ctx.Value(key{}).(string), nil
		},
	})
	if got := recv(t, res); got.Value != "v" || got.Err != nil {
		t.Fatalf("got %+v, want value from the pool context", got)
	}
}

func TestWorkerSkipsTasksAfterCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	wp := New[int](1, 1)
	defer wp.Shutdown()

	// Queue the task first, so it is dequeued only after the cancel.
	var ran atomic.Bool
	res := make(chan Response[int], 1)
	wp.Submit(Task[int]{
		Result: res,
		Exec: func(context.Context) (int, error) {
			ran.Store(true)
			return 1, nil
		},
	})
	cancel()
	wp.Start(ctx)
	if got := recv(t, res); !errors.Is(got.Err, context.Canceled) || !errors.Is(got.Err, ErrStopped) {
		t.Fatalf("Err = %v, want ErrStopped wrapping context.Canceled", got.Err)
	}
	if ran.Load() {
		t.Fatal("Exec ran after the pool context was cancelled")
	}
}

func TestWorkerRecoversFromPanic(t *testing.T) {
	wp := New[int](1, 2)
	wp.Start(context.Background())
	defer wp.Shutdown()

	bad, good := make(chan Response[int], 1), make(chan Response[int], 1)
	wp.Submit(Task[int]{
		Result: bad,
		Exec:   func(context.Context) (int, error) { panic("boom") },
	})
	wp.Submit(Task[int]{
		Result: good,
		Exec:   func(context.Context) (int, error) { return 7, nil },
	})

	if got := recv(t, bad); got.Err == nil {
		t.Fatal("expected an error from the panicking task")
	}
	// The single worker must have survived to run the next task.
	if got := recv(t, good); got.Value != 7 || got.Err != nil {
		t.Fatalf("got %+v, want 7", got)
	}
}

func TestWorkerNilResultChannel(t *testing.T) {
	wp := New[int](1, 2)
	wp.Start(context.Background())
	defer wp.Shutdown()

	wp.Submit(Task[int]{Exec: func(context.Context) (int, error) { return 1, nil }})

	// The only worker must not be stuck on the fire-and-forget task.
	res := make(chan Response[int], 1)
	wp.Submit(Task[int]{
		Result: res,
		Exec:   func(context.Context) (int, error) { return 2, nil },
	})
	if got := recv(t, res); got.Value != 2 {
		t.Fatalf("got %+v, want 2", got)
	}
}

func TestShutdownIsIdempotent(t *testing.T) {
	wp := New[int](2, 1)
	wp.Start(context.Background())

	wp.Shutdown()
	wp.Shutdown() // used to panic: close of closed channel
}

func TestSubmitAfterShutdown(t *testing.T) {
	wp := New[int](1, 1)
	wp.Start(context.Background())
	wp.Shutdown()

	err := wp.Submit(Task[int]{Exec: func(context.Context) (int, error) { return 0, nil }})
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("Submit err = %v, want ErrClosed", err)
	}
}

func TestSubmitRacingShutdown(t *testing.T) {
	wp := New[int](2, 1)
	wp.Start(context.Background())

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			wp.Submit(Task[int]{Exec: func(context.Context) (int, error) { return 0, nil }})
		}()
	}
	wp.Shutdown()
	wg.Wait()
}

func TestNewRejectsNonPositiveSize(t *testing.T) {
	for _, size := range []int{0, -1} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatalf("size %d: expected panic", size)
				}
			}()
			New[int](size, 1)
		}()
	}
}

func TestStartTwiceDoesNotAddWorkers(t *testing.T) {
	wp := New[int](1, 2)
	wp.Start(context.Background())
	wp.Start(context.Background())
	defer wp.Shutdown()

	started, release := make(chan struct{}), make(chan struct{})
	var secondRan atomic.Bool

	wp.Submit(Task[int]{Exec: func(context.Context) (int, error) {
		close(started)
		<-release
		return 0, nil
	}})
	<-started
	wp.Submit(Task[int]{Exec: func(context.Context) (int, error) {
		secondRan.Store(true)
		return 0, nil
	}})

	time.Sleep(50 * time.Millisecond)
	if secondRan.Load() {
		t.Fatal("second task ran concurrently: more than size workers are running")
	}
	close(release)
}

func TestSubmitCtxCancelWhileQueueFull(t *testing.T) {
	// Not started, unbuffered queue: Submit would block forever.
	wp := New[int](1, 0)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := wp.SubmitCtx(ctx, Task[int]{Exec: func(context.Context) (int, error) { return 0, nil }})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SubmitCtx err = %v, want DeadlineExceeded", err)
	}
}

func TestSubmitCtxAlreadyCancelled(t *testing.T) {
	wp := New[int](1, 1) // has room, but ctx is already done
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := wp.SubmitCtx(ctx, Task[int]{Exec: func(context.Context) (int, error) { return 0, nil }})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("SubmitCtx err = %v, want context.Canceled", err)
	}
}

func TestShutdownUnblocksSubmitWithoutWorkers(t *testing.T) {
	// Never started, unbuffered queue: the submitter can't get through.
	wp := New[int](1, 0)

	errc := make(chan error, 1)
	go func() {
		errc <- wp.Submit(Task[int]{Exec: func(context.Context) (int, error) { return 0, nil }})
	}()
	time.Sleep(20 * time.Millisecond)

	shutdown := make(chan struct{})
	go func() { wp.Shutdown(); close(shutdown) }()

	recv(t, shutdown)
	if err := recv(t, errc); !errors.Is(err, ErrClosed) {
		t.Fatalf("Submit err = %v, want ErrClosed", err)
	}
}

func TestSubmitCtxHonorsDeadlineWhileShutdownWaits(t *testing.T) {
	wp := New[int](1, 0)
	wp.Start(context.Background())

	// Keep the only worker busy so Shutdown has to wait for it.
	release := make(chan struct{})
	started := make(chan struct{})
	if err := wp.Submit(Task[int]{Exec: func(context.Context) (int, error) {
		close(started)
		<-release
		return 0, nil
	}}); err != nil {
		t.Fatal(err)
	}
	<-started
	go wp.Shutdown()
	time.Sleep(20 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	errc := make(chan error, 1)
	go func() {
		errc <- wp.SubmitCtx(ctx, Task[int]{Exec: func(context.Context) (int, error) { return 0, nil }})
	}()

	if err := recv(t, errc); !errors.Is(err, ErrClosed) && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SubmitCtx err = %v, want ErrClosed or DeadlineExceeded", err)
	}
	close(release)
}

func TestShutdownWithUnreadResult(t *testing.T) {
	wp := New[int](1, 1)
	wp.Start(context.Background())

	unread := make(chan Response[int]) // unbuffered and never read
	if err := wp.Submit(Task[int]{Result: unread, Exec: func(context.Context) (int, error) { return 1, nil }}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond) // let the worker block on the send

	shutdown := make(chan struct{})
	go func() { wp.Shutdown(); close(shutdown) }()
	recv(t, shutdown)

	// The response is still delivered to a late receiver.
	if got := recv(t, unread); got.Value != 1 {
		t.Fatalf("got %+v, want 1", got)
	}
}

func TestSubmitFailsFastAfterCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	wp := New[int](1, 1)
	wp.Start(ctx)
	defer wp.Shutdown()
	cancel()

	err := wp.Submit(Task[int]{Exec: func(context.Context) (int, error) { return 0, nil }})
	if !errors.Is(err, ErrStopped) || !errors.Is(err, context.Canceled) {
		t.Fatalf("Submit err = %v, want ErrStopped wrapping context.Canceled", err)
	}
}

func TestShutdownBeforeStartAnswersQueuedTasks(t *testing.T) {
	wp := New[int](1, 2)

	var ran atomic.Bool
	res := make(chan Response[int], 1)
	if err := wp.Submit(Task[int]{Result: res, Exec: func(context.Context) (int, error) {
		ran.Store(true)
		return 0, nil
	}}); err != nil {
		t.Fatal(err)
	}

	wp.Shutdown()
	if got := recv(t, res); !errors.Is(got.Err, ErrClosed) {
		t.Fatalf("Err = %v, want ErrClosed", got.Err)
	}

	wp.Start(context.Background()) // must be a no-op now
	time.Sleep(20 * time.Millisecond)
	if ran.Load() {
		t.Fatal("a task ran after Shutdown")
	}
}

func TestStartRacingShutdown(t *testing.T) {
	for range 50 {
		wp := New[int](4, 1)
		go wp.Start(context.Background())
		wp.Shutdown()
	}
}

func TestPanicErrorKeepsValueAndStack(t *testing.T) {
	wp := New[int](1, 1)
	wp.Start(context.Background())
	defer wp.Shutdown()

	sentinel := errors.New("sentinel")
	res := make(chan Response[int], 1)
	wp.Submit(Task[int]{Result: res, Exec: func(context.Context) (int, error) { panic(sentinel) }})

	got := recv(t, res)
	var pe *PanicError
	if !errors.As(got.Err, &pe) {
		t.Fatalf("Err = %T %v, want *PanicError", got.Err, got.Err)
	}
	if pe.Value != sentinel || len(pe.Stack) == 0 {
		t.Fatalf("PanicError = %+v, want the panic value and a stack", pe)
	}
	if !errors.Is(got.Err, sentinel) {
		t.Fatal("errors.Is does not see the panic value")
	}
	if want := "worker: task panicked: sentinel"; got.Err.Error() != want {
		t.Fatalf("message = %q, want %q", got.Err.Error(), want)
	}
}

func TestGoexitReportsAndReplacesWorker(t *testing.T) {
	wp := New[int](1, 2)
	wp.Start(context.Background())
	defer wp.Shutdown()

	bad, good := make(chan Response[int], 1), make(chan Response[int], 1)
	wp.Submit(Task[int]{Result: bad, Exec: func(context.Context) (int, error) {
		runtime.Goexit()
		return 0, nil
	}})
	wp.Submit(Task[int]{Result: good, Exec: func(context.Context) (int, error) { return 7, nil }})

	if got := recv(t, bad); !errors.Is(got.Err, ErrGoexit) {
		t.Fatalf("Err = %v, want ErrGoexit", got.Err)
	}
	if got := recv(t, good); got.Value != 7 {
		t.Fatalf("got %+v, want 7: the worker was not replaced", got)
	}
}

func TestShutdownCtxStopsWaiting(t *testing.T) {
	wp := New[int](1, 1)
	wp.Start(context.Background())

	release, started := make(chan struct{}), make(chan struct{})
	wp.Submit(Task[int]{Exec: func(context.Context) (int, error) {
		close(started)
		<-release
		return 0, nil
	}})
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := wp.ShutdownCtx(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ShutdownCtx err = %v, want DeadlineExceeded", err)
	}
	if err := wp.Submit(Task[int]{Exec: func(context.Context) (int, error) { return 0, nil }}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Submit after ShutdownCtx err = %v, want ErrClosed", err)
	}

	close(release)
	if err := wp.ShutdownCtx(context.Background()); err != nil {
		t.Fatalf("second ShutdownCtx err = %v, want nil", err)
	}
}

func TestNewRejectsNegativeQueueSize(t *testing.T) {
	defer func() {
		if r := recover(); r != "worker: queue size must not be negative" {
			t.Fatalf("recovered %v, want the worker: message", r)
		}
	}()
	New[int](1, -1)
}

func TestStartRejectsNilContext(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic")
		}
	}()
	//lint:ignore SA1012 testing the nil check
	New[int](1, 1).Start(nil)
}

func TestSubmitRejectsNilExec(t *testing.T) {
	wp := New[int](1, 1)
	if err := wp.Submit(Task[int]{}); !errors.Is(err, ErrNilExec) {
		t.Fatalf("Submit err = %v, want ErrNilExec", err)
	}
}

func TestTrySubmitAndIntrospection(t *testing.T) {
	wp := New[int](3, 2) // not started, so nothing drains the queue
	noop := Task[int]{Exec: func(context.Context) (int, error) { return 0, nil }}

	for i := range 2 {
		if err := wp.TrySubmit(noop); err != nil {
			t.Fatalf("TrySubmit %d: %v", i, err)
		}
	}
	if err := wp.TrySubmit(noop); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("TrySubmit on a full queue = %v, want ErrQueueFull", err)
	}
	if wp.Len() != 2 || wp.Cap() != 2 || wp.Size() != 3 {
		t.Fatalf("Len/Cap/Size = %d/%d/%d, want 2/2/3", wp.Len(), wp.Cap(), wp.Size())
	}
	wp.Shutdown()
	if err := wp.TrySubmit(noop); !errors.Is(err, ErrClosed) {
		t.Fatalf("TrySubmit after Shutdown = %v, want ErrClosed", err)
	}
}

func TestDoReturnsResult(t *testing.T) {
	type key struct{}
	wp := New[int](1, 1)
	wp.Start(context.Background())
	defer wp.Shutdown()

	ctx := context.WithValue(context.Background(), key{}, 6)
	v, err := wp.Do(ctx, func(ctx context.Context) (int, error) {
		return ctx.Value(key{}).(int) * 7, nil
	})
	if v != 42 || err != nil {
		t.Fatalf("Do = %d, %v; want 42, nil", v, err)
	}
}

func TestDoReturnsEarlyAndCancelsTask(t *testing.T) {
	wp := New[int](1, 1)
	wp.Start(context.Background())
	defer wp.Shutdown()

	ctx, cancel := context.WithCancel(context.Background())
	taskDone := make(chan error, 1)
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	_, err := wp.Do(ctx, func(ctx context.Context) (int, error) {
		<-ctx.Done()
		taskDone <- ctx.Err()
		return 0, ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Do err = %v, want context.Canceled", err)
	}
	if err := recv(t, taskDone); !errors.Is(err, context.Canceled) {
		t.Fatalf("task saw %v, want a cancelled context", err)
	}
}

func TestGoCancelledByPoolContext(t *testing.T) {
	poolCtx, cancel := context.WithCancel(context.Background())
	wp := New[int](1, 1)
	wp.Start(poolCtx)
	defer wp.Shutdown()

	started := make(chan struct{})
	res, err := wp.Go(context.Background(), func(ctx context.Context) (int, error) {
		close(started)
		<-ctx.Done()
		return 0, ctx.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	<-started
	cancel()
	if got := recv(t, res); !errors.Is(got.Err, context.Canceled) {
		t.Fatalf("Err = %v, want context.Canceled", got.Err)
	}
}

func TestGoSkipsTaskWhenSubmitterGaveUp(t *testing.T) {
	wp := New[int](1, 1) // not started yet
	defer wp.Shutdown()

	ctx, cancel := context.WithCancel(context.Background())
	var ran atomic.Bool
	res, err := wp.Go(ctx, func(context.Context) (int, error) { ran.Store(true); return 1, nil })
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	wp.Start(context.Background())

	if got := recv(t, res); !errors.Is(got.Err, context.Canceled) {
		t.Fatalf("Err = %v, want context.Canceled", got.Err)
	}
	if ran.Load() {
		t.Fatal("fn ran although its submitter gave up")
	}
}
