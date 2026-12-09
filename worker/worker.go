package worker

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
)

// ErrClosed is returned by Submit and SubmitCtx once the pool has been shut
// down, including to calls that were blocked on a full queue at that time.
// Tasks still queued when a pool that was never started is shut down get
// it as their Response error.
var ErrClosed = errors.New("worker: pool is closed")

// ErrStopped reports that the context passed to Start is done, so the pool
// can't run tasks any more. It wraps the context's error: errors.Is matches
// both ErrStopped and, for example, context.Canceled. SubmitCtx returns it
// once the context is done, and tasks dequeued after that get it as their
// Response error.
var ErrStopped = errors.New("worker: pool context is done")

// stoppedError returns the error reported for work refused because ctx is
// done.
func stoppedError(ctx context.Context) error {
	return fmt.Errorf("%w: %w", ErrStopped, ctx.Err())
}

// Pool states, in the only order they can change.
const (
	stateNew = iota
	stateStarted
	stateClosed
)

// Response is the outcome of a Task: the value returned by Exec, or the
// error it returned. A panic in Exec, a done pool context (ErrStopped) and
// a pool shut down before it started (ErrClosed) are also reported through
// Err.
type Response[V any] struct {
	Value V
	Err   error
}

// Task is a unit of work for a Pool.
type Task[V any] struct {
	// Exec does the work. It receives the context passed to
	// Pool.Start.
	Exec func(ctx context.Context) (V, error)

	// Result receives exactly one Response when the task completes. It may
	// be nil if the outcome is not needed. While the pool runs, the worker
	// sends on it synchronously, so use a buffered channel (capacity >= 1)
	// or make sure a receiver is always waiting; otherwise the worker stays
	// blocked. Once Shutdown has begun, a response that can't be delivered
	// at once is sent from a background goroutine instead, which leaks if
	// nobody ever receives it.
	Result chan Response[V]
}

// Pool runs tasks on a fixed number of goroutines fed from a bounded
// queue. Create it with New, call Start once, submit tasks with
// Submit or SubmitCtx and finish with Shutdown.
//
// Cancelling the context passed to Start makes the pool refuse new tasks
// and answer queued ones with ErrStopped, but the workers keep running
// until Shutdown is called, so Shutdown is required in every case.
type Pool[V any] struct {
	tasksChan chan Task[V]
	wg        sync.WaitGroup
	size      int

	// done is closed by Shutdown to wake submitters blocked on a full
	// queue. submitters counts the SubmitCtx calls past the closed check,
	// so Shutdown can wait for them before it closes tasksChan.
	done       chan struct{}
	submitters sync.WaitGroup

	// exited is closed once every worker has returned after Shutdown.
	exited     chan struct{}
	exitedOnce sync.Once

	mu    sync.Mutex
	state int
	ctx   context.Context // set by Start
}

// New creates a pool of size workers with room for queueSize
// pending tasks. It panics if size is not positive. Workers are not running
// until Start is called.
func New[V any](size, queueSize int) *Pool[V] {
	if size <= 0 {
		panic("worker: pool size must be positive")
	}
	return &Pool[V]{
		tasksChan: make(chan Task[V], queueSize),
		size:      size,
		done:      make(chan struct{}),
		exited:    make(chan struct{}),
	}
}

// Start launches the workers. Only the first call has an effect; later
// calls, and calls after Shutdown, are ignored, so the pool never runs more
// than size workers.
func (wp *Pool[V]) Start(ctx context.Context) {
	// mu orders wg.Add against the wg.Wait in Shutdown.
	wp.mu.Lock()
	defer wp.mu.Unlock()
	if wp.state != stateNew {
		return
	}
	wp.state = stateStarted
	wp.ctx = ctx

	wp.wg.Add(wp.size)
	for range wp.size {
		go wp.worker(ctx)
	}
}

// Submit enqueues a task, blocking while the queue is full. It returns
// ErrClosed if the pool has been shut down.
func (wp *Pool[V]) Submit(task Task[V]) error {
	return wp.SubmitCtx(context.Background(), task)
}

// SubmitCtx is like Submit but gives up with ctx.Err() if ctx is done
// before the task could be enqueued. Once the context passed to Start is
// done it returns an error wrapping ErrStopped.
func (wp *Pool[V]) SubmitCtx(ctx context.Context, task Task[V]) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	// No lock is held across the blocking send below: Shutdown must be able
	// to start while submitters wait for room in the queue, even if no
	// worker is draining it.
	wp.mu.Lock()
	if wp.state == stateClosed {
		wp.mu.Unlock()
		return ErrClosed
	}
	if wp.state == stateStarted && wp.ctx.Err() != nil {
		wp.mu.Unlock()
		return stoppedError(wp.ctx)
	}
	// Registered under mu, so Shutdown can't miss this submitter.
	wp.submitters.Add(1)
	wp.mu.Unlock()
	defer wp.submitters.Done()

	select {
	case wp.tasksChan <- task:
		return nil
	case <-wp.done:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown stops accepting tasks, lets queued tasks finish and waits for
// the workers to exit. Submitters blocked on a full queue return ErrClosed.
// If the pool was never started, the queued tasks don't run and get
// ErrClosed as their response. It is safe to call more than once.
//
// Shutdown waits for every queued and running task; use ShutdownCtx to
// bound the wait. Calling it from inside a task deadlocks, because it
// waits for the worker running that task.
func (wp *Pool[V]) Shutdown() {
	_ = wp.ShutdownCtx(context.Background())
}

// ShutdownCtx is like Shutdown but stops waiting when ctx is done and
// returns ctx.Err(). The pool is closed for new tasks either way, and the
// workers keep finishing the queued tasks in the background.
func (wp *Pool[V]) ShutdownCtx(ctx context.Context) error {
	wp.mu.Lock()
	if wp.state != stateClosed {
		started := wp.state == stateStarted
		wp.state = stateClosed
		close(wp.done)       // wakes every blocked submitter
		wp.submitters.Wait() // they return promptly now
		close(wp.tasksChan)  // no sender is left, so closing is safe

		if !started {
			// Nobody will run the queued tasks; answer them here so their
			// callers don't wait forever.
			for job := range wp.tasksChan {
				wp.deliver(job.Result, Response[V]{Err: ErrClosed})
			}
		}
	}
	wp.mu.Unlock()

	wp.exitedOnce.Do(func() {
		go func() {
			wp.wg.Wait()
			close(wp.exited)
		}()
	})

	select {
	case <-wp.exited:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (wp *Pool[V]) worker(ctx context.Context) {
	defer wp.wg.Done()
	for job := range wp.tasksChan {
		wp.run(ctx, job)
	}
}

// run executes one task and delivers its response.
func (wp *Pool[V]) run(ctx context.Context, job Task[V]) {
	completed := false
	defer func() {
		// Panics are recovered by safeExec, so the only way to get here
		// without completing is runtime.Goexit, which ends this goroutine
		// no matter what. Answer the task and keep the pool at full size;
		// wg can't reach zero in between, because this worker's Done runs
		// after the Add.
		if !completed {
			wp.deliver(job.Result, Response[V]{Err: ErrGoexit})
			wp.wg.Add(1)
			go wp.worker(ctx)
		}
	}()

	var res Response[V]
	// Keep draining the queue after cancellation so every submitted task
	// still gets a response.
	if ctx.Err() != nil {
		res.Err = stoppedError(ctx)
	} else {
		res.Value, res.Err = safeExec(ctx, job.Exec)
	}
	completed = true

	wp.deliver(job.Result, res)
}

// deliver sends res to ch. While the pool runs it blocks until the
// response is received. Once Shutdown has begun, a response nobody is
// waiting for is handed to a background goroutine, so an unread Result
// can't keep the worker, and Shutdown with it, from finishing.
func (wp *Pool[V]) deliver(ch chan Response[V], res Response[V]) {
	// A nil Result means the caller doesn't care about the outcome;
	// sending on a nil channel would block forever.
	if ch == nil {
		return
	}
	select {
	case ch <- res:
	case <-wp.done:
		select {
		case ch <- res:
		default:
			go func() { ch <- res }()
		}
	}
}

// safeExec runs exec and converts a panic into a *PanicError so that one
// bad task can't take down the worker (and the whole process).
func safeExec[V any](ctx context.Context, exec func(context.Context) (V, error)) (v V, err error) {
	defer func() {
		if r := recover(); r != nil {
			var zero V
			v, err = zero, &PanicError{Value: r, Stack: debug.Stack()}
		}
	}()
	return exec(ctx)
}

// PanicError is the Response error of a task that panicked.
type PanicError struct {
	// Value is the value passed to panic.
	Value any
	// Stack is the stack trace of the goroutine that panicked, captured
	// where the panic was recovered.
	Stack []byte
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("worker: task panicked: %v", e.Value)
}

// Unwrap returns Value if it is an error, so errors.Is and errors.As see
// through a task that did panic(err).
func (e *PanicError) Unwrap() error {
	err, _ := e.Value.(error)
	return err
}

// ErrGoexit is the Response error of a task that called runtime.Goexit,
// for example through t.FailNow in a test helper. The pool replaces the
// worker that exited.
var ErrGoexit = errors.New("worker: task called runtime.Goexit")
