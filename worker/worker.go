package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// ErrClosed is returned by Submit and SubmitCtx once the pool has been shut
// down, including to calls that were blocked on a full queue at that time.
var ErrClosed = errors.New("worker: pool is closed")

// Response is the outcome of a Task: the value returned by Exec, or the
// error it returned. A panic in Exec and a cancelled pool context are also
// reported through Err.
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
type Pool[V any] struct {
	tasksChan chan Task[V]
	wg        sync.WaitGroup
	size      int

	// done is closed by Shutdown to wake submitters blocked on a full
	// queue. submitters counts the SubmitCtx calls past the closed check,
	// so Shutdown can wait for them before it closes tasksChan.
	done       chan struct{}
	submitters sync.WaitGroup

	mu     sync.Mutex
	closed bool

	startOnce sync.Once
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
	}
}

// Start launches the workers. Only the first call has an effect; later
// calls are ignored, so the pool never runs more than size workers.
func (wp *Pool[V]) Start(ctx context.Context) {
	wp.startOnce.Do(func() {
		for range wp.size {
			wp.wg.Add(1)
			go wp.worker(ctx)
		}
	})
}

// Submit enqueues a task, blocking while the queue is full. It returns
// ErrClosed if the pool has been shut down.
func (wp *Pool[V]) Submit(task Task[V]) error {
	return wp.SubmitCtx(context.Background(), task)
}

// SubmitCtx is like Submit but gives up with ctx.Err() if ctx is done
// before the task could be enqueued.
func (wp *Pool[V]) SubmitCtx(ctx context.Context, task Task[V]) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	// No lock is held across the blocking send below: Shutdown must be able
	// to start while submitters wait for room in the queue, even if no
	// worker is draining it.
	wp.mu.Lock()
	if wp.closed {
		wp.mu.Unlock()
		return ErrClosed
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
// It is safe to call more than once.
func (wp *Pool[V]) Shutdown() {
	wp.mu.Lock()
	if !wp.closed {
		wp.closed = true
		close(wp.done)       // wakes every blocked submitter
		wp.submitters.Wait() // they return promptly now
		close(wp.tasksChan)  // no sender is left, so closing is safe
	}
	wp.mu.Unlock()

	wp.wg.Wait()
}

func (wp *Pool[V]) worker(ctx context.Context) {
	defer wp.wg.Done()
	for job := range wp.tasksChan {
		var res Response[V]

		// Keep draining the queue after cancellation so every submitted
		// task still gets a response.
		if err := ctx.Err(); err != nil {
			res.Err = err
		} else {
			res.Value, res.Err = safeExec(ctx, job.Exec)
		}

		wp.deliver(job.Result, res)
	}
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

// safeExec runs exec and converts a panic into an error so that one bad
// task can't take down the worker (and the whole process).
func safeExec[V any](ctx context.Context, exec func(context.Context) (V, error)) (v V, err error) {
	defer func() {
		if r := recover(); r != nil {
			var zero V
			v, err = zero, fmt.Errorf("worker: task panicked: %v", r)
		}
	}()
	return exec(ctx)
}
