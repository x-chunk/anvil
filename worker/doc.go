// Package worker provides Pool, a fixed number of goroutines that run tasks
// from a bounded queue.
//
//	wp := worker.New[int](4, 16) // 4 workers, room for 16 queued tasks
//	wp.Start(ctx)
//	defer wp.Shutdown()
//
//	n, err := wp.Do(ctx, func(ctx context.Context) (int, error) {
//		return compute(ctx)
//	})
//
// Do runs one task and waits for it; Go starts a task and returns a channel
// for its result; Submit, SubmitCtx and TrySubmit enqueue a raw Task whose
// result channel the caller manages.
//
// The pool recovers panics in tasks and reports them as *PanicError. When
// the context passed to Start is done, the pool refuses new work and
// reports ErrStopped for queued tasks. Shutdown (or ShutdownCtx, which can
// give up waiting) closes the pool, runs what is still queued and waits for
// the workers; it is required even after the context is done.
package worker
