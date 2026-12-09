package pipes

import (
	"context"
	"time"

	"go.xchunk.org/anvil/v2/worker"
)

// Option configures a Pipe.
//
// Options that don't mention In or Out in their arguments, such as
// WithConcurrency, need the type arguments spelled out:
// WithConcurrency[int, string](4).
type Option[In any, Out any] func(*Pipe[In, Out])

// WithWorkerPool makes a Pipe run its middleware on wp, so several calls
// overlap and the pool bounds how many run at once. The pool can be shared
// between pipes with the same Out type; for different types use a
// Pool[any] through WithExecutor and an adapter. Results are sent to out as
// they complete, so order is not kept unless WithOrdered is set. A slow
// reader of out holds workers of the pool, which then can't serve other
// pipes.
//
// Like WithConcurrency, it has no effect on a pipe without a middleware.
//
// WithWorkerPool, WithExecutor and WithConcurrency are alternatives: if
// several are given, the last one wins.
func WithWorkerPool[In any, Out any](wp *worker.Pool[Out]) Option[In, Out] {
	if wp == nil {
		// A nil *worker.Pool in a non-nil interface would look like a set
		// executor.
		return WithExecutor[In, Out](nil)
	}
	return WithExecutor[In, Out](wp)
}

// WithExecutor is like WithWorkerPool but accepts any Executor, so the
// middleware can run on a custom scheduler.
func WithExecutor[In any, Out any](e Executor[Out]) Option[In, Out] {
	return func(p *Pipe[In, Out]) {
		p.executor = e
		p.concurrency = 0
	}
}

// WithConcurrency makes a Pipe run its middleware concurrently, with at most
// n calls in flight at a time. Results are sent to out as they complete, so
// order is not kept unless WithOrdered is set. It panics if n is not
// positive. A pipe without a middleware only forwards values, so it ignores
// this option and stays sequential.
//
// WithConcurrency, WithWorkerPool and WithExecutor are alternatives: if
// several are given, the last one wins.
func WithConcurrency[In any, Out any](n int) Option[In, Out] {
	if n <= 0 {
		panic("pipes: concurrency must be positive")
	}
	return func(p *Pipe[In, Out]) {
		p.concurrency = n
		p.executor = nil
	}
}

// WithMiddleware sets the function that converts every value of a Pipe.
func WithMiddleware[In any, Out any](mw Middleware[In, Out]) Option[In, Out] {
	return func(p *Pipe[In, Out]) {
		p.middleware = mw
	}
}

// WithErrorHandler sets the function called with every error that makes a
// Pipe drop a value: errors returned by the middleware, and
// failures reported by a worker pool (such as a panic in the middleware).
//
// In async modes the handler may be called from several goroutines at once,
// so it must be safe for concurrent use.
func WithErrorHandler[In any, Out any](fn func(error)) Option[In, Out] {
	return func(p *Pipe[In, Out]) {
		p.onError = fn
	}
}

// WithFailureHandler sets the function called for every value a Pipe drops
// because of an error, with the value itself, so it can be retried, sent
// to a dead-letter queue or logged with context. It receives the same
// errors as the handler of WithErrorHandler, which it can be combined
// with. ctx carries the values of the context passed to Start.
//
// In async modes the handler may be called from several goroutines at once,
// so it must be safe for concurrent use.
func WithFailureHandler[In any, Out any](fn func(ctx context.Context, v In, err error)) Option[In, Out] {
	return func(p *Pipe[In, Out]) {
		p.onFailure = fn
	}
}

// WithStopOnError makes a Pipe stop at the first value that fails: the
// value is still reported to the handlers, then Start cancels the remaining
// work, closes out and returns that error.
func WithStopOnError[In any, Out any]() Option[In, Out] {
	return func(p *Pipe[In, Out]) {
		p.stopOnError = true
	}
}

// WithDrainTimeout makes a Pipe finish the values in flight when the
// context passed to Start is done: the pipe stops reading in at once, but
// values it already took may still go through the middleware and reach
// out for up to d. Values still in flight after d are dropped as without
// this option. During the drain the middleware runs with a context that
// carries the values of the Start context but none of its deadline, and is
// cancelled when the drain ends. An error that stops the pipe, such as one
// from WithStopOnError, skips the drain. A non-positive d disables it.
func WithDrainTimeout[In any, Out any](d time.Duration) Option[In, Out] {
	return func(p *Pipe[In, Out]) {
		p.drainTimeout = d
	}
}

// WithKeepOutOpen makes Start leave out open when it returns, which is
// otherwise closed. It allows fan-in: several pipes write to one channel,
// and the caller closes it after every Start has returned, for example
// with a sync.WaitGroup.
func WithKeepOutOpen[In any, Out any]() Option[In, Out] {
	return func(p *Pipe[In, Out]) {
		p.keepOutOpen = true
	}
}

// WithPausableProcessing makes Pause stop the processing too: while the
// pipe is paused, Start takes no new values from in. Values it took before
// the Pause still finish. Without this option Pause only affects Read,
// Write, ReadCtx and WriteCtx.
func WithPausableProcessing[In any, Out any]() Option[In, Out] {
	return func(p *Pipe[In, Out]) {
		p.pausable = true
	}
}

// WithOrdered makes a Pipe in an async mode (WithConcurrency,
// WithWorkerPool, WithExecutor) deliver results to out in input order.
// Results that complete early wait in a buffer for the ones before them.
// The buffer is bounded: with WithConcurrency by n, with an executor by its
// Size() + Cap() if it has these methods, as *worker.Pool does, and by 64
// otherwise. When the buffer is full the pipe takes no new values from in
// until the oldest one completes. Sequential pipes are always ordered.
func WithOrdered[In any, Out any]() Option[In, Out] {
	return func(p *Pipe[In, Out]) {
		p.ordered = true
	}
}
