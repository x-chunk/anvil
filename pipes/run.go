package pipes

import (
	"context"
	"errors"
	"runtime/debug"
	"sync"

	"go.xchunk.org/anvil/v2/worker"
)

// item is the outcome of the middleware for one input value.
type item[In, Out any] struct {
	in  In
	out Out
	err error
}

// run holds the state of one call to Pipe.Start.
//
// A single goroutine reads in (the intake). In sequential mode it also
// runs the middleware and sends to out. In async modes the middleware runs
// on other goroutines (WithConcurrency) or on a worker pool
// (WithWorkerPool); they hand every outcome to one collector goroutine
// through the unbuffered results channel, and the collector is the only
// writer to out. A slow consumer of out therefore blocks the collector,
// which blocks the middleware goroutines or workers, which blocks the
// intake: memory stays bounded by the configured concurrency.
type run[In, Out any] struct {
	p       *Pipe[In, Out]
	process Middleware[In, Out]

	// ctx is the context passed to Start, extended with cancel so a fatal
	// error can stop the pipe. The middleware runs with it and sends to
	// out give up when it is done.
	ctx    context.Context
	cancel context.CancelCauseFunc

	mu       sync.Mutex
	fatalErr error // first error that stopped the pipe, guarded by mu
}

func newRun[In, Out any](p *Pipe[In, Out], ctx context.Context, process Middleware[In, Out]) *run[In, Out] {
	r := &run[In, Out]{p: p, process: process}
	r.ctx, r.cancel = context.WithCancelCause(ctx)
	return r
}

// stop records err as the reason the pipe stops, unless one is already
// recorded, and cancels the remaining work.
func (r *run[In, Out]) stop(err error) {
	r.mu.Lock()
	if r.fatalErr == nil {
		r.fatalErr = err
	}
	r.mu.Unlock()
	r.cancel(err)
}

func (r *run[In, Out]) run() error {
	defer r.cancel(nil)

	async := r.p.middleware != nil && (r.p.workerPool != nil || r.p.concurrency > 0)
	switch {
	case !async:
		r.sequential()
	case r.p.workerPool != nil:
		r.pooled()
	default:
		r.concurrent()
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fatalErr != nil {
		return r.fatalErr
	}
	// The context passed to Start, not r.ctx: a fatal error has been
	// handled above, so whatever is left is the caller's cancellation.
	return context.Cause(r.ctx)
}

// next waits for the next input value. It reports false once in is closed
// or the pipe is stopping.
func (r *run[In, Out]) next() (In, bool) {
	select {
	case v, ok := <-r.p.in:
		return v, ok
	case <-r.ctx.Done():
		var zero In
		return zero, false
	}
}

func (r *run[In, Out]) sequential() {
	for {
		v, ok := r.next()
		if !ok {
			return
		}
		r.finish(r.call(r.ctx, v))
	}
}

func (r *run[In, Out]) concurrent() {
	results := make(chan item[In, Out])
	slots := make(chan struct{}, r.p.concurrency)

	collected := make(chan struct{})
	pending := make(chan int, 1)
	go func() {
		defer close(collected)
		r.collect(results, nil, pending, func() { <-slots })
	}()

	submitted := 0
	defer func() {
		pending <- submitted
		<-collected
	}()

	for {
		v, ok := r.next()
		if !ok {
			return
		}

		select {
		case slots <- struct{}{}:
		case <-r.ctx.Done():
			return
		}

		submitted++
		go r.callAndSend(r.ctx, v, results)
	}
}

func (r *run[In, Out]) pooled() {
	results := make(chan item[In, Out])
	// Every task also gets a Response from the pool. Exec never fails, so
	// a Response with an error means Exec did not run: the pool is closed
	// or its context is done.
	acks := make(chan worker.Response[Out])

	collected := make(chan struct{})
	pending := make(chan int, 1)
	go func() {
		defer close(collected)
		r.collect(results, acks, pending, nil)
	}()

	submitted := 0
	defer func() {
		pending <- submitted
		<-collected
	}()

	for {
		v, ok := r.next()
		if !ok {
			return
		}

		err := r.p.workerPool.SubmitCtx(r.ctx, worker.Task[Out]{
			Result: acks,
			Exec: func(poolCtx context.Context) (Out, error) {
				// The middleware gets the pipe's context, as documented,
				// cancelled also when the pool's context is done.
				ctx, cancel := context.WithCancel(r.ctx)
				defer cancel()
				stop := context.AfterFunc(poolCtx, cancel)
				defer stop()

				r.callAndSend(ctx, v, results)
				var zero Out
				return zero, nil
			},
		})
		if err != nil {
			if r.ctx.Err() == nil {
				// The pool is closed or its context is done.
				r.stop(err)
			}
			return
		}
		submitted++
	}
}

// collect receives the outcome of every submitted value and finishes it.
// It returns once pending has delivered the number of submitted values and
// that many outcomes have arrived, so no middleware goroutine or worker is
// ever left blocked on results. release, if not nil, is called after each
// outcome is finished.
func (r *run[In, Out]) collect(results <-chan item[In, Out], acks <-chan worker.Response[Out], pending <-chan int, release func()) {
	total, done := -1, 0
	for total < 0 || done < total {
		select {
		case it := <-results:
			done++
			r.finish(it)
			if release != nil {
				release()
			}
		case res := <-acks:
			if res.Err != nil && !errors.Is(res.Err, worker.ErrGoexit) {
				// Exec did not run, so the value never reaches results.
				done++
				r.stop(res.Err)
			}
		case total = <-pending:
		}
	}
}

// call runs the middleware for v. A panic becomes a *worker.PanicError, the
// same error a worker pool reports.
func (r *run[In, Out]) call(ctx context.Context, v In) (it item[In, Out]) {
	it.in = v
	defer func() {
		if rec := recover(); rec != nil {
			var zero Out
			it.out, it.err = zero, &worker.PanicError{Value: rec, Stack: debug.Stack()}
		}
	}()
	it.out, it.err = r.process(ctx, v)
	return it
}

// callAndSend runs the middleware for v and hands the outcome to the
// collector. The collector counts on exactly one outcome per value, so one
// is sent even if the middleware calls runtime.Goexit.
func (r *run[In, Out]) callAndSend(ctx context.Context, v In, results chan<- item[In, Out]) {
	sent := false
	defer func() {
		if !sent {
			results <- item[In, Out]{in: v, err: worker.ErrGoexit}
		}
	}()
	it := r.call(ctx, v)
	sent = true
	results <- it
}

// finish reports a failed value or delivers a successful one to out.
func (r *run[In, Out]) finish(it item[In, Out]) {
	if it.err != nil {
		r.fail(it.in, it.err)
		if r.p.stopOnError {
			r.stop(it.err)
		}
		return
	}
	select {
	case r.p.out <- it.out:
	case <-r.ctx.Done():
	}
}

// fail passes a failed value to the error and failure handlers.
func (r *run[In, Out]) fail(v In, err error) {
	if r.p.onError != nil {
		r.guard(func() { r.p.onError(err) })
	}
	r.reportFailure(v, err)
}

// reportFailure passes v and err to the failure handler only.
func (r *run[In, Out]) reportFailure(v In, err error) {
	if r.p.onFailure != nil {
		r.guard(func() { r.p.onFailure(r.ctx, v, err) })
	}
}

// guard runs a handler. A panic in it stops the pipe instead of crashing
// the goroutine it runs on, which in async modes belongs to the pipe and
// couldn't be recovered by the caller.
func (r *run[In, Out]) guard(handler func()) {
	defer func() {
		if rec := recover(); rec != nil {
			r.stop(&worker.PanicError{Value: rec, Stack: debug.Stack()})
		}
	}()
	handler()
}
