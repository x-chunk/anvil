package pipes

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"go.xchunk.org/anvil/v2/worker"
)

// item is the outcome of the middleware for one input value.
type item[In, Out any] struct {
	seq uint64 // position in the input, counted from 0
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

	// ctx stops the intake. It is the context passed to Start, extended
	// with cancel so a fatal error can stop the pipe.
	ctx    context.Context
	cancel context.CancelCauseFunc

	// work is the context of the values already taken from in: the
	// middleware runs with it and sends to out give up when it is done. It
	// is ctx itself, unless WithDrainTimeout gives in-flight values extra
	// time after ctx is done.
	work       context.Context
	cancelWork context.CancelCauseFunc

	mu          sync.Mutex
	fatalErr    error       // first error that stopped the pipe
	interrupted bool        // the intake or a value was cut short by ctx
	drainTimer  *time.Timer // ends the drain, see WithDrainTimeout
	stopDrain   func() bool // unregisters the start of the drain
	inflight    map[uint64]In
}

func newRun[In, Out any](p *Pipe[In, Out], ctx context.Context, process Middleware[In, Out]) *run[In, Out] {
	r := &run[In, Out]{p: p, process: process}
	r.ctx, r.cancel = context.WithCancelCause(ctx)

	if p.drainTimeout <= 0 {
		r.work, r.cancelWork = r.ctx, r.cancel
		return r
	}

	// Keep the values of ctx but not its cancellation, which starts the
	// drain instead.
	r.work, r.cancelWork = context.WithCancelCause(context.WithoutCancel(ctx))
	r.stopDrain = context.AfterFunc(ctx, func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.drainTimer == nil {
			r.drainTimer = time.AfterFunc(p.drainTimeout, func() {
				r.cancelWork(context.Cause(ctx))
			})
		}
	})
	return r
}

// stop records err as the reason the pipe stops, unless one is already
// recorded, and cancels the remaining work at once, without a drain.
func (r *run[In, Out]) stop(err error) {
	r.mu.Lock()
	if r.fatalErr == nil {
		r.fatalErr = err
	}
	r.mu.Unlock()
	r.cancel(err)
	r.cancelWork(err)
}

func (r *run[In, Out]) run() error {
	defer func() {
		if r.stopDrain != nil {
			r.stopDrain()
		}
		r.mu.Lock()
		if r.drainTimer != nil {
			r.drainTimer.Stop()
		}
		r.mu.Unlock()
		r.cancelWork(nil)
		r.cancel(nil)
	}()

	async := r.p.middleware != nil && (r.p.executor != nil || r.p.concurrency > 0)
	switch {
	case !async:
		r.sequential()
	case r.p.executor != nil:
		r.pooled()
	default:
		r.concurrent()
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fatalErr != nil {
		return r.fatalErr
	}
	if r.interrupted {
		return context.Cause(r.ctx)
	}
	return nil
}

// next waits for the next input value. It reports false once in is closed
// or the pipe is stopping.
func (r *run[In, Out]) next() (In, bool) {
	var zero In
	if r.p.pausable {
		if r.p.gate.wait(r.ctx, nil, nil) != nil {
			r.setInterrupted()
			return zero, false
		}
	}

	select {
	case v, ok := <-r.p.in:
		return v, ok
	case <-r.ctx.Done():
		r.setInterrupted()
		return zero, false
	}
}

func (r *run[In, Out]) setInterrupted() {
	r.mu.Lock()
	r.interrupted = true
	r.mu.Unlock()
}

func (r *run[In, Out]) sequential() {
	for seq := uint64(0); ; seq++ {
		v, ok := r.next()
		if !ok {
			return
		}
		r.finish(r.call(r.work, seq, v))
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

	for seq := uint64(0); ; seq++ {
		v, ok := r.next()
		if !ok {
			return
		}

		select {
		case slots <- struct{}{}:
		case <-r.ctx.Done():
			r.drop(v, context.Cause(r.ctx))
			return
		}

		submitted++
		go r.callAndSend(r.work, seq, v, results)
	}
}

func (r *run[In, Out]) pooled() {
	results := make(chan item[In, Out])
	// Every task also gets a Response from the pool. Exec never fails, so
	// a Response with an error means Exec did not run: the pool is closed
	// or its context is done.
	acks := make(chan worker.Response[Out])
	// The values whose outcome hasn't arrived yet, so the ones whose Exec
	// never ran can still be reported.
	r.inflight = make(map[uint64]In)

	// Without WithOrdered, workers blocked on results are the backpressure.
	// With it, results are buffered until their turn, so the window bounds
	// how many values can be ahead of the oldest one.
	var window chan struct{}
	var release func()
	if r.p.ordered {
		window = make(chan struct{}, orderWindow(r.p.executor))
		release = func() { <-window }
	}

	collected := make(chan struct{})
	pending := make(chan int, 1)
	go func() {
		defer close(collected)
		r.collect(results, acks, pending, release)
	}()

	submitted := 0
	defer func() {
		pending <- submitted
		<-collected
		for _, v := range r.inflight {
			r.drop(v, context.Cause(r.work))
		}
	}()

	for seq := uint64(0); ; seq++ {
		v, ok := r.next()
		if !ok {
			return
		}

		if window != nil {
			select {
			case window <- struct{}{}:
			case <-r.ctx.Done():
				r.drop(v, context.Cause(r.ctx))
				return
			}
		}

		r.mu.Lock()
		r.inflight[seq] = v
		r.mu.Unlock()

		err := r.p.executor.SubmitCtx(r.ctx, worker.Task[Out]{
			Result: acks,
			Exec: func(poolCtx context.Context) (Out, error) {
				// The middleware gets the pipe's context, as documented,
				// cancelled also when the pool's context is done.
				ctx, cancel := context.WithCancel(r.work)
				defer cancel()
				stop := context.AfterFunc(poolCtx, cancel)
				defer stop()

				r.callAndSend(ctx, seq, v, results)
				var zero Out
				return zero, nil
			},
		})
		if err != nil {
			r.mu.Lock()
			delete(r.inflight, seq)
			r.mu.Unlock()

			if r.ctx.Err() == nil {
				// The pool is closed or its context is done.
				r.stop(err)
			}
			r.drop(v, context.Cause(r.ctx))
			return
		}
		submitted++
	}
}

// collect receives the outcome of every submitted value and finishes it.
// It returns once pending has delivered the number of submitted values and
// every one of them has completed, so no middleware goroutine or worker is
// ever left blocked: in pool mode (acks not nil) a value completes with its
// Response from the pool, which comes after its outcome on results, if
// any; otherwise with its outcome. release, if not nil, is called after
// each outcome is finished. With WithOrdered, outcomes are finished in
// input order.
func (r *run[In, Out]) collect(results <-chan item[In, Out], acks <-chan worker.Response[Out], pending <-chan int, release func()) {
	var (
		buffered = make(map[uint64]item[In, Out]) // WithOrdered only
		nextSeq  uint64
	)
	finish := func(it item[In, Out]) {
		r.finish(it)
		if release != nil {
			release()
		}
	}
	// flush finishes the buffered outcomes that are next in line, or all
	// of them once the pipe is stopping: order no longer matters then, and
	// an outcome that will never arrive must not hold up the others.
	flush := func() {
		if r.work.Err() != nil {
			for seq, it := range buffered {
				delete(buffered, seq)
				finish(it)
			}
			return
		}
		for {
			it, ok := buffered[nextSeq]
			if !ok {
				return
			}
			delete(buffered, nextSeq)
			nextSeq++
			finish(it)
		}
	}
	defer func() {
		// Only values cut off by a stop can be left here.
		for _, it := range buffered {
			finish(it)
		}
	}()

	total, done := -1, 0
	for total < 0 || done < total {
		select {
		case it := <-results:
			if acks == nil {
				done++
			}
			if r.inflight != nil {
				r.mu.Lock()
				delete(r.inflight, it.seq)
				r.mu.Unlock()
			}
			if !r.p.ordered {
				finish(it)
				continue
			}
			buffered[it.seq] = it
			flush()
		case res := <-acks:
			done++
			if res.Err != nil && !errors.Is(res.Err, worker.ErrGoexit) {
				// Exec did not run, so the value never reaches results;
				// it stays in r.inflight and is reported at the end.
				r.stop(res.Err)
				flush()
			}
		case total = <-pending:
		}
	}
}

// defaultOrderWindow bounds the buffer of WithOrdered for an executor that
// doesn't report its capacity.
const defaultOrderWindow = 64

// orderWindow returns how many values may be in flight with WithOrdered on
// e: what e can hold at once if it tells, a default otherwise.
func orderWindow(e any) int {
	if c, ok := e.(interface {
		Size() int
		Cap() int
	}); ok {
		if n := c.Size() + c.Cap(); n > 0 {
			return n
		}
	}
	return defaultOrderWindow
}

// call runs the middleware for v. A panic becomes a *worker.PanicError, the
// same error a worker pool reports.
func (r *run[In, Out]) call(ctx context.Context, seq uint64, v In) (it item[In, Out]) {
	it.seq, it.in = seq, v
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
func (r *run[In, Out]) callAndSend(ctx context.Context, seq uint64, v In, results chan<- item[In, Out]) {
	sent := false
	defer func() {
		if !sent {
			results <- item[In, Out]{seq: seq, in: v, err: worker.ErrGoexit}
		}
	}()
	it := r.call(ctx, seq, v)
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

	if r.work.Err() == nil {
		select {
		case r.p.out <- it.out:
			return
		case <-r.work.Done():
		}
	}
	r.drop(it.in, context.Cause(r.work))
}

// drop reports a value that was taken from in but won't reach out because
// the pipe is stopping.
func (r *run[In, Out]) drop(v In, cause error) {
	r.setInterrupted()
	r.reportFailure(v, fmt.Errorf("%w: %w", ErrDropped, cause))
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
		r.guard(func() { r.p.onFailure(r.work, v, err) })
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
