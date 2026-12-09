package pipes

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"

	"go.xchunk.org/anvil/v2/worker"
)

// Pipe reads values of type In from a channel, runs them through a
// middleware and writes the results of type Out to another channel.
type Pipe[In any, Out any] struct {
	in  chan In
	out chan Out

	middleware Middleware[In, Out]
	onError    func(error)
	workerPool *worker.Pool[Out]
	// concurrency limits in-flight middleware calls when there is no worker
	// pool; 0 means the pipe is sequential unless workerPool is set.
	concurrency int

	gate pauseGate

	started atomic.Bool
}

// ErrMiddlewareRequired is returned by Start when a Pipe has no
// middleware and its input and output types differ, so there is no way to
// convert the values.
var ErrMiddlewareRequired = errors.New("pipes: middleware is required when input and output types differ")

// ErrAlreadyStarted is returned by Start when it is called on a Pipe that
// has been started before. A Pipe is single-use.
var ErrAlreadyStarted = errors.New("pipes: pipe was already started")

// Middleware converts a value of a pipe. It receives the context passed to
// Start. A value for which it returns an error is dropped instead of being
// sent to out, and the error is passed to the handler set with
// WithErrorHandler, if any. In async modes it may be called from several
// goroutines at once.
type Middleware[In any, Out any] func(ctx context.Context, v In) (Out, error)

// pauseGate is the pause state shared by Read and Write. Its zero value is
// ready to use (not paused).
type pauseGate struct {
	mu sync.Mutex
	// paused is non-nil while paused and closed on resume, which makes the
	// wait selectable together with a context.
	paused chan struct{}
}

// NewPipe creates a Pipe that moves values from in to out. Without a
// middleware it forwards values unchanged, which requires In and Out to be
// the same type. It panics if in or out is nil; nil options are ignored.
func NewPipe[In any, Out any](in chan In, out chan Out, opts ...Option[In, Out]) *Pipe[In, Out] {
	if in == nil {
		panic("pipes: nil input channel")
	}
	if out == nil {
		panic("pipes: nil output channel")
	}

	pipe := &Pipe[In, Out]{
		in:  in,
		out: out,
	}

	for _, opt := range opts {
		if opt != nil {
			opt(pipe)
		}
	}

	return pipe
}

// Start processes values until in is closed (returns nil) or ctx is done
// (returns ctx.Err()), then waits for work still in flight and closes out.
// It blocks, so run it in its own goroutine.
//
// By default values are processed one at a time, in order. In async modes
// (WithWorkerPool, WithConcurrency) middleware calls overlap and
// results reach out in completion order, not input order.
//
// Start also returns early with the pool's error if a worker pool set with
// WithWorkerPool has been shut down, and with ErrMiddlewareRequired if the
// pipe has no middleware and In differs from Out.
//
// A Pipe is single-use: only the first call to Start runs it, any later
// call returns ErrAlreadyStarted without touching the channels.
func (p *Pipe[In, Out]) Start(ctx context.Context) error {
	if !p.started.CompareAndSwap(false, true) {
		return ErrAlreadyStarted
	}

	hasMiddleware := p.middleware != nil
	async := p.workerPool != nil || p.concurrency > 0

	process := p.middleware
	if process == nil {
		if reflect.TypeFor[In]() != reflect.TypeFor[Out]() {
			close(p.out)
			return ErrMiddlewareRequired
		}
		// Without a middleware values are forwarded as they are, which is
		// only possible when both channels carry the same type.
		process = func(_ context.Context, v In) (Out, error) {
			out, _ := any(v).(Out)
			return out, nil
		}
	}

	// handle reports whether the value should be forwarded.
	handle := func(err error) bool {
		if err == nil {
			return true
		}
		if p.onError != nil {
			p.onError(err)
		}
		return false
	}

	var sem chan struct{}
	if p.concurrency > 0 {
		sem = make(chan struct{}, p.concurrency)
	}

	var inflight sync.WaitGroup
	defer func() {
		inflight.Wait()
		close(p.out)
	}()

	for {
		select {
		case v, ok := <-p.in:
			if !ok {
				return nil
			}

			if !async || !hasMiddleware {
				out, err := process(ctx, v)
				if !handle(err) {
					continue
				}
				if !send(ctx, p.out, out) {
					return ctx.Err()
				}
				continue
			}

			if p.workerPool != nil {
				// Buffered so the worker never blocks on a result nobody waits for.
				resultCh := make(chan worker.Response[Out], 1)

				err := p.workerPool.SubmitCtx(ctx, worker.Task[Out]{
					Result: resultCh,
					Exec: func(ctx context.Context) (Out, error) {
						return process(ctx, v)
					},
				})
				if err != nil {
					return err
				}

				inflight.Add(1)
				go func() {
					defer inflight.Done()
					select {
					case res := <-resultCh:
						if handle(res.Err) {
							send(ctx, p.out, res.Value)
						}
					case <-ctx.Done():
					}
				}()

				continue
			}

			if sem != nil {
				select {
				case sem <- struct{}{}:
				case <-ctx.Done():
					return ctx.Err()
				}
			}

			inflight.Add(1)
			go func() {
				defer inflight.Done()
				if sem != nil {
					defer func() { <-sem }()
				}
				out, err := process(ctx, v)
				if handle(err) {
					send(ctx, p.out, out)
				}
			}()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// send delivers v to ch unless ctx is cancelled first.
func send[T any](ctx context.Context, ch chan<- T, v T) bool {
	select {
	case ch <- v:
		return true
	case <-ctx.Done():
		return false
	}
}

// Read receives the next result from out. It blocks while the pipe is
// paused (see Pause); ok is false once out is closed. Code that must not be
// affected by Pause can use the channels directly.
func (p *Pipe[In, Out]) Read() (Out, bool) {
	_ = p.gate.wait(context.Background(), nil, nil)

	v, ok := <-p.out
	return v, ok
}

// Write sends v to the pipe's input. It blocks while the pipe is paused (see
// Pause). Code that must not be affected by Pause can use the channels
// directly.
func (p *Pipe[In, Out]) Write(v In) {
	_ = p.gate.wait(context.Background(), nil, nil)
	p.in <- v
}

// Pause makes Read and Write block until Resume is called. The processing
// done by Start and direct use of the channels are not affected. Pauses
// don't nest: a single Resume releases the pipe however many times Pause
// was called.
func (p *Pipe[In, Out]) Pause() {
	p.gate.pause()
}

// Resume releases Read and Write calls blocked by Pause.
func (p *Pipe[In, Out]) Resume() {
	p.gate.resume()
}

// pause closes the gate. Pauses don't nest: one resume reopens it no
// matter how many times pause was called.
func (g *pauseGate) pause() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.paused == nil {
		g.paused = make(chan struct{})
	}
}

// resume opens the gate and releases every waiter.
func (g *pauseGate) resume() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.paused != nil {
		close(g.paused)
		g.paused = nil
	}
}

// wait blocks while the gate is closed. It returns nil once the gate is
// open, ctx.Err() if ctx is done first and errStop if stop is closed first.
// A nil stop never fires.
func (g *pauseGate) wait(ctx context.Context, stop <-chan struct{}, errStop error) error {
	for {
		g.mu.Lock()
		paused := g.paused
		g.mu.Unlock()
		if paused == nil {
			return nil
		}

		select {
		case <-paused:
			// Resumed, but it may have been paused again since: recheck.
		case <-ctx.Done():
			return ctx.Err()
		case <-stop:
			return errStop
		}
	}
}
