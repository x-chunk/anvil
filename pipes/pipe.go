package pipes

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"go.xchunk.org/anvil/v2/worker"
)

// Pipe reads values of type In from a channel, runs them through a
// middleware and writes the results of type Out to another channel.
type Pipe[In any, Out any] struct {
	in  chan In
	out chan Out

	middleware  Middleware[In, Out]
	onError     func(error)
	onFailure   func(ctx context.Context, v In, err error)
	stopOnError bool
	// drainTimeout is how long values in flight may still reach out after
	// the context passed to Start is done; 0 drops them at once.
	drainTimeout time.Duration
	keepOutOpen  bool
	workerPool   *worker.Pool[Out]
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

// ErrDropped is reported to the handler set with WithFailureHandler for a
// value that was taken from in but won't reach out because the pipe is
// stopping. It wraps the reason: the error of the context passed to Start,
// or the error that stopped the pipe. The handler of WithErrorHandler
// doesn't receive it.
var ErrDropped = errors.New("pipes: value dropped")

// Middleware converts a value of a pipe. It receives the context passed to
// Start. A value for which it returns an error is dropped instead of being
// sent to out, and the error is passed to the handlers set with
// WithErrorHandler and WithFailureHandler, if any; without a handler the
// value is lost silently. In async modes it may be called from several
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
//
// The pipe only reads in and never closes it: closing in is how the
// producer ends the stream. The pipe writes out and, by default, closes it
// when Start returns, so out must not be closed by anyone else; pass
// WithKeepOutOpen to keep it open, for example when several pipes write to
// the same channel.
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
// (returns ctx.Err()), then waits for work still in flight and closes out,
// unless WithKeepOutOpen is set.
// It blocks, so run it in its own goroutine.
//
// Cancellation stops the pipe: values already taken from in but not yet
// sent to out are dropped and reported to the handler of
// WithFailureHandler with ErrDropped; use WithDrainTimeout to let them
// through first. Middleware calls still running see a cancelled context;
// one that ignores it delays the return of Start. Start returns nil only
// if in was closed and every value was processed.
//
// By default values are processed one at a time, in order. In async modes
// (WithWorkerPool, WithConcurrency) middleware calls overlap and
// results reach out in completion order, not input order. In every mode a
// panic in the middleware is recovered and reported like a middleware
// error, as a *worker.PanicError.
//
// Start returns early with an error wrapping the pool's error if a worker
// pool set with WithWorkerPool has been shut down or its context is done,
// and with ErrMiddlewareRequired if the pipe has no middleware and In
// differs from Out. A panic in the error handler stops the pipe as well;
// Start then returns a *worker.PanicError.
//
// A Pipe is single-use: only the first call to Start runs it, any later
// call returns ErrAlreadyStarted without touching the channels.
func (p *Pipe[In, Out]) Start(ctx context.Context) error {
	if !p.started.CompareAndSwap(false, true) {
		return ErrAlreadyStarted
	}

	if !p.keepOutOpen {
		defer close(p.out)
	}

	process, err := p.processor()
	if err != nil {
		return err
	}
	return newRun(p, ctx, process).run()
}

// processor returns the function that converts each value.
func (p *Pipe[In, Out]) processor() (Middleware[In, Out], error) {
	if p.middleware != nil {
		return p.middleware, nil
	}
	if reflect.TypeFor[In]() != reflect.TypeFor[Out]() {
		return nil, ErrMiddlewareRequired
	}
	// Without a middleware values are forwarded as they are, which is only
	// possible when both channels carry the same type.
	return func(_ context.Context, v In) (Out, error) {
		out, _ := any(v).(Out)
		return out, nil
	}, nil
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
