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

	middleware Middleware[In, Out]
	// identity forwards a value unchanged. Forward sets it, which proves
	// at compile time that In and Out are the same type.
	identity    Middleware[In, Out]
	onError     func(error)
	onFailure   func(ctx context.Context, v In, err error)
	stopOnError bool
	// drainTimeout is how long values in flight may still reach out after
	// the context passed to Start is done; 0 drops them at once.
	drainTimeout time.Duration
	keepOutOpen  bool
	pausable     bool
	ordered      bool
	executor     Executor[Out]
	// concurrency limits in-flight middleware calls when there is no worker
	// pool; 0 means the pipe is sequential unless executor is set.
	concurrency int

	gate pauseGate

	started atomic.Bool
	done    chan struct{} // closed when Start returns
	err     error         // returned by Start, written before done is closed

	// Guard closing in through CloseInput against concurrent WriteCtx.
	inMu      sync.Mutex
	inClosed  bool
	inClosing chan struct{}
	writers   sync.WaitGroup
}

// ErrMiddlewareRequired is returned by Start when a Pipe has no
// middleware and its input and output types differ, so there is no way to
// convert the values.
var ErrMiddlewareRequired = errors.New("pipes: middleware is required when input and output types differ")

// ErrAlreadyStarted is returned by Start when it is called on a Pipe that
// has been started before. A Pipe is single-use.
var ErrAlreadyStarted = errors.New("pipes: pipe was already started")

// ErrStopped is returned by ReadCtx and WriteCtx when the pipe has stopped:
// Start has returned, or out is closed.
var ErrStopped = errors.New("pipes: pipe is stopped")

// ErrInputClosed is returned by WriteCtx after CloseInput.
var ErrInputClosed = errors.New("pipes: input is closed")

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
		in:        in,
		out:       out,
		done:      make(chan struct{}),
		inClosing: make(chan struct{}),
	}

	for _, opt := range opts {
		if opt != nil {
			opt(pipe)
		}
	}

	return pipe
}

// Executor runs the middleware calls of a Pipe set up with WithExecutor.
// *worker.Pool implements it. SubmitCtx must run the task's Exec exactly
// once with a context, unless it returns an error, and then send exactly one
// Response to the task's Result; an error in that Response means Exec did
// not run.
type Executor[Out any] interface {
	SubmitCtx(ctx context.Context, task worker.Task[Out]) error
}

// Forward creates a Pipe that moves values from in to out unchanged,
// unless a middleware is given. It is the statically checked form of
// NewPipe for a single type: it can't fail with ErrMiddlewareRequired.
func Forward[T any](in chan T, out chan T, opts ...Option[T, T]) *Pipe[T, T] {
	p := NewPipe(in, out, opts...)
	p.identity = func(_ context.Context, v T) (T, error) { return v, nil }
	return p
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
func (p *Pipe[In, Out]) Start(ctx context.Context) (err error) {
	if !p.started.CompareAndSwap(false, true) {
		return ErrAlreadyStarted
	}
	defer func() {
		p.err = err
		close(p.done)
	}()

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
	if p.identity != nil {
		return p.identity, nil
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
// affected by Pause can use the channels directly. Read can't be cancelled;
// ReadCtx can.
func (p *Pipe[In, Out]) Read() (Out, bool) {
	_ = p.gate.wait(context.Background(), p.done, nil)

	v, ok := <-p.out
	return v, ok
}

// Write sends v to the pipe's input. It blocks while the pipe is paused (see
// Pause). Code that must not be affected by Pause can use the channels
// directly. Write can't be cancelled, blocks forever once the pipe has
// stopped and panics if in is closed; WriteCtx has none of these problems.
func (p *Pipe[In, Out]) Write(v In) {
	_ = p.gate.wait(context.Background(), p.done, nil)
	p.in <- v
}

// ReadCtx is like Read but gives up with ctx.Err() when ctx is done, and
// returns ErrStopped once out is closed or Start has returned and out has
// no value left. It also honors Pause.
func (p *Pipe[In, Out]) ReadCtx(ctx context.Context) (Out, error) {
	var zero Out
	if err := p.gate.wait(ctx, p.done, nil); err != nil {
		return zero, err
	}

	select {
	case v, ok := <-p.out:
		if !ok {
			return zero, ErrStopped
		}
		return v, nil
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-p.done:
		// With WithKeepOutOpen, out may still hold buffered values.
		select {
		case v, ok := <-p.out:
			if ok {
				return v, nil
			}
		default:
		}
		return zero, ErrStopped
	}
}

// WriteCtx is like Write but gives up with ctx.Err() when ctx is done,
// returns ErrStopped once Start has returned and ErrInputClosed after
// CloseInput. It also honors Pause.
func (p *Pipe[In, Out]) WriteCtx(ctx context.Context, v In) error {
	if err := p.gate.wait(ctx, p.done, ErrStopped); err != nil {
		return err
	}

	// No lock is held across the send, so CloseInput can't be blocked by
	// a writer; it waits for the registered writers instead.
	p.inMu.Lock()
	if p.inClosed {
		p.inMu.Unlock()
		return ErrInputClosed
	}
	p.writers.Add(1)
	p.inMu.Unlock()
	defer p.writers.Done()

	select {
	case p.in <- v:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-p.done:
		return ErrStopped
	case <-p.inClosing:
		return ErrInputClosed
	}
}

// CloseInput closes in, which ends the stream: Start processes the values
// already written and returns nil. WriteCtx calls blocked at that moment
// return ErrInputClosed. It is safe to call more than once, but in must not
// be closed by anyone else.
func (p *Pipe[In, Out]) CloseInput() {
	p.inMu.Lock()
	defer p.inMu.Unlock()
	if p.inClosed {
		return
	}
	p.inClosed = true
	close(p.inClosing)
	p.writers.Wait()
	close(p.in)
}

// Done returns a channel that is closed when Start returns. Start has
// closed out by then, unless WithKeepOutOpen is set.
func (p *Pipe[In, Out]) Done() <-chan struct{} {
	return p.done
}

// Err returns the error Start returned, or nil while it hasn't returned
// yet.
func (p *Pipe[In, Out]) Err() error {
	select {
	case <-p.done:
		return p.err
	default:
		return nil
	}
}

// Pause makes Read, Write, ReadCtx and WriteCtx block until Resume is
// called. The processing done by Start is not affected unless
// WithPausableProcessing is set; direct use of the channels never is. Pauses
// don't nest: a single Resume releases the pipe however many times Pause
// was called.
func (p *Pipe[In, Out]) Pause() {
	p.gate.pause()
}

// Resume releases the calls blocked by Pause.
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
