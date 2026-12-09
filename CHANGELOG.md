# Changelog

All notable changes to this module are listed here. The module follows
[semantic versioning](https://semver.org).

## Unreleased

## 2.3.0 - 2026-12-09

### Removed

- `result`: the experimental package is removed. It was the only reason the
  module required Go 1.27. Its API was marked experimental and excluded from
  the compatibility promise, so the removal ships in a minor release; code
  that imports it must vendor it or stay on v2.2.x.

### Changed

- The module requires Go 1.22 instead of Go 1.27.
- The library is licensed under MIT instead of GPL-3.0.
- `worker`: once the context passed to `Start` is done, `SubmitCtx` fails fast
  and dequeued tasks report an error wrapping the new `ErrStopped` (and still
  the context's error).
- `worker`: a recovered panic is reported as `*PanicError`, which keeps the
  panic value and the stack; the message is unchanged.
- `worker`: `New` panics on a negative `queueSize`, `Start` on a nil context,
  and `Submit` rejects a task without `Exec` with `ErrNilExec`.
- `pipes`: in worker-pool mode the middleware receives the context passed to
  `Pipe.Start`, as documented, instead of the pool's context.
- `pipes`: a panic in the middleware is recovered and reported as a
  `*worker.PanicError` in every mode; a panic in an error handler stops the
  pipe with that error.
- `pipes`: a worker pool that is closed or whose context is done stops the
  pipe, and `Start` returns the pool's error.
- `pipes`: `Start` returns the context's error, not `nil`, when a cancellation
  dropped values after the input was closed.
- `pipes`: after cancellation, `Start` waits for the middleware calls in
  flight in worker-pool mode too.
- `pipes`: `NewPipe` panics on a nil channel and ignores nil options.

### Fixed

- `worker`: `Shutdown` no longer deadlocks behind a `Submit` blocked on a full
  queue, and blocked submitters honor their context while `Shutdown` waits.
- `worker`: an unread `Result` channel no longer keeps `Shutdown` from
  finishing.
- `worker`: `Shutdown` before `Start` answers the queued tasks with
  `ErrClosed`; a later `Start` is a no-op, and `Start` can't race `Shutdown`.
- `worker`: a task that calls `runtime.Goexit` gets `ErrGoexit` and its worker
  is replaced.
- `pipes`: worker-pool mode has backpressure: a slow reader of `out` no longer
  lets the pipe accept values and goroutines without bound.
- `pipes`: a second `Start` returns `ErrAlreadyStarted` instead of panicking.

### Added

- `worker`: `Pool.Do` and `Pool.Go`, `ShutdownCtx`, `TrySubmit` with
  `ErrQueueFull`, and `Len`, `Cap` and `Size`.
- `pipes`: `Forward`, `WithFailureHandler`, `WithStopOnError`,
  `WithDrainTimeout`, `WithKeepOutOpen`, `WithPausableProcessing`,
  `WithOrdered`, `WithExecutor` and the `Executor` interface.
- `pipes`: `WriteCtx`, `ReadCtx`, `CloseInput`, `Done` and `Err`, with
  `ErrStopped`, `ErrInputClosed` and `ErrDropped`.
