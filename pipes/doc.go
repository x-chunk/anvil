// Package pipes connects channels through a processing step.
//
// A Pipe[In, Out] reads values from an input channel, passes them through a
// middleware and writes the results to an output channel:
//
//	in, out := make(chan int), make(chan string)
//	p := pipes.NewPipe(in, out,
//		pipes.WithMiddleware(func(_ context.Context, v int) (string, error) {
//			return strconv.Itoa(v), nil
//		}),
//		pipes.WithConcurrency[int, string](4),
//	)
//	go func() {
//		if err := p.Start(ctx); err != nil {
//			log.Println("pipe stopped:", err)
//		}
//	}()
//
// Options that don't mention the value types in their arguments, like
// WithConcurrency, need them spelled out as shown above.
//
// A pipe that only moves values of one type is best built with Forward,
// which the compiler checks. NewPipe without a middleware forwards values
// too, but reports a type mismatch only when Start returns
// ErrMiddlewareRequired.
//
// # Errors
//
// A middleware that returns an error, or panics, drops the value. Without
// WithErrorHandler or WithFailureHandler the value is lost silently and
// Start still returns nil. WithFailureHandler also receives the value, and
// WithStopOnError turns the first failure into the error Start returns.
//
// # Lifecycle
//
// Start runs until the input channel is closed or the context is done and
// then closes the output channel (unless WithKeepOutOpen is set). Values in
// flight at cancellation are dropped and reported with ErrDropped, unless
// WithDrainTimeout lets them through. A Pipe can be started only once; Done
// and Err report when and why it stopped.
//
// WriteCtx, ReadCtx and CloseInput wrap the channels with cancellation;
// together with Write and Read they honor Pause and Resume, which can also
// hold the processing itself with WithPausableProcessing.
//
// # Concurrency
//
// Processing is sequential unless WithConcurrency, WithWorkerPool or
// WithExecutor is used. The concurrent modes don't preserve order unless
// WithOrdered is set. In every mode a slow reader of the output channel
// slows the pipe down instead of letting values pile up in memory.
package pipes
