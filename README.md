# anvil

Anvil — a small Go library of generic building blocks: a TTL cache, a worker
pool and channel pipes.

```sh
go get go.xchunk.org/anvil/v2
```

Requires Go 1.22 or newer. The code of the previous major version lives on the
`legacy/v1` branch (`go.xchunk.org/anvil`, v1.x tags).

## Packages

| Package | |
|---|---|
| [`cache`](cache) | **Deprecated:** moved to [`go.xchunk.org/cache`](https://pkg.go.dev/go.xchunk.org/cache). In-memory TTL cache, safe for concurrent use. `GetOrSet` shares one load between concurrent callers, `SetWithTTL` sets a per-item lifetime, expired items are swept automatically. A TTL of 0 means no expiry. |
| [`worker`](worker) | `Pool`: a fixed number of workers fed from a bounded queue. `Do`/`Go` run a function and return its result, `ShutdownCtx` bounds the shutdown, panics in tasks are recovered as `*PanicError`. |
| [`pipes`](pipes) | `Pipe[In, Out]`: connects channels through a (possibly concurrent, possibly fallible) processing step with backpressure, optional ordering, failure handling, drain on shutdown and `Pause`/`Resume`. |

## Examples

```go
// Cache: the loader runs once even if many goroutines ask for the same key.
c := cache.New[string, User](time.Minute)
u, err := c.GetOrSet("alice", func() (User, error) { return loadUser("alice") })
```

```go
// Worker pool.
wp := worker.New[int](4, 16) // 4 workers, queue of 16
wp.Start(ctx)
defer wp.Shutdown()

n, err := wp.Do(ctx, compute) // runs compute on the pool and waits for it
if err != nil {
	return err
}
```

```go
// Pipe: run a fallible step on up to 4 values at a time.
in, out := make(chan string), make(chan int)
p := pipes.NewPipe(in, out,
	pipes.WithMiddleware(func(_ context.Context, s string) (int, error) { return strconv.Atoi(s) }),
	pipes.WithConcurrency[string, int](4),
	pipes.WithFailureHandler[string, int](func(_ context.Context, s string, err error) {
		log.Printf("dropped %q: %v", s, err)
	}),
)
go func() {
	if err := p.Start(ctx); err != nil {
		log.Println("pipe stopped:", err)
	}
}()
```

More runnable examples live next to the code in `example_test.go` files;
see also `go doc`.

## Migrating from v1

| v1 | v2 |
|---|---|
| `anvil.NewCache`, `anvil.CacheItem` | `cache.New`, `cache.Item` |
| `Cache` with `ttl <= 0` expired items immediately | `ttl <= 0` means no expiry |
| `anvil.NewWorkerPool`, `anvil.WorkerPool`, `anvil.ErrPoolClosed` | `worker.New`, `worker.Pool`, `worker.ErrClosed` |
| `anvil.Result` and friends | removed |
| `FSM`, `FSMComparable` | removed |
| `pipes.Pipe[T]`, `pipes.TransformPipe[In, Out]` | `pipes.Pipe[In, Out]` (`Pipe[T, T]` for one type) |
| `NewTransformPipe`, `WithTransform*` | `NewPipe`, `With*` |
| `Middleware` as `func(In) Out`, `ErrMiddleware`, `WithMiddlewareErr` | `Middleware` is `func(ctx, In) (Out, error)`, set with `WithMiddleware` |
| `WithAsync` | removed; use `WithConcurrency` or `WithWorkerPool` |
| `Pull`, `Push` | removed; `Read` and `Write` honor `Pause` |
| `Lock`, `Unlock`, `Locked` | removed; use `Pause` and `Resume` |

## Versioning

The module follows [semantic versioning](https://semver.org).
