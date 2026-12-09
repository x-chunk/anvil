package pipes

import (
	"context"
	"testing"

	"go.xchunk.org/anvil/v2/worker"
)

func BenchmarkPipe(b *testing.B) {
	wp := worker.New[int](4, 16)
	wp.Start(context.Background())
	defer wp.Shutdown()

	for name, opts := range map[string][]Option[int, int]{
		"sequential":          nil,
		"concurrency":         {WithConcurrency[int, int](4)},
		"concurrency-ordered": {WithConcurrency[int, int](4), WithOrdered[int, int]()},
		"worker-pool":         {WithWorkerPool[int, int](wp)},
	} {
		b.Run(name, func(b *testing.B) {
			in, out := make(chan int), make(chan int)
			opts := append(opts, WithMiddleware(pure(func(v int) int { return v + 1 })))
			p := NewPipe(in, out, opts...)
			go p.Start(context.Background())
			go func() {
				for i := 0; i < b.N; i++ {
					in <- i
				}
				close(in)
			}()

			b.ReportAllocs()
			for range out {
			}
			if err := p.Err(); err != nil {
				b.Fatal(err)
			}
		})
	}
}
