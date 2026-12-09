package worker

import (
	"context"
	"testing"
)

func BenchmarkDo(b *testing.B) {
	wp := New[int](4, 16)
	wp.Start(context.Background())
	defer wp.Shutdown()
	ctx := context.Background()
	fn := func(context.Context) (int, error) { return 1, nil }

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := wp.Do(ctx, fn); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkSubmit(b *testing.B) {
	wp := New[int](4, 16)
	wp.Start(context.Background())
	defer wp.Shutdown()
	res := make(chan Response[int], 1)
	task := Task[int]{Result: res, Exec: func(context.Context) (int, error) { return 1, nil }}

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := wp.Submit(task); err != nil {
			b.Fatal(err)
		}
		<-res
	}
}
