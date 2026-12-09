package worker_test

import (
	"context"
	"fmt"

	"go.xchunk.org/anvil/v2/worker"
)

func ExamplePool() {
	wp := worker.New[int](2, 4)
	wp.Start(context.Background())
	defer wp.Shutdown()

	v, err := wp.Do(context.Background(), func(ctx context.Context) (int, error) {
		return 6 * 7, nil
	})
	if err != nil {
		fmt.Println("failed:", err)
		return
	}
	fmt.Println(v)
	// Output: 42
}

func ExamplePool_Go() {
	wp := worker.New[int](2, 4)
	wp.Start(context.Background())
	defer wp.Shutdown()

	// Start several tasks first, then collect their results.
	var results []<-chan worker.Response[int]
	for i := 1; i <= 3; i++ {
		res, err := wp.Go(context.Background(), func(ctx context.Context) (int, error) {
			return i * i, nil
		})
		if err != nil {
			fmt.Println("failed:", err)
			return
		}
		results = append(results, res)
	}
	for _, res := range results {
		r := <-res
		fmt.Println(r.Value, r.Err)
	}
	// Output:
	// 1 <nil>
	// 4 <nil>
	// 9 <nil>
}

func ExamplePool_Submit() {
	wp := worker.New[int](2, 4)
	wp.Start(context.Background())
	defer wp.Shutdown()

	// Buffered, so the worker never blocks on the response.
	result := make(chan worker.Response[int], 1)
	err := wp.Submit(worker.Task[int]{
		Result: result,
		Exec:   func(ctx context.Context) (int, error) { return 6 * 7, nil },
	})
	if err != nil {
		fmt.Println("failed:", err)
		return
	}

	res := <-result
	fmt.Println(res.Value, res.Err)
	// Output: 42 <nil>
}
