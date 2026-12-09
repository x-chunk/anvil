package pipes_test

import (
	"context"
	"fmt"
	"strconv"

	"go.xchunk.org/anvil/v2/pipes"
)

func ExampleNewPipe() {
	in, out := make(chan int), make(chan int)
	p := pipes.NewPipe(in, out, pipes.WithMiddleware(func(_ context.Context, v int) (int, error) { return v * 10, nil }))
	go func() {
		if err := p.Start(context.Background()); err != nil {
			fmt.Println("pipe stopped:", err)
		}
	}()

	go func() {
		in <- 1
		in <- 2
		close(in)
	}()

	for v := range out {
		fmt.Println(v)
	}
	// Output:
	// 10
	// 20
}

func ExampleNewPipe_convert() {
	in, out := make(chan int), make(chan string)
	p := pipes.NewPipe(in, out,
		pipes.WithMiddleware(func(_ context.Context, v int) (string, error) { return "#" + strconv.Itoa(v), nil }),
	)
	go func() {
		if err := p.Start(context.Background()); err != nil {
			fmt.Println("pipe stopped:", err)
		}
	}()

	go func() {
		in <- 7
		close(in)
	}()

	fmt.Println(<-out)
	// Output: #7
}

func ExampleWithErrorHandler() {
	var dropped []error

	in, out := make(chan string), make(chan int)
	p := pipes.NewPipe(in, out,
		pipes.WithMiddleware(func(_ context.Context, s string) (int, error) {
			return strconv.Atoi(s)
		}),
		// The pipe is sequential, and out is closed before the loop below
		// ends, so reading dropped afterwards is race-free.
		pipes.WithErrorHandler[string, int](func(err error) {
			dropped = append(dropped, err)
		}),
	)
	go func() {
		if err := p.Start(context.Background()); err != nil {
			fmt.Println("pipe stopped:", err)
		}
	}()

	go func() {
		in <- "1"
		in <- "oops"
		in <- "3"
		close(in)
	}()

	for v := range out {
		fmt.Println(v)
	}
	for _, err := range dropped {
		fmt.Println("dropped:", err)
	}
	// Output:
	// 1
	// 3
	// dropped: strconv.Atoi: parsing "oops": invalid syntax
}

func ExampleForward() {
	in, out := make(chan string), make(chan string)
	p := pipes.Forward(in, out)
	go func() {
		if err := p.Start(context.Background()); err != nil {
			fmt.Println("pipe stopped:", err)
		}
	}()

	go func() {
		in <- "a"
		in <- "b"
		close(in)
	}()
	for v := range out {
		fmt.Println(v)
	}
	// Output:
	// a
	// b
}

func ExampleWithFailureHandler() {
	in, out := make(chan string), make(chan int)
	p := pipes.NewPipe(in, out,
		pipes.WithMiddleware(func(_ context.Context, s string) (int, error) {
			return strconv.Atoi(s)
		}),
		pipes.WithOrdered[string, int](),
		pipes.WithConcurrency[string, int](4),
		// Called with the value, so it can be retried or dead-lettered.
		// The handler runs on the pipe's collector goroutine, before the
		// next value reaches out, so this output is deterministic.
		pipes.WithFailureHandler[string, int](func(_ context.Context, s string, err error) {
			fmt.Printf("failed: %q\n", s)
		}),
	)

	go func() {
		for _, s := range []string{"1", "two", "3"} {
			if err := p.WriteCtx(context.Background(), s); err != nil {
				fmt.Println("write:", err)
				return
			}
		}
		p.CloseInput()
	}()
	go p.Start(context.Background()) // the error is read through p.Err below

	for v := range out {
		fmt.Println(v)
	}
	<-p.Done()
	fmt.Println("err:", p.Err())
	// Output:
	// 1
	// failed: "two"
	// 3
	// err: <nil>
}
