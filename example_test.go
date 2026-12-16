package shedx_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/bakhod1r/shedx"
)

func ExampleNewConcurrency() {
	limiter := shedx.NewConcurrency(1)
	ctx := context.Background()

	done, err := limiter.Acquire(ctx)
	if err != nil {
		panic(err)
	}
	defer done(shedx.Success)

	// The only slot is taken and there is no queue, so this one is shed.
	_, err = limiter.Acquire(ctx)
	fmt.Println(errors.Is(err, shedx.ErrShed), errors.Is(err, shedx.ErrLimitExceeded))

	st := limiter.Stats()
	fmt.Println(st.InFlight, st.Admitted, st.Shed)
	// Output:
	// true true
	// 1 1 1
}

func ExampleNewAdaptive() {
	limiter := shedx.NewAdaptive(
		shedx.WithInitialLimit(2),
		shedx.WithLimitRange(1, 10),
	)
	ctx := context.Background()

	done1, _ := limiter.Acquire(ctx)
	done2, _ := limiter.Acquire(ctx)
	_, err := limiter.Acquire(ctx)
	fmt.Println(errors.Is(err, shedx.ErrShed))

	done1(shedx.Success)
	done2(shedx.Ignored)
	fmt.Println(limiter.Stats().InFlight)
	// Output:
	// true
	// 0
}

func ExampleNewCoDel() {
	limiter := shedx.NewCoDel(1, shedx.WithCoDelQueueSize(8))
	ctx := context.Background()

	done, err := limiter.Acquire(ctx)
	if err != nil {
		panic(err)
	}
	fmt.Println(limiter.Stats().InFlight)
	done(shedx.Success)
	fmt.Println(limiter.Stats().InFlight)
	// Output:
	// 1
	// 0
}

func ExampleNewPriority() {
	limiter := shedx.NewPriority(1, shedx.WithPriorityQueue(1, 10*time.Millisecond))

	done, err := limiter.Acquire(context.Background())
	if err != nil {
		panic(err)
	}
	defer done(shedx.Success)

	// The slot stays busy, so a low priority request waits in the queue
	// and is shed when its wait runs out.
	ctx := shedx.WithPriority(context.Background(), shedx.PriorityLow)
	_, err = limiter.Acquire(ctx)
	fmt.Println(errors.Is(err, shedx.ErrShed), errors.Is(err, shedx.ErrQueueTimeout))
	// Output:
	// true true
}

func ExampleMiddleware() {
	limiter := shedx.NewConcurrency(1)
	handler := shedx.Middleware(limiter)(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, "ok")
		}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	fmt.Println(rec.Code, rec.Body.String())

	// Hold the only slot, then send another request.
	done, _ := limiter.Acquire(context.Background())
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	fmt.Println(rec.Code, rec.Header().Get("Retry-After"))
	done(shedx.Success)
	// Output:
	// 200 ok
	// 503 1
}

func ExampleWithPriority() {
	ctx := shedx.WithPriority(context.Background(), shedx.PriorityCritical)
	fmt.Println(shedx.PriorityFrom(ctx) == shedx.PriorityCritical)
	fmt.Println(shedx.PriorityFrom(context.Background()) == shedx.PriorityNormal)
	// Output:
	// true
	// true
}
