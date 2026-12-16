package shedxgrpc

import (
	"context"
	"sync"
	"testing"

	"google.golang.org/grpc"
)

// TestStreamClientCancelledBeforeWatcher opens streams on an already-cancelled
// context so the context watcher can finish the stream before setStop runs.
// Which side wins is a scheduling race; both must release exactly once.
func TestStreamClientCancelledBeforeWatcher(t *testing.T) {
	const n = 80000
	f := &fakeShedder{}
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < n/8; i++ {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				_, err := StreamClientInterceptor(f)(ctx, &grpc.StreamDesc{}, nil, "/svc/S",
					func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
						return &fakeCS{ctx: ctx}, nil
					})
				if err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if got := waitOutcomes(t, f, n); len(got) != n {
		t.Fatalf("released %d of %d", len(got), n)
	}
}
