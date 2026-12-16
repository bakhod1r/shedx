package shedxgrpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/bakhod1r/shedx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type fakeShedder struct {
	mu       sync.Mutex
	err      error
	prio     []shedx.Priority
	outcomes []shedx.Outcome
	acquired int
}

func (f *fakeShedder) Acquire(ctx context.Context) (shedx.Done, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acquired++
	f.prio = append(f.prio, shedx.PriorityFrom(ctx))
	if f.err != nil {
		return nil, f.err
	}
	return func(o shedx.Outcome) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.outcomes = append(f.outcomes, o)
	}, nil
}

func (f *fakeShedder) Stats() shedx.Stats { return shedx.Stats{} }

type fakeStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s fakeStream) Context() context.Context { return s.ctx }

var uinfo = &grpc.UnaryServerInfo{FullMethod: "/svc/M"}
var sinfo = &grpc.StreamServerInfo{FullMethod: "/svc/S"}

func okHandler(ctx context.Context, req any) (any, error) { return "ok", nil }

func TestNilShedderPanics(t *testing.T) {
	for name, f := range map[string]func(){
		"unary":  func() { UnaryServerInterceptor(nil) },
		"stream": func() { StreamServerInterceptor(nil) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("expected panic")
				}
			}()
			f()
		})
	}
}

func TestNilOptionFuncsIgnored(t *testing.T) {
	f := &fakeShedder{}
	i := UnaryServerInterceptor(f, WithPriorityFunc(nil), WithClassifier(nil), WithSkip(nil), nil)
	if _, err := i(context.Background(), nil, uinfo, okHandler); err != nil {
		t.Fatal(err)
	}
	if len(f.outcomes) != 1 || f.outcomes[0] != shedx.Success || f.prio[0] != shedx.PriorityNormal {
		t.Fatalf("got %v %v", f.outcomes, f.prio)
	}
}

func TestUnaryPassThrough(t *testing.T) {
	f := &fakeShedder{}
	resp, err := UnaryServerInterceptor(f)(context.Background(), nil, uinfo, okHandler)
	if err != nil || resp != "ok" {
		t.Fatal(resp, err)
	}
	if len(f.outcomes) != 1 || f.outcomes[0] != shedx.Success {
		t.Fatalf("outcomes %v", f.outcomes)
	}
}

func TestShed(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []Option
		want codes.Code
	}{
		{"default", nil, codes.ResourceExhausted},
		{"custom", []Option{WithShedCode(codes.Unavailable)}, codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeShedder{err: shedx.ErrQueueFull}
			called := false
			h := func(ctx context.Context, req any) (any, error) { called = true; return nil, nil }
			_, err := UnaryServerInterceptor(f, tc.opts...)(context.Background(), nil, uinfo, h)
			if status.Code(err) != tc.want || status.Convert(err).Message() != shedx.ErrQueueFull.Error() {
				t.Fatalf("err %v", err)
			}
			if called {
				t.Fatal("handler ran")
			}
			serr := StreamServerInterceptor(f, tc.opts...)(nil, fakeStream{ctx: context.Background()}, sinfo,
				func(any, grpc.ServerStream) error { called = true; return nil })
			if status.Code(serr) != tc.want || called {
				t.Fatalf("stream err %v called %v", serr, called)
			}
			if len(f.outcomes) != 0 {
				t.Fatal("Done called on shed")
			}
		})
	}
}

func TestPriority(t *testing.T) {
	inMD := func(k, v string) context.Context {
		return metadata.NewIncomingContext(context.Background(), metadata.Pairs(k, v))
	}
	for _, tc := range []struct {
		name string
		ctx  context.Context
		opt  Option
		want shedx.Priority
	}{
		{"default", context.Background(), nil, shedx.PriorityNormal},
		{"func", context.Background(), WithPriorityFunc(func(_ context.Context, m string) shedx.Priority {
			if m == "/svc/M" {
				return shedx.PriorityLow
			}
			return shedx.PriorityHigh
		}), shedx.PriorityLow},
		{"md critical", inMD("x-prio", "Critical"), WithPriorityFunc(MetadataPriority("x-prio")), shedx.PriorityCritical},
		{"md high", inMD("x-prio", " high "), WithPriorityFunc(MetadataPriority("x-prio")), shedx.PriorityHigh},
		{"md low", inMD("x-prio", "low"), WithPriorityFunc(MetadataPriority("x-prio")), shedx.PriorityLow},
		{"md junk", inMD("x-prio", "zzz"), WithPriorityFunc(MetadataPriority("x-prio")), shedx.PriorityNormal},
		{"md missing key", inMD("other", "low"), WithPriorityFunc(MetadataPriority("x-prio")), shedx.PriorityNormal},
		{"md none", context.Background(), WithPriorityFunc(MetadataPriority("x-prio")), shedx.PriorityNormal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeShedder{}
			var opts []Option
			if tc.opt != nil {
				opts = append(opts, tc.opt)
			}
			var seen shedx.Priority = 255
			h := func(ctx context.Context, req any) (any, error) { seen = shedx.PriorityFrom(ctx); return nil, nil }
			if _, err := UnaryServerInterceptor(f, opts...)(tc.ctx, nil, uinfo, h); err != nil {
				t.Fatal(err)
			}
			if f.prio[0] != tc.want || seen != tc.want {
				t.Fatalf("acquire %v handler %v want %v", f.prio[0], seen, tc.want)
			}
		})
	}
}

func TestStreamSeesPriority(t *testing.T) {
	f := &fakeShedder{}
	i := StreamServerInterceptor(f, WithPriorityFunc(func(context.Context, string) shedx.Priority { return shedx.PriorityHigh }))
	var seen shedx.Priority = 255
	err := i(nil, fakeStream{ctx: context.Background()}, sinfo, func(_ any, ss grpc.ServerStream) error {
		seen = shedx.PriorityFrom(ss.Context())
		if len(f.outcomes) != 0 {
			t.Error("Done before stream end")
		}
		return nil
	})
	if err != nil || seen != shedx.PriorityHigh {
		t.Fatal(err, seen)
	}
	if len(f.outcomes) != 1 || f.outcomes[0] != shedx.Success {
		t.Fatalf("outcomes %v", f.outcomes)
	}
}

func TestSkip(t *testing.T) {
	f := &fakeShedder{err: shedx.ErrLimitExceeded}
	skip := WithSkip(func(_ context.Context, m string) bool { return m == "/svc/M" || m == "/svc/S" })
	if resp, err := UnaryServerInterceptor(f, skip)(context.Background(), nil, uinfo, okHandler); err != nil || resp != "ok" {
		t.Fatal(resp, err)
	}
	if err := StreamServerInterceptor(f, skip)(nil, fakeStream{ctx: context.Background()}, sinfo,
		func(any, grpc.ServerStream) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if f.acquired != 0 {
		t.Fatal("Acquire called for skipped call")
	}
}

func TestClassifyError(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want shedx.Outcome
	}{
		{"nil", nil, shedx.Success},
		{"canceled", status.Error(codes.Canceled, "x"), shedx.Ignored},
		{"ctx canceled", context.Canceled, shedx.Ignored},
		{"wrapped ctx canceled", fmt.Errorf("w: %w", context.Canceled), shedx.Ignored},
		{"exhausted", status.Error(codes.ResourceExhausted, "x"), shedx.Dropped},
		{"unavailable", status.Error(codes.Unavailable, "x"), shedx.Dropped},
		{"deadline", status.Error(codes.DeadlineExceeded, "x"), shedx.Dropped},
		{"ctx deadline", context.DeadlineExceeded, shedx.Dropped},
		{"wrapped status", fmt.Errorf("w: %w", status.Error(codes.Unavailable, "x")), shedx.Dropped},
		{"wrapped canceled status", fmt.Errorf("w: %w", status.Error(codes.Canceled, "x")), shedx.Ignored},
		{"invalid arg", status.Error(codes.InvalidArgument, "x"), shedx.Success},
		{"internal", status.Error(codes.Internal, "x"), shedx.Success},
		{"plain", errors.New("boom"), shedx.Success},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ClassifyError(tc.err); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestCustomClassifier(t *testing.T) {
	f := &fakeShedder{}
	boom := errors.New("boom")
	i := UnaryServerInterceptor(f, WithClassifier(func(err error) shedx.Outcome {
		if errors.Is(err, boom) {
			return shedx.Dropped
		}
		return shedx.Ignored
	}))
	_, err := i(context.Background(), nil, uinfo, func(context.Context, any) (any, error) { return nil, boom })
	if !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if len(f.outcomes) != 1 || f.outcomes[0] != shedx.Dropped {
		t.Fatalf("outcomes %v", f.outcomes)
	}
}

func TestPanicDropsOnce(t *testing.T) {
	t.Run("unary", func(t *testing.T) {
		f := &fakeShedder{}
		func() {
			defer func() {
				if r := recover(); r != "kaboom" {
					t.Fatalf("recovered %v", r)
				}
			}()
			UnaryServerInterceptor(f)(context.Background(), nil, uinfo, func(context.Context, any) (any, error) { panic("kaboom") })
		}()
		if len(f.outcomes) != 1 || f.outcomes[0] != shedx.Dropped {
			t.Fatalf("outcomes %v", f.outcomes)
		}
	})
	t.Run("stream", func(t *testing.T) {
		f := &fakeShedder{}
		func() {
			defer func() {
				if r := recover(); r != "kaboom" {
					t.Fatalf("recovered %v", r)
				}
			}()
			StreamServerInterceptor(f)(nil, fakeStream{ctx: context.Background()}, sinfo, func(any, grpc.ServerStream) error { panic("kaboom") })
		}()
		if len(f.outcomes) != 1 || f.outcomes[0] != shedx.Dropped {
			t.Fatalf("outcomes %v", f.outcomes)
		}
	})
}

func TestCancelledBeforeAdmission(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f := &fakeShedder{err: ctx.Err()}
	called := false
	h := func(context.Context, any) (any, error) { called = true; return nil, nil }
	_, err := UnaryServerInterceptor(f)(ctx, nil, uinfo, h)
	if status.Code(err) != codes.Canceled || called {
		t.Fatalf("err %v called %v", err, called)
	}

	dctx, dcancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer dcancel()
	f = &fakeShedder{err: dctx.Err()}
	err = StreamServerInterceptor(f)(nil, fakeStream{ctx: dctx}, sinfo, func(any, grpc.ServerStream) error { called = true; return nil })
	if status.Code(err) != codes.DeadlineExceeded || called {
		t.Fatalf("err %v called %v", err, called)
	}

	// Real shedder with a cancelled context.
	c := shedx.NewConcurrency(1)
	_, err = UnaryServerInterceptor(c)(ctx, nil, uinfo, h)
	if err == nil && called {
		t.Log("real shedder admitted a cancelled ctx (allowed by contract)")
	}
}

type blockingHealth struct {
	*health.Server
	entered chan struct{}
	release chan struct{}
}

func (b *blockingHealth) Check(ctx context.Context, _ *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	b.entered <- struct{}{}
	<-b.release
	return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
}

func TestEndToEndBufconn(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	hs := &blockingHealth{Server: health.NewServer(), entered: make(chan struct{}, 2), release: make(chan struct{})}
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(UnaryServerInterceptor(shedx.NewConcurrency(1))),
		grpc.ChainStreamInterceptor(StreamServerInterceptor(shedx.NewConcurrency(1))),
	)
	healthpb.RegisterHealthServer(srv, hs)
	go srv.Serve(lis)
	defer srv.Stop()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cl := healthpb.NewHealthClient(conn)

	first := make(chan error, 1)
	go func() {
		_, err := cl.Check(context.Background(), &healthpb.HealthCheckRequest{})
		first <- err
	}()
	select {
	case <-hs.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first call never reached handler")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = cl.Check(ctx, &healthpb.HealthCheckRequest{})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("second call: %v", err)
	}

	close(hs.release)
	if err := <-first; err != nil {
		t.Fatalf("first call: %v", err)
	}
}
