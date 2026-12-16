package shedxgrpc

import (
	"context"
	"errors"
	"io"
	"net"
	"reflect"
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

func (f *fakeShedder) got() []shedx.Outcome {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]shedx.Outcome(nil), f.outcomes...)
}

func callUnary(i grpc.UnaryClientInterceptor, ctx context.Context, inv grpc.UnaryInvoker) error {
	return i(ctx, "/svc/M", nil, nil, nil, inv)
}

func TestClientNilShedderPanics(t *testing.T) {
	for _, f := range []func(){
		func() { UnaryClientInterceptor(nil) },
		func() { StreamClientInterceptor(nil) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("no panic")
				}
			}()
			f()
		}()
	}
}

func TestUnaryClientPassThroughAndClassifier(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want shedx.Outcome
	}{
		{"ok", nil, shedx.Success},
		{"unavailable", status.Error(codes.Unavailable, "x"), shedx.Dropped},
		{"canceled", status.Error(codes.Canceled, "x"), shedx.Ignored},
		{"other", status.Error(codes.NotFound, "x"), shedx.Success},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeShedder{}
			err := callUnary(UnaryClientInterceptor(f), context.Background(),
				func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error { return tc.err })
			if err != tc.err {
				t.Fatalf("err %v", err)
			}
			if got := f.got(); !reflect.DeepEqual(got, []shedx.Outcome{tc.want}) {
				t.Fatalf("outcomes %v", got)
			}
		})
	}
	t.Run("custom classifier", func(t *testing.T) {
		f := &fakeShedder{}
		i := UnaryClientInterceptor(f, WithClassifier(func(error) shedx.Outcome { return shedx.Ignored }))
		_ = callUnary(i, context.Background(), func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			return errors.New("x")
		})
		if got := f.got(); !reflect.DeepEqual(got, []shedx.Outcome{shedx.Ignored}) {
			t.Fatalf("outcomes %v", got)
		}
	})
}

func TestUnaryClientShed(t *testing.T) {
	for _, code := range []codes.Code{codes.ResourceExhausted, codes.Unavailable} {
		f := &fakeShedder{err: shedx.ErrShed}
		called := false
		opts := []Option{}
		if code != codes.ResourceExhausted {
			opts = append(opts, WithShedCode(code))
		}
		err := callUnary(UnaryClientInterceptor(f, opts...), context.Background(),
			func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
				called = true
				return nil
			})
		if called || status.Code(err) != code {
			t.Fatalf("called=%v err=%v want %v", called, err, code)
		}
		if len(f.got()) != 0 {
			t.Fatal("Done called for shed call")
		}
	}
}

func TestUnaryClientContextError(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want codes.Code
	}{{context.Canceled, codes.Canceled}, {context.DeadlineExceeded, codes.DeadlineExceeded}} {
		f := &fakeShedder{err: tc.err}
		called := false
		err := callUnary(UnaryClientInterceptor(f), context.Background(),
			func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
				called = true
				return nil
			})
		if called || status.Code(err) != tc.want {
			t.Fatalf("called=%v err=%v", called, err)
		}
	}
}

func TestUnaryClientSkip(t *testing.T) {
	f := &fakeShedder{err: shedx.ErrShed}
	called := false
	i := UnaryClientInterceptor(f, WithSkip(func(context.Context, string) bool { return true }))
	err := callUnary(i, context.Background(),
		func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			called = true
			return nil
		})
	if err != nil || !called || f.acquired != 0 {
		t.Fatalf("err=%v called=%v acquired=%d", err, called, f.acquired)
	}
}

func TestUnaryClientPriority(t *testing.T) {
	inv := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error { return nil }
	f := &fakeShedder{}
	ctx := shedx.WithPriority(context.Background(), shedx.PriorityHigh)
	_ = callUnary(UnaryClientInterceptor(f), ctx, inv)
	_ = callUnary(UnaryClientInterceptor(f, WithPriorityFunc(func(context.Context, string) shedx.Priority { return shedx.PriorityLow })), ctx, inv)
	_ = callUnary(UnaryClientInterceptor(f), context.Background(), inv)
	want := []shedx.Priority{shedx.PriorityHigh, shedx.PriorityLow, shedx.PriorityNormal}
	if !reflect.DeepEqual(f.prio, want) {
		t.Fatalf("prio %v want %v", f.prio, want)
	}
}

func TestUnaryClientPanic(t *testing.T) {
	f := &fakeShedder{}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("panic swallowed")
			}
		}()
		_ = callUnary(UnaryClientInterceptor(f), context.Background(),
			func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error { panic("boom") })
	}()
	if got := f.got(); !reflect.DeepEqual(got, []shedx.Outcome{shedx.Dropped}) {
		t.Fatalf("outcomes %v", got)
	}
}

// fakeCS is a scriptable grpc.ClientStream.
type fakeCS struct {
	grpc.ClientStream
	ctx    context.Context
	recv   error
	send   error
	header error
}

func (s *fakeCS) Header() (metadata.MD, error) { return nil, s.header }
func (s *fakeCS) SendMsg(any) error            { return s.send }
func (s *fakeCS) RecvMsg(any) error            { return s.recv }
func (s *fakeCS) Context() context.Context     { return s.ctx }

func openStream(t *testing.T, f *fakeShedder, cs *fakeCS, opts ...Option) (grpc.ClientStream, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cs.ctx = ctx
	st, err := StreamClientInterceptor(f, opts...)(ctx, &grpc.StreamDesc{}, nil, "/svc/S",
		func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
			return cs, nil
		})
	if err != nil {
		t.Fatal(err)
	}
	return st, cancel
}

func waitOutcomes(t *testing.T, f *fakeShedder, n int) []shedx.Outcome {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(f.got()) < n && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	return f.got()
}

func TestStreamClientHeldUntilEOF(t *testing.T) {
	f := &fakeShedder{}
	cs := &fakeCS{}
	st, _ := openStream(t, f, cs)
	if len(f.got()) != 0 {
		t.Fatal("released early")
	}
	cs.recv = nil
	_ = st.RecvMsg(nil)
	_ = st.SendMsg(nil)
	if len(f.got()) != 0 {
		t.Fatal("released on successful message")
	}
	cs.send = io.EOF
	if err := st.SendMsg(nil); err != io.EOF || len(f.got()) != 0 {
		t.Fatal("SendMsg io.EOF must not finish")
	}
	cs.recv = io.EOF
	_ = st.RecvMsg(nil)
	if got := f.got(); !reflect.DeepEqual(got, []shedx.Outcome{shedx.Success}) {
		t.Fatalf("outcomes %v", got)
	}
}

func TestStreamClientRecvError(t *testing.T) {
	f := &fakeShedder{}
	cs := &fakeCS{recv: status.Error(codes.Unavailable, "down")}
	st, _ := openStream(t, f, cs)
	if err := st.RecvMsg(nil); err == nil {
		t.Fatal("want error")
	}
	if got := f.got(); !reflect.DeepEqual(got, []shedx.Outcome{shedx.Dropped}) {
		t.Fatalf("outcomes %v", got)
	}
}

func TestStreamClientHeaderAndSendErrors(t *testing.T) {
	f := &fakeShedder{}
	st, _ := openStream(t, f, &fakeCS{header: status.Error(codes.Unavailable, "x")})
	_, _ = st.Header()
	f2 := &fakeShedder{}
	st2, _ := openStream(t, f2, &fakeCS{send: status.Error(codes.Canceled, "x")})
	_ = st2.SendMsg(nil)
	if got := f.got(); !reflect.DeepEqual(got, []shedx.Outcome{shedx.Dropped}) {
		t.Fatalf("header outcomes %v", got)
	}
	if got := f2.got(); !reflect.DeepEqual(got, []shedx.Outcome{shedx.Ignored}) {
		t.Fatalf("send outcomes %v", got)
	}
}

func TestStreamClientContextCancel(t *testing.T) {
	f := &fakeShedder{}
	_, cancel := openStream(t, f, &fakeCS{})
	if len(f.got()) != 0 {
		t.Fatal("released early")
	}
	cancel()
	if got := waitOutcomes(t, f, 1); !reflect.DeepEqual(got, []shedx.Outcome{shedx.Ignored}) {
		t.Fatalf("outcomes %v", got)
	}
}

func TestStreamClientDoneOnce(t *testing.T) {
	f := &fakeShedder{}
	cs := &fakeCS{recv: io.EOF, header: errors.New("h")}
	st, cancel := openStream(t, f, cs)
	_ = st.RecvMsg(nil)
	_ = st.RecvMsg(nil)
	_, _ = st.Header()
	cancel()
	time.Sleep(50 * time.Millisecond)
	if got := f.got(); !reflect.DeepEqual(got, []shedx.Outcome{shedx.Success}) {
		t.Fatalf("outcomes %v", got)
	}
}

func TestStreamClientStreamerError(t *testing.T) {
	f := &fakeShedder{}
	want := status.Error(codes.Unavailable, "x")
	st, err := StreamClientInterceptor(f)(context.Background(), &grpc.StreamDesc{}, nil, "/svc/S",
		func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
			return nil, want
		})
	if st != nil || err != want {
		t.Fatalf("st=%v err=%v", st, err)
	}
	if got := f.got(); !reflect.DeepEqual(got, []shedx.Outcome{shedx.Dropped}) {
		t.Fatalf("outcomes %v", got)
	}
}

func TestStreamClientShedSkipPanic(t *testing.T) {
	called := false
	streamer := func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
		called = true
		return &fakeCS{ctx: context.Background()}, nil
	}
	f := &fakeShedder{err: shedx.ErrShed}
	_, err := StreamClientInterceptor(f, WithShedCode(codes.Unavailable))(context.Background(), &grpc.StreamDesc{}, nil, "/svc/S", streamer)
	if called || status.Code(err) != codes.Unavailable {
		t.Fatalf("called=%v err=%v", called, err)
	}
	_, err = StreamClientInterceptor(f, WithSkip(func(context.Context, string) bool { return true }))(context.Background(), &grpc.StreamDesc{}, nil, "/svc/S", streamer)
	if err != nil || !called {
		t.Fatalf("skip: %v", err)
	}
	f2 := &fakeShedder{}
	func() {
		defer func() { _ = recover() }()
		_, _ = StreamClientInterceptor(f2)(context.Background(), &grpc.StreamDesc{}, nil, "/svc/S",
			func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
				panic("boom")
			})
	}()
	if got := f2.got(); !reflect.DeepEqual(got, []shedx.Outcome{shedx.Dropped}) {
		t.Fatalf("outcomes %v", got)
	}
}

func TestClientEndToEndBufconn(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	hs := health.NewServer()
	reached := make(chan struct{}, 16)
	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		reached <- struct{}{}
		return h(ctx, req)
	}), grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
		reached <- struct{}{}
		return h(srv, ss)
	}))
	healthpb.RegisterHealthServer(srv, hs)
	go srv.Serve(lis)
	defer srv.Stop()

	lim := shedx.NewConcurrency(1)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(UnaryClientInterceptor(lim)),
		grpc.WithChainStreamInterceptor(StreamClientInterceptor(lim)))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cl := healthpb.NewHealthClient(conn)

	wctx, wcancel := context.WithCancel(context.Background())
	defer wcancel()
	w, err := cl.Watch(wctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Recv(); err != nil {
		t.Fatal(err)
	}
	<-reached

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = cl.Check(ctx, &healthpb.HealthCheckRequest{})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("second call: %v", err)
	}
	select {
	case <-reached:
		t.Fatal("shed call reached the server")
	case <-time.After(50 * time.Millisecond):
	}

	wcancel()
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err = cl.Check(ctx, &healthpb.HealthCheckRequest{})
		if err == nil {
			break
		}
		if status.Code(err) != codes.ResourceExhausted || time.Now().After(deadline) {
			t.Fatalf("after cancel: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
}
