package shedxfasthttp

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/bakhod1r/shedx"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
)

type fakeShedder struct {
	mu       sync.Mutex
	err      error
	prio     []shedx.Priority
	outcomes []shedx.Outcome
}

func (f *fakeShedder) Acquire(ctx context.Context) (shedx.Done, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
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

func run(h fasthttp.RequestHandler, hdr ...string) *fasthttp.RequestCtx {
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(&fasthttp.Request{}, nil, nil)
	for i := 0; i+1 < len(hdr); i += 2 {
		ctx.Request.Header.Set(hdr[i], hdr[i+1])
	}
	h(ctx)
	return ctx
}

func status(code int) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(code) }
}

func TestPassThrough(t *testing.T) {
	f := &fakeShedder{}
	ctx := run(New(f)(func(ctx *fasthttp.RequestCtx) { ctx.SetBodyString("ok") }))
	if ctx.Response.StatusCode() != 200 || string(ctx.Response.Body()) != "ok" {
		t.Fatalf("got %d %q", ctx.Response.StatusCode(), ctx.Response.Body())
	}
}

func TestShed(t *testing.T) {
	f := &fakeShedder{err: shedx.ErrShed}
	called := false
	ctx := run(New(f)(func(*fasthttp.RequestCtx) { called = true }))
	if called {
		t.Fatal("next ran")
	}
	if ctx.Response.StatusCode() != 503 || string(ctx.Response.Header.Peek("Retry-After")) != "1" {
		t.Fatalf("got %d %q", ctx.Response.StatusCode(), ctx.Response.Header.Peek("Retry-After"))
	}
	if len(ctx.Response.Body()) == 0 {
		t.Fatal("empty body")
	}
}

func TestRetryAfter(t *testing.T) {
	tests := []struct {
		d    time.Duration
		want string
	}{
		{0, "1"}, {-1, ""}, {time.Millisecond, "1"}, {1500 * time.Millisecond, "2"}, {5 * time.Second, "5"},
	}
	for _, tc := range tests {
		f := &fakeShedder{err: shedx.ErrShed}
		ctx := run(New(f, Config{RetryAfter: tc.d})(status(200)))
		if got := string(ctx.Response.Header.Peek("Retry-After")); got != tc.want {
			t.Errorf("%v: got %q want %q", tc.d, got, tc.want)
		}
	}
}

func TestCustomOnShed(t *testing.T) {
	f := &fakeShedder{err: shedx.ErrShed}
	var got error
	ctx := run(New(f, Config{OnShed: func(ctx *fasthttp.RequestCtx, err error) {
		got = err
		ctx.SetStatusCode(429)
	}})(status(200)))
	if ctx.Response.StatusCode() != 429 || !errors.Is(got, shedx.ErrShed) {
		t.Fatalf("got %d %v", ctx.Response.StatusCode(), got)
	}
	if len(ctx.Response.Header.Peek("Retry-After")) != 0 {
		t.Fatal("unexpected Retry-After")
	}
}

func TestOtherAcquireError(t *testing.T) {
	f := &fakeShedder{err: errors.New("boom")}
	onShed, called := false, false
	ctx := run(New(f, Config{OnShed: func(*fasthttp.RequestCtx, error) { onShed = true }})(
		func(*fasthttp.RequestCtx) { called = true }))
	if ctx.Response.StatusCode() != 503 || len(ctx.Response.Header.Peek("Retry-After")) != 0 || onShed || called {
		t.Fatalf("status=%d onShed=%v called=%v", ctx.Response.StatusCode(), onShed, called)
	}
}

func TestPriorityPropagation(t *testing.T) {
	f := &fakeShedder{}
	var inHandler shedx.Priority
	run(New(f, Config{Priority: HeaderPriority("X-Priority")})(func(ctx *fasthttp.RequestCtx) {
		inHandler = PriorityFrom(ctx)
	}), "X-Priority", "critical")
	if f.prio[0] != shedx.PriorityCritical || inHandler != shedx.PriorityCritical {
		t.Fatalf("shedder=%v handler=%v", f.prio[0], inHandler)
	}
}

func TestPriorityFromDefault(t *testing.T) {
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(&fasthttp.Request{}, nil, nil)
	if PriorityFrom(ctx) != shedx.PriorityNormal {
		t.Fatal("want normal")
	}
	f := &fakeShedder{}
	run(New(f)(status(200)))
	if f.prio[0] != shedx.PriorityNormal {
		t.Fatal("want normal")
	}
}

func TestHeaderPriority(t *testing.T) {
	tests := []struct {
		val  string
		want shedx.Priority
	}{
		{"critical", shedx.PriorityCritical}, {"HIGH", shedx.PriorityHigh}, {" low ", shedx.PriorityLow},
		{"normal", shedx.PriorityNormal}, {"bogus", shedx.PriorityNormal}, {"", shedx.PriorityNormal},
	}
	for _, tc := range tests {
		t.Run(tc.val, func(t *testing.T) {
			ctx := &fasthttp.RequestCtx{}
			ctx.Init(&fasthttp.Request{}, nil, nil)
			if tc.val != "" {
				ctx.Request.Header.Set("X-P", tc.val)
			}
			if got := HeaderPriority("X-P")(ctx); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestClassification(t *testing.T) {
	tests := []struct {
		code int
		want shedx.Outcome
	}{
		{200, shedx.Success}, {500, shedx.Dropped}, {429, shedx.Dropped}, {404, shedx.Success},
	}
	for _, tc := range tests {
		f := &fakeShedder{}
		run(New(f)(status(tc.code)))
		if len(f.outcomes) != 1 || f.outcomes[0] != tc.want {
			t.Errorf("%d: got %v want %v", tc.code, f.outcomes, tc.want)
		}
	}
}

func TestCustomClassify(t *testing.T) {
	f := &fakeShedder{}
	run(New(f, Config{Classify: func(int, error) shedx.Outcome { return shedx.Ignored }})(status(500)))
	if len(f.outcomes) != 1 || f.outcomes[0] != shedx.Ignored {
		t.Fatalf("got %v", f.outcomes)
	}
}

func TestPanic(t *testing.T) {
	f := &fakeShedder{}
	h := New(f)(func(*fasthttp.RequestCtx) { panic("boom") })
	func() {
		defer func() {
			if r := recover(); r != "boom" {
				t.Fatalf("recover=%v", r)
			}
		}()
		run(h)
	}()
	if len(f.outcomes) != 1 || f.outcomes[0] != shedx.Dropped {
		t.Fatalf("got %v", f.outcomes)
	}
}

func TestNilShedderPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	New(nil)
}

func TestIntegration(t *testing.T) {
	s := shedx.NewConcurrency(1)
	entered := make(chan struct{})
	release := make(chan struct{})
	h := New(s)(func(ctx *fasthttp.RequestCtx) {
		if string(ctx.Path()) == "/slow" {
			close(entered)
			<-release
		}
		ctx.SetStatusCode(200)
	})
	ln := fasthttputil.NewInmemoryListener()
	srv := &fasthttp.Server{Handler: h}
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Shutdown() }()
	client := &fasthttp.Client{Dial: func(string) (net.Conn, error) { return ln.Dial() }}

	first := make(chan int, 1)
	go func() {
		req, resp := fasthttp.AcquireRequest(), fasthttp.AcquireResponse()
		defer fasthttp.ReleaseRequest(req)
		defer fasthttp.ReleaseResponse(resp)
		req.SetRequestURI("http://x/slow")
		if err := client.Do(req, resp); err != nil {
			first <- -1
			return
		}
		first <- resp.StatusCode()
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first handler not entered")
	}

	req, resp := fasthttp.AcquireRequest(), fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI("http://x/fast")
	if err := client.Do(req, resp); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode() != 503 || len(resp.Header.Peek("Retry-After")) == 0 {
		t.Fatalf("second: %d", resp.StatusCode())
	}
	close(release)
	if got := <-first; got != 200 {
		t.Fatalf("first: %d", got)
	}
}
