package shedxiris

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/bakhod1r/shedx"
	"github.com/kataras/iris/v12"
	irisrecover "github.com/kataras/iris/v12/middleware/recover"
)

type fake struct {
	mu       sync.Mutex
	shed     bool
	err      error
	prio     shedx.Priority
	outcomes []shedx.Outcome
}

func (f *fake) Acquire(ctx context.Context) (shedx.Done, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prio = shedx.PriorityFrom(ctx)
	if f.err != nil {
		return nil, f.err
	}
	if f.shed {
		return nil, shedx.ErrShed
	}
	return func(o shedx.Outcome) {
		f.mu.Lock()
		f.outcomes = append(f.outcomes, o)
		f.mu.Unlock()
	}, nil
}
func (f *fake) Stats() shedx.Stats { return shedx.Stats{} }

func (f *fake) got() []shedx.Outcome {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]shedx.Outcome(nil), f.outcomes...)
}

func serve(t *testing.T, mw iris.Handler, h iris.Handler, req *http.Request, pre ...iris.Handler) *httptest.ResponseRecorder {
	t.Helper()
	app := iris.New()
	app.Use(pre...)
	app.Use(mw)
	app.Get("/", h)
	if err := app.Build(); err != nil {
		t.Fatal(err)
	}
	if req == nil {
		req = httptest.NewRequest("GET", "/", nil)
	}
	w := httptest.NewRecorder()
	app.ServeHTTP(w, req)
	return w
}

func ok(ctx iris.Context) { _, _ = ctx.WriteString("ok") }

func TestPassThrough(t *testing.T) {
	f := &fake{}
	w := serve(t, New(f), ok, nil)
	if w.Code != 200 || w.Body.String() != "ok" {
		t.Fatalf("got %d %q", w.Code, w.Body.String())
	}
	if o := f.got(); len(o) != 1 || o[0] != shedx.Success {
		t.Fatalf("outcomes %v", o)
	}
}

func TestShed(t *testing.T) {
	f := &fake{shed: true}
	ran := false
	w := serve(t, New(f), func(iris.Context) { ran = true }, nil)
	if w.Code != 503 || w.Header().Get("Retry-After") != "1" || w.Body.Len() == 0 {
		t.Fatalf("got %d %v %q", w.Code, w.Header(), w.Body.String())
	}
	if ran {
		t.Fatal("handler ran")
	}
	if len(f.got()) != 0 {
		t.Fatal("done called")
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
		f := &fake{shed: true}
		w := serve(t, New(f, Config{RetryAfter: tc.d}), ok, nil)
		_, has := w.Header()["Retry-After"]
		if got := w.Header().Get("Retry-After"); got != tc.want || has != (tc.want != "") {
			t.Errorf("%v: got %q", tc.d, got)
		}
	}
}

func TestCustomOnShed(t *testing.T) {
	f := &fake{shed: true}
	var gotErr error
	ran := false
	cfg := Config{OnShed: func(ctx iris.Context, err error) {
		gotErr = err
		ctx.StatusCode(429)
		_, _ = ctx.WriteString("slow down")
	}}
	w := serve(t, New(f, cfg), func(iris.Context) { ran = true }, nil)
	if w.Code != 429 || w.Body.String() != "slow down" || ran {
		t.Fatalf("got %d %q ran=%v", w.Code, w.Body.String(), ran)
	}
	if gotErr == nil || gotErr.Error() != shedx.ErrShed.Error() {
		t.Fatalf("err %v", gotErr)
	}
	if w.Header().Get("Retry-After") != "" {
		t.Fatal("unexpected Retry-After")
	}
}

func TestPriority(t *testing.T) {
	f := &fake{}
	var seen shedx.Priority
	cfg := Config{Priority: func(iris.Context) shedx.Priority { return shedx.PriorityLow }}
	serve(t, New(f, cfg), func(ctx iris.Context) {
		seen = shedx.PriorityFrom(ctx.Request().Context())
	}, nil)
	if f.prio != shedx.PriorityLow || seen != shedx.PriorityLow {
		t.Fatalf("shedder %v handler %v", f.prio, seen)
	}
}

func TestHeaderPriority(t *testing.T) {
	tests := map[string]shedx.Priority{
		"critical": shedx.PriorityCritical, "HIGH": shedx.PriorityHigh, " low ": shedx.PriorityLow,
		"normal": shedx.PriorityNormal, "bogus": shedx.PriorityNormal, "": shedx.PriorityNormal,
	}
	for v, want := range tests {
		f := &fake{}
		req := httptest.NewRequest("GET", "/", nil)
		if v != "" {
			req.Header.Set("X-Prio", v)
		}
		serve(t, New(f, Config{Priority: HeaderPriority("X-Prio")}), ok, req)
		if f.prio != want {
			t.Errorf("%q: got %v want %v", v, f.prio, want)
		}
	}
}

func TestClassification(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   shedx.Outcome
	}{{200, shedx.Success}, {500, shedx.Dropped}, {429, shedx.Dropped}, {404, shedx.Success}} {
		f := &fake{}
		serve(t, New(f), func(ctx iris.Context) { ctx.StatusCode(tc.status) }, nil)
		if o := f.got(); len(o) != 1 || o[0] != tc.want {
			t.Errorf("%d: %v", tc.status, o)
		}
	}
}

func TestClassifyCancelledDuringRequest(t *testing.T) {
	f := &fake{}
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest("GET", "/", nil).WithContext(ctx)
	serve(t, New(f), func(iris.Context) { cancel() }, req)
	if o := f.got(); len(o) != 1 || o[0] != shedx.Ignored {
		t.Fatalf("%v", o)
	}
}

func TestCustomClassify(t *testing.T) {
	f := &fake{}
	cfg := Config{Classify: func(int, error) shedx.Outcome { return shedx.Ignored }}
	serve(t, New(f, cfg), func(ctx iris.Context) { ctx.StatusCode(500) }, nil)
	if o := f.got(); len(o) != 1 || o[0] != shedx.Ignored {
		t.Fatalf("%v", o)
	}
}

func TestPanic(t *testing.T) {
	f := &fake{}
	w := serve(t, New(f), func(iris.Context) { panic("boom") }, nil, irisrecover.New())
	if w.Code != 500 {
		t.Fatalf("code %d", w.Code)
	}
	if o := f.got(); len(o) != 1 || o[0] != shedx.Dropped {
		t.Fatalf("%v", o)
	}
}

func TestCancelledBeforeAdmission(t *testing.T) {
	f := &fake{err: context.Canceled}
	called := false
	ran := false
	cfg := Config{OnShed: func(iris.Context, error) { called = true }}
	w := serve(t, New(f, cfg), func(iris.Context) { ran = true }, nil)
	if w.Code != 503 || w.Header().Get("Retry-After") != "" || called || ran {
		t.Fatalf("code %d ra %q called %v ran %v", w.Code, w.Header().Get("Retry-After"), called, ran)
	}
	// real shedder with a cancelled context
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest("GET", "/", nil).WithContext(ctx)
	w = serve(t, New(shedx.NewConcurrency(1)), ok, req)
	if w.Code != 503 || w.Header().Get("Retry-After") != "" {
		t.Fatalf("code %d", w.Code)
	}
}

func TestNilShedder(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	New(nil)
}

func TestIntegrationConcurrency(t *testing.T) {
	s := shedx.NewConcurrency(1)
	entered := make(chan struct{})
	release := make(chan struct{})
	app := iris.New()
	app.Use(New(s))
	app.Get("/", func(ctx iris.Context) {
		close(entered)
		<-release
		_, _ = ctx.WriteString("ok")
	})
	if err := app.Build(); err != nil {
		t.Fatal(err)
	}
	first := httptest.NewRecorder()
	fin := make(chan struct{})
	go func() {
		app.ServeHTTP(first, httptest.NewRequest("GET", "/", nil))
		close(fin)
	}()
	<-entered
	second := httptest.NewRecorder()
	app.ServeHTTP(second, httptest.NewRequest("GET", "/", nil))
	if second.Code != 503 || second.Header().Get("Retry-After") == "" {
		t.Fatalf("second: %d", second.Code)
	}
	close(release)
	<-fin
	if first.Code != 200 {
		t.Fatalf("first: %d", first.Code)
	}
}
