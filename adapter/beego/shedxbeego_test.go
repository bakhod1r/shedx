package shedxbeego

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/bakhod1r/shedx"

	"github.com/beego/beego/v2/server/web"
	beecontext "github.com/beego/beego/v2/server/web/context"
)

// fake is a Shedder that records outcomes and the priority it saw.
type fake struct {
	mu       sync.Mutex
	err      error
	outcomes []shedx.Outcome
	prio     shedx.Priority
	acquired int
}

func (f *fake) Acquire(ctx context.Context) (shedx.Done, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prio = shedx.PriorityFrom(ctx)
	if f.err != nil {
		return nil, f.err
	}
	f.acquired++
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

type env struct {
	h       http.Handler
	handled int
	prio    shedx.Priority
}

// newEnv builds a router with the filter and routes /ok, /500, /429, /panic.
// extra filters are inserted after the shedx filter.
func newEnv(t *testing.T, chain web.FilterChain, extra ...web.FilterChain) *env {
	t.Helper()
	e := &env{}
	r := web.NewControllerRegister()
	r.InsertFilterChain("/*", chain)
	for _, x := range extra {
		r.InsertFilterChain("/*", x)
	}
	handler := func(status int) web.HandleFunc {
		return func(ctx *beecontext.Context) {
			e.handled++
			e.prio = shedx.PriorityFrom(ctx.Request.Context())
			if status != 0 {
				ctx.Output.SetStatus(status)
			}
			_ = ctx.Output.Body([]byte("body"))
		}
	}
	r.Get("/ok", handler(0))
	r.Get("/500", handler(500))
	r.Get("/429", handler(429))
	r.Get("/panic", func(*beecontext.Context) { panic("boom") })
	r.Init()
	e.h = r
	return e
}

func do(h http.Handler, path string, hdr ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	return doReq(h, req)
}

func doReq(h http.Handler, req *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func TestPassThrough(t *testing.T) {
	f := &fake{}
	e := newEnv(t, New(f))
	w := do(e.h, "/ok")
	if w.Code != 200 || w.Body.String() != "body" || e.handled != 1 {
		t.Fatalf("code=%d body=%q handled=%d", w.Code, w.Body.String(), e.handled)
	}
	if got := f.got(); len(got) != 1 || got[0] != shedx.Success {
		t.Fatalf("outcomes=%v", got)
	}
}

func TestShed(t *testing.T) {
	f := &fake{err: shedx.ErrLimitExceeded}
	e := newEnv(t, New(f))
	w := do(e.h, "/ok")
	if w.Code != 503 || w.Header().Get("Retry-After") != "1" || e.handled != 0 {
		t.Fatalf("code=%d ra=%q handled=%d", w.Code, w.Header().Get("Retry-After"), e.handled)
	}
	if w.Body.Len() == 0 {
		t.Fatal("empty body")
	}
	if len(f.got()) != 0 {
		t.Fatal("Done must not exist for shed")
	}
}

func TestRetryAfter(t *testing.T) {
	tests := []struct {
		name string
		d    time.Duration
		want string
	}{
		{"zero is 1s", 0, "1"},
		{"negative omits", -time.Second, ""},
		{"rounds up", 1500 * time.Millisecond, "2"},
		{"tiny rounds to 1", time.Millisecond, "1"},
		{"exact", 5 * time.Second, "5"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, New(&fake{err: shedx.ErrQueueFull}, Config{RetryAfter: tc.d}))
			w := do(e.h, "/ok")
			if w.Code != 503 {
				t.Fatalf("code=%d", w.Code)
			}
			vals := w.Header().Values("Retry-After")
			if tc.want == "" {
				if len(vals) != 0 {
					t.Fatalf("Retry-After=%v", vals)
				}
				return
			}
			if len(vals) != 1 || vals[0] != tc.want {
				t.Fatalf("Retry-After=%v want %s", vals, tc.want)
			}
		})
	}
}

func TestCustomOnShed(t *testing.T) {
	var gotErr error
	cfg := Config{OnShed: func(ctx *beecontext.Context, err error) {
		gotErr = err
		ctx.ResponseWriter.WriteHeader(429)
		_, _ = ctx.ResponseWriter.Write([]byte("slow down"))
	}}
	e := newEnv(t, New(&fake{err: shedx.ErrEvicted}, cfg))
	w := do(e.h, "/ok")
	if w.Code != 429 || w.Body.String() != "slow down" || e.handled != 0 {
		t.Fatalf("code=%d body=%q", w.Code, w.Body.String())
	}
	if !errors.Is(gotErr, shedx.ErrShed) {
		t.Fatalf("err=%v", gotErr)
	}
}

func TestPriorityReachesShedderAndHandler(t *testing.T) {
	f := &fake{}
	e := newEnv(t, New(f, Config{Priority: HeaderPriority("X-Priority")}))
	do(e.h, "/ok", "X-Priority", "critical")
	if f.prio != shedx.PriorityCritical || e.prio != shedx.PriorityCritical {
		t.Fatalf("shedder=%v handler=%v", f.prio, e.prio)
	}
}

func TestDefaultPriorityNormal(t *testing.T) {
	f := &fake{}
	e := newEnv(t, New(f))
	do(e.h, "/ok")
	if f.prio != shedx.PriorityNormal || e.prio != shedx.PriorityNormal {
		t.Fatalf("shedder=%v handler=%v", f.prio, e.prio)
	}
}

func TestHeaderPriority(t *testing.T) {
	tests := []struct {
		val  string
		want shedx.Priority
	}{
		{"critical", shedx.PriorityCritical},
		{"HIGH", shedx.PriorityHigh},
		{" low ", shedx.PriorityLow},
		{"normal", shedx.PriorityNormal},
		{"bogus", shedx.PriorityNormal},
		{"", shedx.PriorityNormal},
	}
	fn := HeaderPriority("X-P")
	for _, tc := range tests {
		t.Run(tc.val, func(t *testing.T) {
			ctx := beecontext.NewContext()
			ctx.Request = httptest.NewRequest(http.MethodGet, "/", nil)
			if tc.val != "" {
				ctx.Request.Header.Set("X-P", tc.val)
			}
			if got := fn(ctx); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestOutcomeClassification(t *testing.T) {
	tests := []struct {
		path string
		want shedx.Outcome
	}{
		{"/ok", shedx.Success},
		{"/500", shedx.Dropped},
		{"/429", shedx.Dropped},
	}
	for _, tc := range tests {
		t.Run(tc.path, func(t *testing.T) {
			f := &fake{}
			e := newEnv(t, New(f))
			do(e.h, tc.path)
			if got := f.got(); len(got) != 1 || got[0] != tc.want {
				t.Fatalf("outcomes=%v want %v", got, tc.want)
			}
		})
	}
}

func TestCancelledDuringRequestIgnored(t *testing.T) {
	f := &fake{}
	ctx, cancel := context.WithCancel(context.Background())
	// Cancel after admission, from inside a later filter.
	cancelFilter := func(next web.FilterFunc) web.FilterFunc {
		return func(c *beecontext.Context) { cancel(); next(c) }
	}
	e := newEnv(t, New(f), cancelFilter)
	req := httptest.NewRequest(http.MethodGet, "/ok", nil).WithContext(ctx)
	doReq(e.h, req)
	if got := f.got(); len(got) != 1 || got[0] != shedx.Ignored {
		t.Fatalf("outcomes=%v", got)
	}
}

func TestCustomClassify(t *testing.T) {
	f := &fake{}
	var seen int
	e := newEnv(t, New(f, Config{Classify: func(status int, err error) shedx.Outcome {
		seen = status
		return shedx.Ignored
	}}))
	do(e.h, "/500")
	if seen != 500 {
		t.Fatalf("status=%d", seen)
	}
	if got := f.got(); len(got) != 1 || got[0] != shedx.Ignored {
		t.Fatalf("outcomes=%v", got)
	}
}

// Beego's RecoverPanic runs inside the chain, so a controller panic is
// recovered before the filter returns: the filter sees a normal return with
// status 500 and the default classifier maps it to Dropped.
func TestControllerPanicRecoveredByBeego(t *testing.T) {
	f := &fake{}
	e := newEnv(t, New(f))
	w := do(e.h, "/panic")
	if w.Code != 500 {
		t.Fatalf("code=%d", w.Code)
	}
	if got := f.got(); len(got) != 1 || got[0] != shedx.Dropped {
		t.Fatalf("outcomes=%v", got)
	}
}

// A panic in a later filter is outside Beego's recovery, so it reaches the
// deferred check: Done(Dropped) once, panic propagates unchanged.
func TestFilterPanicPropagates(t *testing.T) {
	f := &fake{}
	boom := func(web.FilterFunc) web.FilterFunc {
		return func(*beecontext.Context) { panic("filter boom") }
	}
	e := newEnv(t, New(f), boom)
	func() {
		defer func() {
			if r := recover(); r != "filter boom" {
				t.Fatalf("recovered %v", r)
			}
		}()
		do(e.h, "/ok")
	}()
	if got := f.got(); len(got) != 1 || got[0] != shedx.Dropped {
		t.Fatalf("outcomes=%v", got)
	}
}

func TestCancelledBeforeAdmission(t *testing.T) {
	f := &fake{err: context.Canceled}
	shedCalled := false
	e := newEnv(t, New(f, Config{OnShed: func(*beecontext.Context, error) { shedCalled = true }}))
	w := do(e.h, "/ok")
	if w.Code != 503 || w.Header().Get("Retry-After") != "" || shedCalled || e.handled != 0 {
		t.Fatalf("code=%d ra=%q shed=%v handled=%d", w.Code, w.Header().Get("Retry-After"), shedCalled, e.handled)
	}
}

func TestNilShedderPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	New(nil)
}

func TestIntegrationConcurrency(t *testing.T) {
	s := shedx.NewConcurrency(1)
	entered := make(chan struct{})
	release := make(chan struct{})
	r := web.NewControllerRegister()
	r.InsertFilterChain("/*", New(s))
	r.Get("/slow", func(ctx *beecontext.Context) {
		close(entered)
		<-release
		_ = ctx.Output.Body([]byte("done"))
	})
	r.Init()

	first := make(chan *httptest.ResponseRecorder, 1)
	go func() { first <- do(r, "/slow") }()
	<-entered

	w := do(r, "/slow")
	if w.Code != 503 || w.Header().Get("Retry-After") == "" {
		t.Fatalf("second: code=%d", w.Code)
	}
	close(release)
	if w1 := <-first; w1.Code != 200 {
		t.Fatalf("first: code=%d", w1.Code)
	}
}
