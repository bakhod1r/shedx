package shedx

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type mwFake struct {
	mu       sync.Mutex
	err      error
	prio     Priority
	outcomes []Outcome
	acquires int
}

func (f *mwFake) Acquire(ctx context.Context) (Done, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acquires++
	f.prio = PriorityFrom(ctx)
	if f.err != nil {
		return nil, f.err
	}
	return func(o Outcome) {
		f.mu.Lock()
		f.outcomes = append(f.outcomes, o)
		f.mu.Unlock()
	}, nil
}

func (f *mwFake) Stats() Stats { return Stats{} }

func (f *mwFake) got() []Outcome {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Outcome(nil), f.outcomes...)
}

func mwServe(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec
}

func mwReq() *http.Request { return httptest.NewRequest("GET", "/", nil) }

func TestMiddlewarePassThrough(t *testing.T) {
	f := &mwFake{}
	h := Middleware(f)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("hi"))
	}))
	rec := mwServe(h, mwReq())
	if rec.Code != 200 || rec.Body.String() != "hi" {
		t.Fatalf("got %d %q", rec.Code, rec.Body.String())
	}
	if o := f.got(); len(o) != 1 || o[0] != Success {
		t.Fatalf("outcomes %v", o)
	}
}

func TestMiddlewareShed(t *testing.T) {
	f := &mwFake{err: ErrQueueFull}
	called := false
	h := Middleware(f)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	rec := mwServe(h, mwReq())
	if called {
		t.Fatal("next called")
	}
	if rec.Code != 503 || rec.Header().Get("Retry-After") != "1" || rec.Body.Len() == 0 {
		t.Fatalf("got %d %v %q", rec.Code, rec.Header(), rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct == "" {
		t.Fatal("no content type")
	}
}

func TestMiddlewareRetryAfter(t *testing.T) {
	tests := []struct {
		d    time.Duration
		want string
	}{
		{0, ""},
		{-time.Second, ""},
		{time.Millisecond, "1"},
		{time.Second, "1"},
		{1500 * time.Millisecond, "2"},
		{2 * time.Second, "2"},
		{90 * time.Second, "90"},
	}
	for _, tc := range tests {
		f := &mwFake{err: ErrLimitExceeded}
		h := Middleware(f, WithRetryAfter(tc.d))(http.NotFoundHandler())
		rec := mwServe(h, mwReq())
		if got := rec.Header().Get("Retry-After"); got != tc.want {
			t.Errorf("d=%v: Retry-After=%q want %q", tc.d, got, tc.want)
		}
		if _, ok := rec.Header()["Retry-After"]; ok != (tc.want != "") {
			t.Errorf("d=%v: header presence %v", tc.d, ok)
		}
	}
}

func TestMiddlewareCustomShedHandler(t *testing.T) {
	f := &mwFake{err: ErrEvicted}
	shed := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	})
	h := Middleware(f, WithShedHandler(shed))(http.NotFoundHandler())
	if rec := mwServe(h, mwReq()); rec.Code != 429 {
		t.Fatalf("code %d", rec.Code)
	}
	// nil handler keeps the default
	h = Middleware(f, WithShedHandler(nil), WithPriorityFunc(nil), WithClassifier(nil))(http.NotFoundHandler())
	if rec := mwServe(h, mwReq()); rec.Code != 503 {
		t.Fatalf("code %d", rec.Code)
	}
}

func TestMiddlewarePriorityFunc(t *testing.T) {
	f := &mwFake{}
	var seen Priority
	h := Middleware(f, WithPriorityFunc(func(*http.Request) Priority { return PriorityLow }))(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { seen = PriorityFrom(r.Context()) }))
	mwServe(h, mwReq())
	if f.prio != PriorityLow || seen != PriorityLow {
		t.Fatalf("shedder %v handler %v", f.prio, seen)
	}
}

func TestHeaderPriority(t *testing.T) {
	tests := []struct {
		val  string
		want Priority
	}{
		{"critical", PriorityCritical},
		{"CRITICAL", PriorityCritical},
		{"High", PriorityHigh},
		{"normal", PriorityNormal},
		{"low", PriorityLow},
		{"LoW", PriorityLow},
		{"", PriorityNormal},
		{"bogus", PriorityNormal},
	}
	fn := HeaderPriority("X-Priority")
	for _, tc := range tests {
		r := mwReq()
		if tc.val != "" {
			r.Header.Set("X-Priority", tc.val)
		}
		if got := fn(r); got != tc.want {
			t.Errorf("%q: got %v want %v", tc.val, got, tc.want)
		}
	}
}

func TestMiddlewareClassifier(t *testing.T) {
	tests := []struct {
		name   string
		handle func(http.ResponseWriter)
		want   Outcome
	}{
		{"200", func(w http.ResponseWriter) {}, Success},
		{"404", func(w http.ResponseWriter) { w.WriteHeader(404) }, Success},
		{"500", func(w http.ResponseWriter) { w.WriteHeader(500) }, Dropped},
		{"503", func(w http.ResponseWriter) { w.WriteHeader(503) }, Dropped},
		{"429", func(w http.ResponseWriter) { w.WriteHeader(429) }, Dropped},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := &mwFake{}
			h := Middleware(f)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { tc.handle(w) }))
			mwServe(h, mwReq())
			if o := f.got(); len(o) != 1 || o[0] != tc.want {
				t.Fatalf("outcomes %v want %v", o, tc.want)
			}
		})
	}
}

func TestMiddlewareClassifierIgnoredOnCancel(t *testing.T) {
	f := &mwFake{}
	ctx, cancel := context.WithCancel(context.Background())
	h := Middleware(f)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cancel()
		w.WriteHeader(500)
	}))
	mwServe(h, mwReq().WithContext(ctx))
	if o := f.got(); len(o) != 1 || o[0] != Ignored {
		t.Fatalf("outcomes %v", o)
	}
}

func TestMiddlewareCustomClassifier(t *testing.T) {
	f := &mwFake{}
	var gotStatus int
	var gotErr error
	h := Middleware(f, WithClassifier(func(status int, err error) Outcome {
		gotStatus, gotErr = status, err
		return Ignored
	}))(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(418) }))
	mwServe(h, mwReq())
	if gotStatus != 418 || gotErr != nil {
		t.Fatalf("status %d err %v", gotStatus, gotErr)
	}
	if o := f.got(); len(o) != 1 || o[0] != Ignored {
		t.Fatalf("outcomes %v", o)
	}
}

func TestMiddlewareStatusRecording(t *testing.T) {
	var status int
	cl := WithClassifier(func(s int, _ error) Outcome { status = s; return Success })
	run := func(fn func(http.ResponseWriter)) {
		status = 0
		h := Middleware(&mwFake{}, cl)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fn(w) }))
		mwServe(h, mwReq())
	}
	run(func(w http.ResponseWriter) {})
	if status != 200 {
		t.Errorf("default status %d", status)
	}
	run(func(w http.ResponseWriter) { w.Write([]byte("x")) })
	if status != 200 {
		t.Errorf("body status %d", status)
	}
	run(func(w http.ResponseWriter) { w.WriteHeader(103); w.WriteHeader(502) })
	if status != 502 {
		t.Errorf("1xx not ignored: %d", status)
	}
	run(func(w http.ResponseWriter) { w.WriteHeader(201); w.WriteHeader(500) })
	if status != 201 {
		t.Errorf("first WriteHeader must win: %d", status)
	}
	run(func(w http.ResponseWriter) { w.WriteHeader(404); w.Write([]byte("x")) })
	if status != 404 {
		t.Errorf("write after header: %d", status)
	}
}

func TestMiddlewarePanic(t *testing.T) {
	f := &mwFake{}
	h := Middleware(f)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	}))
	var rec any
	func() {
		defer func() { rec = recover() }()
		mwServe(h, mwReq())
	}()
	if rec != http.ErrAbortHandler {
		t.Fatalf("recovered %v", rec)
	}
	if o := f.got(); len(o) != 1 || o[0] != Dropped {
		t.Fatalf("outcomes %v", o)
	}
}

func TestMiddlewareCancelledContext(t *testing.T) {
	c := NewConcurrency(1)
	called := false
	h := Middleware(c)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	shedCalled := false
	h2 := Middleware(c, WithShedHandler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		shedCalled = true
	})))(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	for _, hh := range []http.Handler{h, h2} {
		rec := mwServe(hh, mwReq().WithContext(ctx))
		if rec.Code != 503 || rec.Header().Get("Retry-After") != "" {
			t.Fatalf("got %d %v", rec.Code, rec.Header())
		}
	}
	if called || shedCalled {
		t.Fatal("next or shed handler called")
	}
	if st := c.Stats(); st.InFlight != 0 {
		t.Fatalf("stats %+v", st)
	}
}

func TestMiddlewareDoneOnce(t *testing.T) {
	f := &mwFake{}
	h := Middleware(f)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		w.Write([]byte("x"))
	}))
	for range 3 {
		mwServe(h, mwReq())
	}
	if n := len(f.got()); n != 3 {
		t.Fatalf("Done calls %d want 3", n)
	}
}

func TestMiddlewareUnwrap(t *testing.T) {
	var flushErr error
	h := Middleware(&mwFake{})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("x"))
		flushErr = http.NewResponseController(w).Flush()
	}))
	rec := mwServe(h, mwReq())
	if flushErr != nil {
		t.Fatalf("flush: %v", flushErr)
	}
	if !rec.Flushed {
		t.Fatal("underlying writer not flushed")
	}
}

func TestMiddlewareNilShedderPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	Middleware(nil)
}

func TestMiddlewareConcurrencyIntegration(t *testing.T) {
	c := NewConcurrency(1)
	entered := make(chan struct{})
	release := make(chan struct{})
	h := Middleware(c)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-release
	}))
	first := make(chan *httptest.ResponseRecorder, 1)
	go func() { first <- mwServe(h, mwReq()) }()
	<-entered

	rec := mwServe(h, mwReq())
	if rec.Code != 503 || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("second request: %d %v", rec.Code, rec.Header())
	}
	close(release)
	if r := <-first; r.Code != 200 {
		t.Fatalf("first request: %d", r.Code)
	}
	if st := c.Stats(); st.InFlight != 0 || st.Admitted != 1 || st.Shed != 1 {
		t.Fatalf("stats %+v", st)
	}
	if !errors.Is(ErrLimitExceeded, ErrShed) {
		t.Fatal("sanity")
	}
}
