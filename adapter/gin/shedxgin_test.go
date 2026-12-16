package shedxgin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/bakhod1r/shedx"
	"github.com/gin-gonic/gin"
)

func init() { gin.SetMode(gin.TestMode) }

type fake struct {
	mu       sync.Mutex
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
	return func(o shedx.Outcome) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.outcomes = append(f.outcomes, o)
	}, nil
}
func (f *fake) Stats() shedx.Stats { return shedx.Stats{} }

func (f *fake) got() []shedx.Outcome {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]shedx.Outcome(nil), f.outcomes...)
}

func serve(mw gin.HandlerFunc, h gin.HandlerFunc, req *http.Request, extra ...gin.HandlerFunc) *httptest.ResponseRecorder {
	r := gin.New()
	r.Use(extra...)
	r.Use(mw)
	r.GET("/", h)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func get() *http.Request { return httptest.NewRequest(http.MethodGet, "/", nil) }

func ok(c *gin.Context) { c.String(200, "ok") }

func TestPassThrough(t *testing.T) {
	f := &fake{}
	w := serve(New(f), ok, get())
	if w.Code != 200 || w.Body.String() != "ok" {
		t.Fatalf("got %d %q", w.Code, w.Body.String())
	}
	if o := f.got(); len(o) != 1 || o[0] != shedx.Success {
		t.Fatalf("outcomes %v", o)
	}
}

func TestShed(t *testing.T) {
	f := &fake{err: shedx.ErrQueueFull}
	ran := false
	w := serve(New(f), func(c *gin.Context) { ran = true }, get())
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
	cases := []struct {
		d    time.Duration
		want string
	}{
		{0, "1"}, {-time.Second, ""}, {1500 * time.Millisecond, "2"},
		{time.Millisecond, "1"}, {5 * time.Second, "5"},
	}
	for _, tc := range cases {
		f := &fake{err: shedx.ErrLimitExceeded}
		w := serve(New(f, Config{RetryAfter: tc.d}), ok, get())
		_, present := w.Header()["Retry-After"]
		if got := w.Header().Get("Retry-After"); got != tc.want || present != (tc.want != "") {
			t.Errorf("%v: got %q present=%v want %q", tc.d, got, present, tc.want)
		}
	}
}

func TestCustomOnShed(t *testing.T) {
	f := &fake{err: shedx.ErrEvicted}
	var seen error
	ran := false
	w := serve(New(f, Config{OnShed: func(c *gin.Context, err error) {
		seen = err
		c.String(429, "slow down")
	}}), func(c *gin.Context) { ran = true }, get())
	if w.Code != 429 || w.Body.String() != "slow down" || seen != shedx.ErrEvicted || ran {
		t.Fatalf("got %d %q %v %v", w.Code, w.Body.String(), seen, ran)
	}
	if w.Header().Get("Retry-After") != "" {
		t.Fatal("unexpected Retry-After")
	}
}

func TestPriorityReaches(t *testing.T) {
	f := &fake{}
	var inHandler shedx.Priority
	req := get()
	req.Header.Set("X-Priority", "low")
	serve(New(f, Config{Priority: HeaderPriority("X-Priority")}), func(c *gin.Context) {
		inHandler = shedx.PriorityFrom(c.Request.Context())
	}, req)
	if f.prio != shedx.PriorityLow || inHandler != shedx.PriorityLow {
		t.Fatalf("shedder %v handler %v", f.prio, inHandler)
	}
}

func TestHeaderPriority(t *testing.T) {
	cases := []struct {
		v    string
		want shedx.Priority
	}{
		{"critical", shedx.PriorityCritical}, {"HIGH", shedx.PriorityHigh},
		{" Low ", shedx.PriorityLow}, {"normal", shedx.PriorityNormal},
		{"bogus", shedx.PriorityNormal}, {"", shedx.PriorityNormal},
	}
	for _, tc := range cases {
		t.Run(tc.v, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = get()
			if tc.v != "" {
				c.Request.Header.Set("X-P", tc.v)
			}
			if got := HeaderPriority("X-P")(c); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestClassification(t *testing.T) {
	cases := []struct {
		name   string
		status int
		want   shedx.Outcome
	}{
		{"200", 200, shedx.Success}, {"500", 500, shedx.Dropped}, {"429", 429, shedx.Dropped},
		{"404", 404, shedx.Success},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &fake{}
			serve(New(f), func(c *gin.Context) { c.Status(tc.status) }, get())
			if o := f.got(); len(o) != 1 || o[0] != tc.want {
				t.Fatalf("outcomes %v want %v", o, tc.want)
			}
		})
	}
	t.Run("cancelled", func(t *testing.T) {
		f := &fake{}
		ctx, cancel := context.WithCancel(context.Background())
		serve(New(f), func(c *gin.Context) { cancel(); c.Status(200) },
			get().WithContext(ctx))
		if o := f.got(); len(o) != 1 || o[0] != shedx.Ignored {
			t.Fatalf("outcomes %v", o)
		}
	})
}

func TestCustomClassify(t *testing.T) {
	f := &fake{}
	var gs int
	var ge error
	serve(New(f, Config{Classify: func(status int, err error) shedx.Outcome {
		gs, ge = status, err
		return shedx.Ignored
	}}), ok, get())
	if gs != 200 || ge != nil {
		t.Fatalf("got %d %v", gs, ge)
	}
	if o := f.got(); len(o) != 1 || o[0] != shedx.Ignored {
		t.Fatalf("outcomes %v", o)
	}
}

func TestPanic(t *testing.T) {
	f := &fake{}
	w := serve(New(f), func(c *gin.Context) { panic("boom") }, get(), gin.Recovery())
	if w.Code != 500 {
		t.Fatalf("code %d", w.Code)
	}
	if o := f.got(); len(o) != 1 || o[0] != shedx.Dropped {
		t.Fatalf("outcomes %v", o)
	}
}

func TestCancelledBeforeAdmission(t *testing.T) {
	s := shedx.NewConcurrency(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	w := serve(New(s, Config{OnShed: func(*gin.Context, error) { called = true }}),
		func(c *gin.Context) { t.Error("handler ran") }, get().WithContext(ctx))
	_ = w
	f := &fake{err: context.Canceled}
	ran := false
	w = serve(New(f, Config{OnShed: func(*gin.Context, error) { called = true }}),
		func(c *gin.Context) { ran = true }, get().WithContext(ctx))
	if w.Code != 503 || w.Header().Get("Retry-After") != "" || called || ran {
		t.Fatalf("got %d %v called=%v ran=%v", w.Code, w.Header(), called, ran)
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

func TestIntegrationConcurrency(t *testing.T) {
	s := shedx.NewConcurrency(1)
	entered := make(chan struct{})
	release := make(chan struct{})
	r := gin.New()
	r.Use(New(s))
	r.GET("/", func(c *gin.Context) {
		close(entered)
		<-release
		c.String(200, "ok")
	})
	first := httptest.NewRecorder()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		r.ServeHTTP(first, get())
	}()
	<-entered
	second := httptest.NewRecorder()
	r.ServeHTTP(second, get())
	close(release)
	wg.Wait()
	if second.Code != 503 || second.Header().Get("Retry-After") != "1" {
		t.Fatalf("second: %d %v", second.Code, second.Header())
	}
	if first.Code != 200 {
		t.Fatalf("first: %d", first.Code)
	}
}
