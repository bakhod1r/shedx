package shedxecho

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/bakhod1r/shedx"
	"github.com/labstack/echo/v5"
)

type fakeShedder struct {
	mu       sync.Mutex
	err      error
	outcomes []shedx.Outcome
	prios    []shedx.Priority
	acquired int
}

func (f *fakeShedder) Acquire(ctx context.Context) (shedx.Done, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acquired++
	f.prios = append(f.prios, shedx.PriorityFrom(ctx))
	if f.err != nil {
		return nil, f.err
	}
	return func(o shedx.Outcome) {
		f.mu.Lock()
		f.outcomes = append(f.outcomes, o)
		f.mu.Unlock()
	}, nil
}

func (f *fakeShedder) Stats() shedx.Stats { return shedx.Stats{} }

func run(s shedx.Shedder, cfg Config, h echo.HandlerFunc, req *http.Request) *httptest.ResponseRecorder {
	e := echo.New()
	e.Use(New(s, cfg))
	e.GET("/", h)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

func get() *http.Request { return httptest.NewRequest(http.MethodGet, "/", nil) }

func ok(c *echo.Context) error { return c.String(http.StatusOK, "ok") }

func TestPassThrough(t *testing.T) {
	f := &fakeShedder{}
	rec := run(f, Config{}, ok, get())
	if rec.Code != 200 || rec.Body.String() != "ok" {
		t.Fatalf("got %d %q", rec.Code, rec.Body.String())
	}
	if len(f.outcomes) != 1 || f.outcomes[0] != shedx.Success {
		t.Fatalf("outcomes %v", f.outcomes)
	}
}

func TestShed(t *testing.T) {
	for _, tc := range []struct {
		name string
		ra   time.Duration
		want string
	}{
		{"zero", 0, "1"},
		{"negative", -time.Second, ""},
		{"round up", 1500 * time.Millisecond, "2"},
		{"tiny", time.Millisecond, "1"},
		{"exact", 5 * time.Second, "5"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeShedder{err: shedx.ErrLimitExceeded}
			called := false
			rec := run(f, Config{RetryAfter: tc.ra}, func(c *echo.Context) error {
				called = true
				return nil
			}, get())
			if rec.Code != 503 || called {
				t.Fatalf("code %d called %v", rec.Code, called)
			}
			if got := rec.Header().Get("Retry-After"); got != tc.want {
				t.Fatalf("Retry-After %q want %q", got, tc.want)
			}
			if rec.Body.Len() == 0 {
				t.Fatal("empty body")
			}
			if len(f.outcomes) != 0 {
				t.Fatal("Done called")
			}
		})
	}
}

func TestCustomOnShed(t *testing.T) {
	f := &fakeShedder{err: shedx.ErrQueueFull}
	var got error
	rec := run(f, Config{OnShed: func(c *echo.Context, err error) error {
		got = err
		return c.String(http.StatusTooManyRequests, "slow down")
	}}, ok, get())
	if rec.Code != 429 || rec.Body.String() != "slow down" || !errors.Is(got, shedx.ErrShed) {
		t.Fatalf("%d %q %v", rec.Code, rec.Body.String(), got)
	}
}

func TestPriority(t *testing.T) {
	f := &fakeShedder{}
	var seen shedx.Priority
	run(f, Config{Priority: func(*echo.Context) shedx.Priority { return shedx.PriorityHigh }},
		func(c *echo.Context) error {
			seen = shedx.PriorityFrom(c.Request().Context())
			return c.NoContent(200)
		}, get())
	if f.prios[0] != shedx.PriorityHigh || seen != shedx.PriorityHigh {
		t.Fatalf("shedder %v handler %v", f.prios[0], seen)
	}
}

func TestHeaderPriority(t *testing.T) {
	for _, tc := range []struct {
		val  string
		want shedx.Priority
	}{
		{"critical", shedx.PriorityCritical},
		{"HIGH", shedx.PriorityHigh},
		{" low ", shedx.PriorityLow},
		{"normal", shedx.PriorityNormal},
		{"bogus", shedx.PriorityNormal},
		{"", shedx.PriorityNormal},
	} {
		req := get()
		if tc.val != "" {
			req.Header.Set("X-Priority", tc.val)
		}
		c := echo.NewContext(req, httptest.NewRecorder())
		if got := HeaderPriority("X-Priority")(c); got != tc.want {
			t.Errorf("%q: got %v want %v", tc.val, got, tc.want)
		}
	}
}

func TestClassification(t *testing.T) {
	for _, tc := range []struct {
		name   string
		h      echo.HandlerFunc
		cancel bool
		want   shedx.Outcome
	}{
		{"200", ok, false, shedx.Success},
		{"nothing written", func(c *echo.Context) error { return nil }, false, shedx.Success},
		{"writes 500", func(c *echo.Context) error { return c.String(500, "x") }, false, shedx.Dropped},
		{"HTTPError 503", func(c *echo.Context) error { return echo.NewHTTPError(503, "x") }, false, shedx.Dropped},
		{"HTTPError 429", func(c *echo.Context) error { return echo.NewHTTPError(429, "x") }, false, shedx.Dropped},
		{"HTTPError 400", func(c *echo.Context) error { return echo.NewHTTPError(400, "x") }, false, shedx.Success},
		{"plain error", func(c *echo.Context) error { return errors.New("boom") }, false, shedx.Dropped},
		{"cancelled", ok, true, shedx.Ignored},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeShedder{}
			req := get()
			h := tc.h
			if tc.cancel {
				ctx, cancel := context.WithCancel(req.Context())
				req = req.WithContext(ctx)
				h = func(c *echo.Context) error { cancel(); return ok(c) }
			}
			run(f, Config{}, h, req)
			if len(f.outcomes) != 1 || f.outcomes[0] != tc.want {
				t.Fatalf("outcomes %v want %v", f.outcomes, tc.want)
			}
		})
	}
}

func TestReturnedErrorUnchanged(t *testing.T) {
	f := &fakeShedder{}
	want := errors.New("boom")
	c := echo.NewContext(get(), httptest.NewRecorder())
	got := New(f)(func(*echo.Context) error { return want })(c)
	if got != want {
		t.Fatalf("got %v", got)
	}
}

func TestCustomClassify(t *testing.T) {
	f := &fakeShedder{}
	var st int
	run(f, Config{Classify: func(status int, err error) shedx.Outcome {
		st = status
		return shedx.Ignored
	}}, func(c *echo.Context) error { return c.String(418, "t") }, get())
	if st != 418 || f.outcomes[0] != shedx.Ignored {
		t.Fatalf("status %d outcomes %v", st, f.outcomes)
	}
}

func TestPanic(t *testing.T) {
	f := &fakeShedder{}
	c := echo.NewContext(get(), httptest.NewRecorder())
	defer func() {
		if r := recover(); r != "kaboom" {
			t.Fatalf("recover %v", r)
		}
		if len(f.outcomes) != 1 || f.outcomes[0] != shedx.Dropped {
			t.Fatalf("outcomes %v", f.outcomes)
		}
	}()
	_ = New(f)(func(*echo.Context) error { panic("kaboom") })(c)
	t.Fatal("no panic")
}

func TestCancelledBeforeAdmission(t *testing.T) {
	s := shedx.NewConcurrency(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called, shed := false, false
	rec := run(s, Config{OnShed: func(c *echo.Context, err error) error {
		shed = true
		return nil
	}}, func(c *echo.Context) error { called = true; return nil }, get().WithContext(ctx))
	if rec.Code != 503 || rec.Header().Get("Retry-After") != "" || called || shed {
		t.Fatalf("code %d ra %q called %v shed %v", rec.Code, rec.Header().Get("Retry-After"), called, shed)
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
	entered, release := make(chan struct{}), make(chan struct{})
	e := echo.New()
	e.Use(New(s))
	e.GET("/", func(c *echo.Context) error {
		close(entered)
		<-release
		return c.String(200, "ok")
	})
	first := make(chan int)
	go func() {
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, get())
		first <- rec.Code
	}()
	<-entered
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, get())
	if rec.Code != 503 || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("second: %d %q", rec.Code, rec.Header().Get("Retry-After"))
	}
	close(release)
	if code := <-first; code != 200 {
		t.Fatalf("first: %d", code)
	}
}
