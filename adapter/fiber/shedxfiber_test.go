package shedxfiber_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/bakhod1r/shedx"
	shedxfiber "github.com/bakhod1r/shedx/adapter/fiber"
	"github.com/gofiber/fiber/v3"
	frecover "github.com/gofiber/fiber/v3/middleware/recover"
)

// fake is a Shedder that records priority and outcomes.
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

func do(t *testing.T, app *fiber.App, req *http.Request) *http.Response {
	t.Helper()
	resp, err := app.Test(req, fiber.TestConfig{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("app.Test: %v", err)
	}
	return resp
}

func get(t *testing.T, app *fiber.App) *http.Response {
	t.Helper()
	return do(t, app, httptest.NewRequest(http.MethodGet, "/", nil))
}

func newApp(mw fiber.Handler, h fiber.Handler) *fiber.App {
	app := fiber.New()
	app.Use(mw)
	app.Get("/", h)
	return app
}

func ok(c fiber.Ctx) error { return c.SendString("ok") }

func TestPassThrough(t *testing.T) {
	f := &fake{}
	resp := get(t, newApp(shedxfiber.New(f), ok))
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || string(body) != "ok" {
		t.Fatalf("got %d %q", resp.StatusCode, body)
	}
	if o := f.got(); len(o) != 1 || o[0] != shedx.Success {
		t.Fatalf("outcomes %v", o)
	}
}

func TestShed(t *testing.T) {
	f := &fake{err: shedx.ErrShed}
	ran := false
	resp := get(t, newApp(shedxfiber.New(f), func(c fiber.Ctx) error { ran = true; return nil }))
	if resp.StatusCode != 503 || resp.Header.Get("Retry-After") != "1" {
		t.Fatalf("got %d RA=%q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	if body, _ := io.ReadAll(resp.Body); len(body) == 0 {
		t.Fatal("empty body")
	}
	if ran {
		t.Fatal("handler ran")
	}
}

func TestRetryAfter(t *testing.T) {
	tests := []struct {
		name string
		d    time.Duration
		want string
	}{
		{"zero", 0, "1"},
		{"negative", -time.Second, ""},
		{"round up", 1500 * time.Millisecond, "2"},
		{"sub second", time.Millisecond, "1"},
		{"exact", 5 * time.Second, "5"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := &fake{err: shedx.ErrShed}
			resp := get(t, newApp(shedxfiber.New(f, shedxfiber.Config{RetryAfter: tc.d}), ok))
			if resp.StatusCode != 503 {
				t.Fatalf("status %d", resp.StatusCode)
			}
			if got := resp.Header.Get("Retry-After"); got != tc.want {
				t.Fatalf("Retry-After %q want %q", got, tc.want)
			}
		})
	}
}

func TestCustomOnShed(t *testing.T) {
	f := &fake{err: shedx.ErrShed}
	var gotErr error
	cfg := shedxfiber.Config{OnShed: func(c fiber.Ctx, err error) error {
		gotErr = err
		return c.Status(429).SendString("slow down")
	}}
	resp := get(t, newApp(shedxfiber.New(f, cfg), ok))
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 429 || string(body) != "slow down" || resp.Header.Get("Retry-After") != "" {
		t.Fatalf("got %d %q RA=%q", resp.StatusCode, body, resp.Header.Get("Retry-After"))
	}
	if !errors.Is(gotErr, shedx.ErrShed) {
		t.Fatalf("err %v", gotErr)
	}
}

func TestOtherAcquireError(t *testing.T) {
	f := &fake{err: context.Canceled}
	called := false
	cfg := shedxfiber.Config{OnShed: func(c fiber.Ctx, err error) error { called = true; return nil }}
	resp := get(t, newApp(shedxfiber.New(f, cfg), ok))
	if resp.StatusCode != 503 || resp.Header.Get("Retry-After") != "" || called {
		t.Fatalf("got %d RA=%q onShed=%v", resp.StatusCode, resp.Header.Get("Retry-After"), called)
	}
}

func TestPriorityReachesShedderAndHandler(t *testing.T) {
	f := &fake{}
	var inHandler shedx.Priority
	cfg := shedxfiber.Config{Priority: shedxfiber.HeaderPriority("X-Priority")}
	app := newApp(shedxfiber.New(f, cfg), func(c fiber.Ctx) error {
		inHandler = shedx.PriorityFrom(c.Context())
		return c.SendString("ok")
	})
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-Priority", "critical")
	do(t, app, req)
	if f.prio != shedx.PriorityCritical || inHandler != shedx.PriorityCritical {
		t.Fatalf("shedder %v handler %v", f.prio, inHandler)
	}
}

func TestHeaderPriority(t *testing.T) {
	tests := []struct {
		val  string
		want shedx.Priority
	}{
		{"critical", shedx.PriorityCritical},
		{"HIGH", shedx.PriorityHigh},
		{" Low ", shedx.PriorityLow},
		{"normal", shedx.PriorityNormal},
		{"bogus", shedx.PriorityNormal},
		{"", shedx.PriorityNormal},
	}
	for _, tc := range tests {
		t.Run(tc.val, func(t *testing.T) {
			var got shedx.Priority
			app := fiber.New()
			app.Get("/", func(c fiber.Ctx) error {
				got = shedxfiber.HeaderPriority("X-P")(c)
				return nil
			})
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			if tc.val != "" {
				req.Header.Set("X-P", tc.val)
			}
			do(t, app, req)
			if got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestClassification(t *testing.T) {
	tests := []struct {
		name string
		h    fiber.Handler
		want shedx.Outcome
	}{
		{"200", ok, shedx.Success},
		{"status 500", func(c fiber.Ctx) error { return c.SendStatus(500) }, shedx.Dropped},
		{"err 503", func(c fiber.Ctx) error { return fiber.NewError(503) }, shedx.Dropped},
		{"err 429", func(c fiber.Ctx) error { return fiber.NewError(429) }, shedx.Dropped},
		{"err 400", func(c fiber.Ctx) error { return fiber.NewError(400) }, shedx.Success},
		{"plain error", func(c fiber.Ctx) error { return errors.New("boom") }, shedx.Dropped},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := &fake{}
			get(t, newApp(shedxfiber.New(f), tc.h))
			if o := f.got(); len(o) != 1 || o[0] != tc.want {
				t.Fatalf("outcomes %v want [%v]", o, tc.want)
			}
		})
	}
}

func TestReturnedErrorUnchanged(t *testing.T) {
	f := &fake{}
	resp := get(t, newApp(shedxfiber.New(f), func(c fiber.Ctx) error { return fiber.NewError(418, "teapot") }))
	if resp.StatusCode != 418 {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestCustomClassify(t *testing.T) {
	f := &fake{}
	var gotStatus int
	cfg := shedxfiber.Config{Classify: func(status int, err error) shedx.Outcome {
		gotStatus = status
		return shedx.Ignored
	}}
	get(t, newApp(shedxfiber.New(f, cfg), func(c fiber.Ctx) error { return c.SendStatus(202) }))
	if gotStatus != 202 {
		t.Fatalf("status %d", gotStatus)
	}
	if o := f.got(); len(o) != 1 || o[0] != shedx.Ignored {
		t.Fatalf("outcomes %v", o)
	}
}

func TestCtxErrIgnored(t *testing.T) {
	f := &fake{}
	app := newApp(shedxfiber.New(f), func(c fiber.Ctx) error {
		cctx, cancel := context.WithCancel(c.Context())
		c.SetContext(cctx)
		cancel()
		return c.SendString("ok")
	})
	get(t, app)
	if o := f.got(); len(o) != 1 || o[0] != shedx.Ignored {
		t.Fatalf("outcomes %v", o)
	}
}

func TestPanicDropped(t *testing.T) {
	f := &fake{}
	app := fiber.New()
	app.Use(frecover.New())
	app.Use(shedxfiber.New(f))
	app.Get("/", func(c fiber.Ctx) error { panic("boom") })
	resp := get(t, app)
	if resp.StatusCode != 500 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if o := f.got(); len(o) != 1 || o[0] != shedx.Dropped {
		t.Fatalf("outcomes %v", o)
	}
}

func TestNilShedderPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	shedxfiber.New(nil)
}

func TestIntegrationConcurrency(t *testing.T) {
	s := shedx.NewConcurrency(1)
	entered := make(chan struct{})
	release := make(chan struct{})
	app := fiber.New()
	app.Use(shedxfiber.New(s))
	app.Get("/", func(c fiber.Ctx) error {
		close(entered)
		<-release
		return c.SendString("ok")
	})
	app.Get("/x", ok)

	first := make(chan int, 1)
	go func() {
		resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/", nil), fiber.TestConfig{Timeout: 5 * time.Second})
		if err != nil {
			first <- -1
			return
		}
		first <- resp.StatusCode
	}()
	<-entered

	resp := do(t, app, httptest.NewRequest(http.MethodGet, "/x", nil))
	if resp.StatusCode != 503 || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("second: %d RA=%q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	close(release)
	if code := <-first; code != 200 {
		t.Fatalf("first: %d", code)
	}
}
