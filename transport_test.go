package shedx

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// trRecorder is a Shedder that records every Done call.
type trRecorder struct {
	mu       sync.Mutex
	outcomes []Outcome
	acquired int
	err      error
}

func (r *trRecorder) Acquire(context.Context) (Done, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return nil, r.err
	}
	r.acquired++
	return func(o Outcome) {
		r.mu.Lock()
		r.outcomes = append(r.outcomes, o)
		r.mu.Unlock()
	}, nil
}

func (r *trRecorder) Stats() Stats { return Stats{} }

func (r *trRecorder) got() []Outcome {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Outcome(nil), r.outcomes...)
}

func trExpect(t *testing.T, r *trRecorder, want Outcome) {
	t.Helper()
	g := r.got()
	if len(g) != 1 || g[0] != want {
		t.Fatalf("outcomes = %v, want exactly [%v]", g, want)
	}
}

type trRTFunc func(*http.Request) (*http.Response, error)

func (f trRTFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type trErrBody struct {
	data string
	err  error
	read bool
}

func (b *trErrBody) Read(p []byte) (int, error) {
	if b.read {
		return 0, b.err
	}
	b.read = true
	return copy(p, b.data), nil
}
func (b *trErrBody) Close() error { return nil }

type trRWBody struct {
	io.Reader
	written strings.Builder
}

func (b *trRWBody) Write(p []byte) (int, error) { return b.written.Write(p) }
func (b *trRWBody) Close() error                { return nil }

type trCloseTracker struct {
	closed atomic.Int32
}

func (c *trCloseTracker) Read([]byte) (int, error) { return 0, io.EOF }
func (c *trCloseTracker) Close() error             { c.closed.Add(1); return nil }

func trServer(t *testing.T, status int, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestTransportPassThroughHoldsSlotUntilClose(t *testing.T) {
	srv := trServer(t, 200, "hello")
	lim := NewConcurrency(2)
	c := &http.Client{Transport: Transport(lim, nil)}

	resp, err := c.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if got := lim.Stats().InFlight; got != 1 {
		t.Fatalf("InFlight before close = %d, want 1", got)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if got := lim.Stats().InFlight; got != 0 {
		t.Fatalf("InFlight after close = %d, want 0", got)
	}
}

func TestTransportReleasesOnEOFWithoutClose(t *testing.T) {
	srv := trServer(t, 200, "hello")
	lim := NewConcurrency(2)
	c := &http.Client{Transport: Transport(lim, nil)}

	resp, err := c.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil || string(b) != "hello" {
		t.Fatalf("body = %q, err = %v", b, err)
	}
	if got := lim.Stats().InFlight; got != 0 {
		t.Fatalf("InFlight after EOF = %d, want 0", got)
	}
}

func TestTransportShed(t *testing.T) {
	lim := NewConcurrency(1)
	hold, err := lim.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer hold(Success)

	var called atomic.Bool
	base := trRTFunc(func(*http.Request) (*http.Response, error) {
		called.Store(true)
		return nil, errors.New("must not be called")
	})
	c := &http.Client{Transport: Transport(lim, base)}
	resp, err := c.Get("http://example.invalid/")
	if resp != nil {
		resp.Body.Close()
		t.Fatal("response should be nil")
	}
	if !errors.Is(err, ErrShed) {
		t.Fatalf("err = %v, want ErrShed", err)
	}
	if called.Load() {
		t.Fatal("base was called on shed")
	}
}

func TestTransportShedClosesRequestBody(t *testing.T) {
	rec := &trRecorder{err: ErrLimitExceeded}
	var called atomic.Bool
	base := trRTFunc(func(*http.Request) (*http.Response, error) {
		called.Store(true)
		return nil, errors.New("unexpected")
	})
	ct := &trCloseTracker{}
	req, _ := http.NewRequest(http.MethodPost, "http://example.invalid/", ct)
	resp, err := Transport(rec, base).RoundTrip(req)
	if resp != nil || err != ErrLimitExceeded {
		t.Fatalf("got (%v, %v), want (nil, ErrLimitExceeded unchanged)", resp, err)
	}
	if ct.closed.Load() != 1 {
		t.Fatalf("request body closed %d times, want 1", ct.closed.Load())
	}
	if called.Load() {
		t.Fatal("base was called")
	}
}

func TestTransportClassifierOutcomes(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   Outcome
	}{
		{200, Success},
		{503, Dropped},
		{500, Dropped},
		{429, Dropped},
		{404, Success},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			srv := trServer(t, tc.status, "x")
			rec := &trRecorder{}
			c := &http.Client{Transport: Transport(rec, nil)}
			resp, err := c.Get(srv.URL)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			trExpect(t, rec, tc.want)
		})
	}
}

func TestTransportClassifierConnectionError(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	rec := &trRecorder{}
	c := &http.Client{Transport: Transport(rec, nil)}
	if resp, err := c.Get(url); err == nil {
		resp.Body.Close()
		t.Fatal("expected connection error")
	}
	trExpect(t, rec, Dropped)
}

func TestTransportClassifierContextCanceled(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)

	rec := &trRecorder{}
	c := &http.Client{Transport: Transport(rec, nil)}
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	time.AfterFunc(50*time.Millisecond, cancel)
	if resp, err := c.Do(req); err == nil {
		resp.Body.Close()
		t.Fatal("expected error")
	}
	trExpect(t, rec, Ignored)
}

func TestTransportClassifierDeadlineIsDropped(t *testing.T) {
	if got := ClassifyRoundTrip(nil, context.DeadlineExceeded); got != Dropped {
		t.Fatalf("deadline = %v, want Dropped", got)
	}
	if got := ClassifyRoundTrip(nil, context.Canceled); got != Ignored {
		t.Fatalf("canceled = %v, want Ignored", got)
	}
}

func TestClassifyRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name string
		resp *http.Response
		err  error
		want Outcome
	}{
		{"ok", &http.Response{StatusCode: 200}, nil, Success},
		{"redirect", &http.Response{StatusCode: 302}, nil, Success},
		{"429", &http.Response{StatusCode: 429}, nil, Dropped},
		{"502", &http.Response{StatusCode: 502}, nil, Dropped},
		{"err", nil, errors.New("boom"), Dropped},
		{"canceled", nil, context.Canceled, Ignored},
		{"nil", nil, nil, Success},
	} {
		if got := ClassifyRoundTrip(tc.resp, tc.err); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestTransportBodyReadErrorMidStream(t *testing.T) {
	boom := errors.New("stream broke")
	base := trRTFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: &trErrBody{data: "abc", err: boom}, Request: r}, nil
	})
	rec := &trRecorder{}
	req, _ := http.NewRequest(http.MethodGet, "http://example.invalid/", nil)
	resp, err := Transport(rec, base).RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(resp.Body); !errors.Is(err, boom) {
		t.Fatalf("read err = %v", err)
	}
	resp.Body.Close()
	trExpect(t, rec, Dropped)
}

func TestTransportCustomClassifier(t *testing.T) {
	srv := trServer(t, 404, "x")
	rec := &trRecorder{}
	var sawNilResp bool
	cl := func(resp *http.Response, err error) Outcome {
		if resp == nil {
			sawNilResp = true
			return Ignored
		}
		if resp.StatusCode == 404 {
			return Dropped
		}
		return Success
	}
	c := &http.Client{Transport: Transport(rec, nil, WithTransportClassifier(cl))}
	resp, err := c.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	trExpect(t, rec, Dropped)
	if sawNilResp {
		t.Fatal("classifier saw nil resp on success path")
	}
}

func TestTransportDoneExactlyOnce(t *testing.T) {
	srv := trServer(t, 200, "hello")

	t.Run("close twice", func(t *testing.T) {
		rec := &trRecorder{}
		c := &http.Client{Transport: Transport(rec, nil)}
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		resp.Body.Close()
		trExpect(t, rec, Success)
	})
	t.Run("eof then close", func(t *testing.T) {
		rec := &trRecorder{}
		c := &http.Client{Transport: Transport(rec, nil)}
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		trExpect(t, rec, Success)
	})
}

func TestTransportNoBodyReleasesAtOnce(t *testing.T) {
	lim := NewConcurrency(1)
	base := trRTFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: http.NoBody, Request: r}, nil
	})
	req, _ := http.NewRequest(http.MethodGet, "http://example.invalid/", nil)
	resp, err := Transport(lim, base).RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got := lim.Stats().InFlight; got != 0 {
		t.Fatalf("InFlight = %d, want 0", got)
	}
}

func TestTransportHeadReleasesAtOnce(t *testing.T) {
	srv := trServer(t, 200, "ignored")
	lim := NewConcurrency(1)
	c := &http.Client{Transport: Transport(lim, nil)}
	resp, err := c.Head(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got := lim.Stats().InFlight; got != 0 {
		t.Fatalf("InFlight = %d, want 0", got)
	}
	// Also with a body that is not NoBody.
	base := trRTFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("x")), Request: r}, nil
	})
	req, _ := http.NewRequest(http.MethodHead, "http://example.invalid/", nil)
	r2, err := Transport(lim, base).RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer r2.Body.Close()
	if got := lim.Stats().InFlight; got != 0 {
		t.Fatalf("InFlight = %d, want 0", got)
	}
}

func TestTransportNilBaseUsesDefault(t *testing.T) {
	srv := trServer(t, 200, "ok")
	rt := Transport(NewConcurrency(1), nil)
	if rt.(*trRoundTripper).base != http.DefaultTransport {
		t.Fatal("base is not http.DefaultTransport")
	}
	resp, err := (&http.Client{Transport: rt}).Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
}

func TestTransportNilShedderPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	Transport(nil, nil)
}

func TestTransportBasePanic(t *testing.T) {
	rec := &trRecorder{}
	base := trRTFunc(func(*http.Request) (*http.Response, error) { panic("kaboom") })
	req, _ := http.NewRequest(http.MethodGet, "http://example.invalid/", nil)
	func() {
		defer func() {
			if r := recover(); r != "kaboom" {
				t.Fatalf("recovered %v, want kaboom", r)
			}
		}()
		_, _ = Transport(rec, base).RoundTrip(req)
	}()
	trExpect(t, rec, Dropped)
}

func TestTransportWriterBodyForwardsWrite(t *testing.T) {
	rw := &trRWBody{Reader: strings.NewReader("in")}
	base := trRTFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 101, Body: rw, Request: r}, nil
	})
	rec := &trRecorder{}
	req, _ := http.NewRequest(http.MethodGet, "http://example.invalid/", nil)
	resp, err := Transport(rec, base).RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := resp.Body.(*trBodyRW); !ok {
		t.Fatalf("body type %T, want *trBodyRW", resp.Body)
	}
	w, ok := resp.Body.(io.Writer)
	if !ok {
		t.Fatal("body is not an io.Writer")
	}
	if _, err := w.Write([]byte("out")); err != nil || rw.written.String() != "out" {
		t.Fatalf("write: %v, forwarded %q", err, rw.written.String())
	}
	resp.Body.Close()
	trExpect(t, rec, Success)

	// A read-only body must not gain Write.
	base = trRTFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("x")), Request: r}, nil
	})
	resp, err = Transport(&trRecorder{}, base).RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if _, ok := resp.Body.(io.Writer); ok {
		t.Fatal("read-only body became an io.Writer")
	}
}

func TestTransportAdaptiveBacksOffOn503(t *testing.T) {
	srv := trServer(t, http.StatusServiceUnavailable, "busy")
	ad := NewAdaptive(WithInitialLimit(10), WithLimitRange(1, 10), WithBackoffRatio(0.5), WithCooldown(0))
	c := &http.Client{Transport: Transport(ad, nil)}

	for range 5 {
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	st := ad.Stats()
	if st.Limit >= 10 {
		t.Fatalf("limit = %d, want it to drop below 10", st.Limit)
	}
	if st.InFlight != 0 {
		t.Fatalf("InFlight = %d, want 0", st.InFlight)
	}
}
