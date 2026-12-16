package shedx

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
)

type trConfig struct {
	classify func(resp *http.Response, err error) Outcome
}

// TransportOption configures [Transport].
type TransportOption func(*trConfig)

// WithTransportClassifier maps the result of a round trip to an Outcome.
// resp is nil when err is non-nil. Default: [ClassifyRoundTrip]. A nil f is
// ignored.
func WithTransportClassifier(f func(resp *http.Response, err error) Outcome) TransportOption {
	return func(c *trConfig) {
		if f != nil {
			c.classify = f
		}
	}
}

// ClassifyRoundTrip is the default classifier: context.Canceled gives
// [Ignored]; any other transport error (including context.DeadlineExceeded
// and net timeouts) gives [Dropped]; status >= 500 or 429 gives [Dropped];
// otherwise [Success].
func ClassifyRoundTrip(resp *http.Response, err error) Outcome {
	switch {
	case err != nil:
		if errors.Is(err, context.Canceled) {
			return Ignored
		}
		return Dropped
	case resp == nil:
		return Success
	case resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests:
		return Dropped
	default:
		return Success
	}
}

// Transport returns a RoundTripper that sends a request through base only
// when s admits it. base nil means http.DefaultTransport. It panics if s is
// nil.
//
// A shed request is not sent: RoundTrip returns a nil response and the error
// from Acquire unchanged, so errors.Is(err, ErrShed) works (http.Client wraps
// it in *url.Error, which supports errors.Is). The request body is closed in
// that case.
//
// The slot is held until the response body is finished, because the call
// still uses the dependency while the body streams. Done runs once, on the
// first of Close or a Read that returns an error (io.EOF included). The
// caller must therefore close the response body, as net/http already
// requires; otherwise the slot is held. A response without a body to read
// (http.NoBody, nil body, HEAD) releases the slot at once.
//
// If base panics, Done(Dropped) runs and the panic continues.
func Transport(s Shedder, base http.RoundTripper, opts ...TransportOption) http.RoundTripper {
	if s == nil {
		panic("shedx: Transport requires a non-nil Shedder")
	}
	if base == nil {
		base = http.DefaultTransport
	}
	cfg := trConfig{classify: ClassifyRoundTrip}
	for _, o := range opts {
		o(&cfg)
	}
	return &trRoundTripper{s: s, base: base, classify: cfg.classify}
}

type trRoundTripper struct {
	s        Shedder
	base     http.RoundTripper
	classify func(resp *http.Response, err error) Outcome
}

func (t *trRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	done, err := t.s.Acquire(req.Context())
	if err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}

	finished := false
	defer func() {
		if !finished {
			// base or the classifier panicked: report overload and let the
			// panic continue unchanged.
			done(Dropped)
		}
	}()

	resp, err := t.base.RoundTrip(req)
	if err != nil {
		done(t.classify(nil, err))
		finished = true
		return resp, err
	}
	if resp == nil {
		done(t.classify(nil, nil))
		finished = true
		return resp, nil
	}
	outcome := t.classify(resp, nil)
	if resp.Body == nil || resp.Body == http.NoBody || req.Method == http.MethodHead {
		done(outcome)
		finished = true
		return resp, nil
	}

	b := &trBody{rc: resp.Body, done: done, outcome: outcome, classify: t.classify}
	if w, ok := resp.Body.(io.Writer); ok {
		resp.Body = &trBodyRW{trBody: b, w: w}
	} else {
		resp.Body = b
	}
	finished = true
	return resp, nil
}

// trBody releases the slot once the response body is finished.
type trBody struct {
	rc       io.ReadCloser
	done     Done
	once     sync.Once
	outcome  Outcome
	classify func(resp *http.Response, err error) Outcome
}

// finish calls Done exactly once, whatever the Shedder does on repeat calls.
func (b *trBody) finish(o Outcome) { b.once.Do(func() { b.done(o) }) }

func (b *trBody) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	if err != nil {
		if err == io.EOF {
			b.finish(b.outcome)
		} else {
			b.finish(b.classify(nil, err))
		}
	}
	return n, err
}

func (b *trBody) Close() error {
	err := b.rc.Close()
	b.finish(b.outcome)
	return err
}

// trBodyRW also forwards Write, for protocol upgrade (101) bodies.
type trBodyRW struct {
	*trBody
	w io.Writer
}

func (b *trBodyRW) Write(p []byte) (int, error) { return b.w.Write(p) }
