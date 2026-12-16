package shedx

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type mwConfig struct {
	priority   func(*http.Request) Priority
	retryAfter time.Duration
	shed       http.Handler
	classify   func(status int, err error) Outcome
}

// MiddlewareOption configures [Middleware].
type MiddlewareOption func(*mwConfig)

// WithPriorityFunc sets the function that ranks each request. The result is
// attached to the request context with [WithPriority] before Acquire, so the
// Shedder and the next handler both see it. A nil f is ignored.
func WithPriorityFunc(f func(*http.Request) Priority) MiddlewareOption {
	return func(c *mwConfig) {
		if f != nil {
			c.priority = f
		}
	}
}

// WithRetryAfter sets the Retry-After value of the default shed response. The
// header holds whole seconds, rounded up, with a minimum of 1. The default is
// one second. A d <= 0 omits the header. It has no effect when a custom shed
// handler is set.
func WithRetryAfter(d time.Duration) MiddlewareOption {
	return func(c *mwConfig) { c.retryAfter = d }
}

// WithShedHandler replaces the default shed response. The handler is
// responsible for the whole response, including any Retry-After header. A nil
// h is ignored.
func WithShedHandler(h http.Handler) MiddlewareOption {
	return func(c *mwConfig) {
		if h != nil {
			c.shed = h
		}
	}
}

// WithClassifier sets the function that maps a finished response to an
// [Outcome]. status is the recorded status code and err is the request
// context error, nil if the context is still live. A nil f is ignored.
func WithClassifier(f func(status int, err error) Outcome) MiddlewareOption {
	return func(c *mwConfig) {
		if f != nil {
			c.classify = f
		}
	}
}

// ClassifyHTTP is the default mapping from an HTTP response to an [Outcome]:
// Ignored when err (the request context error) is non-nil, Dropped for 5xx
// and 429, and Success otherwise. Framework adapters share it.
func ClassifyHTTP(status int, err error) Outcome {
	switch {
	case err != nil:
		return Ignored
	case status >= 500 || status == http.StatusTooManyRequests:
		return Dropped
	default:
		return Success
	}
}

// Middleware returns net/http middleware that admits each request through s.
//
// A shed request gets 503 with a Retry-After header, or the response of the
// handler set by [WithShedHandler]. A request whose context ends before
// admission gets 503 without Retry-After and never reaches next. Admitted
// requests run next, and Done is called exactly once, also when next panics
// (with [Dropped]; the panic is not recovered).
//
// Middleware panics if s is nil.
func Middleware(s Shedder, opts ...MiddlewareOption) func(http.Handler) http.Handler {
	if s == nil {
		panic("shedx: Middleware requires a non-nil Shedder")
	}
	cfg := mwConfig{retryAfter: time.Second, classify: ClassifyHTTP}
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.shed == nil {
		cfg.shed = mwDefaultShed(cfg.retryAfter)
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if cfg.priority != nil {
				r = r.WithContext(WithPriority(r.Context(), cfg.priority(r)))
			}
			done, err := s.Acquire(r.Context())
			if err != nil {
				if errors.Is(err, ErrShed) {
					cfg.shed.ServeHTTP(w, r)
					return
				}
				http.Error(w, "service unavailable", http.StatusServiceUnavailable)
				return
			}

			sw := &mwStatusWriter{ResponseWriter: w}
			finished := false
			defer func() {
				if !finished {
					// next panicked (or the classifier did): report overload
					// and let the panic continue unchanged.
					done(Dropped)
				}
			}()
			next.ServeHTTP(sw, r)
			status := sw.status
			if status == 0 {
				status = http.StatusOK
			}
			done(cfg.classify(status, r.Context().Err()))
			finished = true
		})
	}
}

func mwDefaultShed(retryAfter time.Duration) http.Handler {
	var secs string
	if retryAfter > 0 {
		secs = RetryAfterSeconds(retryAfter)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		h := w.Header()
		if secs != "" {
			h.Set("Retry-After", secs)
		}
		h.Set("Content-Type", "text/plain; charset=utf-8")
		h.Set("X-Content-Type-Options", "nosniff")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("service overloaded, retry later\n"))
	})
}

// HeaderPriority returns a priority function that reads the named request
// header. The values "critical", "high", "normal" and "low" are accepted in
// any case; anything else, including a missing header, is [PriorityNormal].
func HeaderPriority(header string) func(*http.Request) Priority {
	return func(r *http.Request) Priority {
		return ParsePriority(r.Header.Get(header))
	}
}

// ParsePriority maps "critical", "high", "normal" and "low" (any case,
// surrounding space ignored) to a [Priority]. Anything else is
// [PriorityNormal].
func ParsePriority(s string) Priority {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "critical":
		return PriorityCritical
	case "high":
		return PriorityHigh
	case "low":
		return PriorityLow
	default:
		return PriorityNormal
	}
}

// RetryAfterSeconds formats d as a Retry-After header value: whole seconds,
// rounded up, at least 1. It returns "" when d <= 0.
func RetryAfterSeconds(d time.Duration) string {
	if d <= 0 {
		return ""
	}
	n := int64((d + time.Second - 1) / time.Second)
	return strconv.FormatInt(max(n, 1), 10)
}

// mwStatusWriter records the first non-informational status code.
type mwStatusWriter struct {
	http.ResponseWriter
	status int
}

func (w *mwStatusWriter) WriteHeader(code int) {
	if code >= 100 && code < 200 {
		w.ResponseWriter.WriteHeader(code)
		return
	}
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *mwStatusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

// Unwrap lets [http.ResponseController] reach the underlying writer.
func (w *mwStatusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
