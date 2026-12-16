// Package shedxecho adapts a [shedx.Shedder] to Echo v5 middleware.
package shedxecho

import (
	"errors"
	"net/http"
	"time"

	"github.com/bakhod1r/shedx"
	"github.com/labstack/echo/v5"
)

// Config configures [New]. The zero value is valid.
type Config struct {
	// Priority ranks the request; nil means shedx.PriorityNormal for all.
	Priority func(*echo.Context) shedx.Priority
	// RetryAfter is the Retry-After value on shed. Zero means 1s; negative omits the header.
	RetryAfter time.Duration
	// OnShed produces the response for a shed request; nil means 503 + Retry-After + short text body.
	// err is the shed error (matches shedx.ErrShed). Its return value is returned from the middleware.
	OnShed func(c *echo.Context, err error) error
	// Classify maps the finished response to an Outcome; nil means shedx.ClassifyHTTP.
	Classify func(status int, err error) shedx.Outcome
}

// New returns Echo middleware that admits each request through s.
//
// A shed request gets the OnShed response (default 503 with Retry-After). A
// request whose context ends before admission gets 503 without Retry-After.
// Done is called exactly once per admitted request, with Dropped if the
// handler panics (the panic is not recovered).
//
// New panics if s is nil. At most the first Config is used.
func New(s shedx.Shedder, cfg ...Config) echo.MiddlewareFunc {
	if s == nil {
		panic("shedxecho: New requires a non-nil Shedder")
	}
	var c Config
	if len(cfg) > 0 {
		c = cfg[0]
	}
	if c.RetryAfter == 0 {
		c.RetryAfter = time.Second
	}
	if c.Classify == nil {
		c.Classify = shedx.ClassifyHTTP
	}
	secs := shedx.RetryAfterSeconds(c.RetryAfter)
	if c.OnShed == nil {
		c.OnShed = func(ec *echo.Context, _ error) error {
			h := ec.Response().Header()
			if secs != "" {
				h.Set("Retry-After", secs)
			}
			return textUnavailable(ec, "service overloaded, retry later\n")
		}
	}
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(ec *echo.Context) error {
			if c.Priority != nil {
				r := ec.Request()
				ec.SetRequest(r.WithContext(shedx.WithPriority(r.Context(), c.Priority(ec))))
			}
			done, err := s.Acquire(ec.Request().Context())
			if err != nil {
				if errors.Is(err, shedx.ErrShed) {
					return c.OnShed(ec, err)
				}
				return textUnavailable(ec, "service unavailable\n")
			}

			finished := false
			defer func() {
				if !finished {
					// next (or the classifier) panicked: report overload and
					// let the panic continue unchanged.
					done(shedx.Dropped)
				}
			}()
			nerr := next(ec)
			done(c.Classify(statusOf(ec, nerr), ec.Request().Context().Err()))
			finished = true
			return nerr
		}
	}
}

func textUnavailable(ec *echo.Context, body string) error {
	h := ec.Response().Header()
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Set("X-Content-Type-Options", "nosniff")
	ec.Response().WriteHeader(http.StatusServiceUnavailable)
	_, err := ec.Response().Write([]byte(body))
	return err
}

// statusOf derives the status used for classification.
func statusOf(ec *echo.Context, err error) int {
	if err == nil {
		if r, uerr := echo.UnwrapResponse(ec.Response()); uerr == nil && r.Status != 0 {
			return r.Status
		}
		return http.StatusOK
	}
	var he *echo.HTTPError
	if errors.As(err, &he) && he.Code != 0 {
		return he.Code
	}
	return http.StatusInternalServerError
}

// HeaderPriority returns a priority function that reads the named request
// header via [shedx.ParsePriority]. Missing or unknown values are normal.
func HeaderPriority(header string) func(*echo.Context) shedx.Priority {
	return func(c *echo.Context) shedx.Priority {
		return shedx.ParsePriority(c.Request().Header.Get(header))
	}
}
