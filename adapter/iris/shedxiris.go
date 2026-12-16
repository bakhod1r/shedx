// Package shedxiris is an Iris adapter for shedx load shedding.
package shedxiris

import (
	"errors"
	"net/http"
	"time"

	"github.com/bakhod1r/shedx"
	"github.com/kataras/iris/v12"
)

// Config configures [New]. The zero value is valid.
type Config struct {
	// Priority ranks the request; nil means shedx.PriorityNormal for all.
	Priority func(iris.Context) shedx.Priority
	// RetryAfter is the Retry-After value on shed. Zero means 1s; negative omits the header.
	RetryAfter time.Duration
	// OnShed writes the response for a shed request; nil means 503 + Retry-After + short text body.
	// err is the shed error (matches shedx.ErrShed). The chain is stopped afterwards.
	OnShed func(ctx iris.Context, err error)
	// Classify maps the finished response to an Outcome; nil means shedx.ClassifyHTTP.
	Classify func(status int, err error) shedx.Outcome
}

// New returns an Iris handler that admits each request through s. It panics
// if s is nil. At most the first Config is used.
//
// A shed request gets OnShed or the default 503 response; a request whose
// context ends before admission gets 503 without Retry-After. In both cases
// the handler chain is stopped. Admitted requests run the rest of the chain
// and Done is called exactly once, with Dropped if a later handler panics (the
// panic is not recovered).
func New(s shedx.Shedder, cfg ...Config) iris.Handler {
	if s == nil {
		panic("shedxiris: New requires a non-nil Shedder")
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

	return func(ctx iris.Context) {
		if c.Priority != nil {
			r := ctx.Request()
			ctx.ResetRequest(r.WithContext(shedx.WithPriority(r.Context(), c.Priority(ctx))))
		}
		done, err := s.Acquire(ctx.Request().Context())
		if err != nil {
			if errors.Is(err, shedx.ErrShed) {
				if c.OnShed != nil {
					c.OnShed(ctx, err)
				} else {
					if secs != "" {
						ctx.Header("Retry-After", secs)
					}
					ctx.ContentType("text/plain; charset=utf-8")
					ctx.Header("X-Content-Type-Options", "nosniff")
					ctx.StatusCode(http.StatusServiceUnavailable)
					_, _ = ctx.WriteString("service overloaded, retry later\n")
				}
			} else {
				ctx.ContentType("text/plain; charset=utf-8")
				ctx.StatusCode(http.StatusServiceUnavailable)
				_, _ = ctx.WriteString("service unavailable\n")
			}
			ctx.StopExecution()
			return
		}

		finished := false
		defer func() {
			if !finished {
				done(shedx.Dropped)
			}
		}()
		ctx.Next()
		done(c.Classify(ctx.GetStatusCode(), ctx.Request().Context().Err()))
		finished = true
	}
}

// HeaderPriority returns a priority function that reads the named request
// header via [shedx.ParsePriority]. A missing or unknown value is PriorityNormal.
func HeaderPriority(header string) func(iris.Context) shedx.Priority {
	return func(ctx iris.Context) shedx.Priority {
		return shedx.ParsePriority(ctx.GetHeader(header))
	}
}
