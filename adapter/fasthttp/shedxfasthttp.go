// Package shedxfasthttp adapts a [shedx.Shedder] to fasthttp as middleware.
package shedxfasthttp

import (
	"errors"
	"net/http"
	"time"

	"github.com/bakhod1r/shedx"
	"github.com/valyala/fasthttp"
)

// Config configures [New].
type Config struct {
	// Priority ranks the request; nil means shedx.PriorityNormal for all.
	Priority func(*fasthttp.RequestCtx) shedx.Priority
	// RetryAfter is the Retry-After value on shed. Zero means 1s; negative omits the header.
	RetryAfter time.Duration
	// OnShed writes the response for a shed request; nil means 503 + Retry-After + short text body.
	// err is the shed error (matches shedx.ErrShed).
	OnShed func(ctx *fasthttp.RequestCtx, err error)
	// Classify maps the finished response to an Outcome; nil means shedx.ClassifyHTTP.
	Classify func(status int, err error) shedx.Outcome
}

type priorityKey struct{}

// PriorityFrom returns the priority the middleware stored for this request
// (shedx.PriorityNormal if none).
func PriorityFrom(ctx *fasthttp.RequestCtx) shedx.Priority {
	if p, ok := ctx.UserValue(priorityKey{}).(shedx.Priority); ok {
		return p
	}
	return shedx.PriorityNormal
}

// HeaderPriority returns a priority function that reads the named request
// header via [shedx.ParsePriority].
func HeaderPriority(header string) func(*fasthttp.RequestCtx) shedx.Priority {
	return func(ctx *fasthttp.RequestCtx) shedx.Priority {
		return shedx.ParsePriority(string(ctx.Request.Header.Peek(header)))
	}
}

// New returns middleware that admits each request through s. Only the first
// Config is used. It panics if s is nil.
//
// Admitted requests run next and Done is called exactly once, with
// [shedx.Dropped] if next panics (the panic is not recovered).
func New(s shedx.Shedder, cfg ...Config) func(fasthttp.RequestHandler) fasthttp.RequestHandler {
	if s == nil {
		panic("shedxfasthttp: New requires a non-nil Shedder")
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
	onShed := c.OnShed
	if onShed == nil {
		secs := shedx.RetryAfterSeconds(c.RetryAfter)
		onShed = func(ctx *fasthttp.RequestCtx, _ error) {
			if secs != "" {
				ctx.Response.Header.Set("Retry-After", secs)
			}
			ctx.Response.Header.Set("X-Content-Type-Options", "nosniff")
			ctx.SetContentType("text/plain; charset=utf-8")
			ctx.SetStatusCode(http.StatusServiceUnavailable)
			ctx.SetBodyString("service overloaded, retry later\n")
		}
	}
	return func(next fasthttp.RequestHandler) fasthttp.RequestHandler {
		return func(ctx *fasthttp.RequestCtx) {
			p := shedx.PriorityNormal
			if c.Priority != nil {
				p = c.Priority(ctx)
			}
			ctx.SetUserValue(priorityKey{}, p)
			done, err := s.Acquire(shedx.WithPriority(ctx, p))
			if err != nil {
				if errors.Is(err, shedx.ErrShed) {
					onShed(ctx, err)
					return
				}
				ctx.Error("service unavailable", http.StatusServiceUnavailable)
				return
			}
			finished := false
			defer func() {
				if !finished {
					done(shedx.Dropped)
				}
			}()
			next(ctx)
			done(c.Classify(ctx.Response.StatusCode(), ctx.Err()))
			finished = true
		}
	}
}
