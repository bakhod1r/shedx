// Package shedxbeego adapts a [shedx.Shedder] to a Beego v2 filter chain.
package shedxbeego

import (
	"errors"
	"net/http"
	"time"

	"github.com/bakhod1r/shedx"

	"github.com/beego/beego/v2/server/web"
	beecontext "github.com/beego/beego/v2/server/web/context"
)

// Config tunes [New]. The zero value is valid.
type Config struct {
	// Priority ranks the request; nil means shedx.PriorityNormal for all.
	Priority func(*beecontext.Context) shedx.Priority
	// RetryAfter is the Retry-After value on shed. Zero means 1s; negative omits the header.
	RetryAfter time.Duration
	// OnShed writes the response for a shed request; nil means 503 + Retry-After + short text body.
	// err is the shed error (matches shedx.ErrShed).
	OnShed func(ctx *beecontext.Context, err error)
	// Classify maps the finished response to an Outcome; nil means shedx.ClassifyHTTP.
	Classify func(status int, err error) shedx.Outcome
}

// New returns a Beego filter chain that admits each request through s.
//
// A shed request gets the OnShed response or a default 503 with Retry-After,
// and never reaches the next filter. A request whose context ends before
// admission gets 503 without Retry-After. Admitted requests run next and Done
// is called exactly once, also when next panics (with Dropped; the panic is
// not recovered here).
//
// Beego's own RecoverPanic runs inside the filter chain, so a panic in a
// controller is normally recovered before this filter sees it; it then shows
// up as a 500 response and is classified as Dropped by the default Classify.
//
// New panics if s is nil. Only the first Config is used.
func New(s shedx.Shedder, cfg ...Config) web.FilterChain {
	if s == nil {
		panic("shedxbeego: New requires a non-nil Shedder")
	}
	var c Config
	if len(cfg) > 0 {
		c = cfg[0]
	}
	if c.Classify == nil {
		c.Classify = shedx.ClassifyHTTP
	}
	if c.RetryAfter == 0 {
		c.RetryAfter = time.Second
	}
	if c.OnShed == nil {
		c.OnShed = defaultShed(c.RetryAfter)
	}
	return func(next web.FilterFunc) web.FilterFunc {
		return func(ctx *beecontext.Context) {
			if c.Priority != nil {
				ctx.Request = ctx.Request.WithContext(
					shedx.WithPriority(ctx.Request.Context(), c.Priority(ctx)))
			}
			done, err := s.Acquire(ctx.Request.Context())
			if err != nil {
				if errors.Is(err, shedx.ErrShed) {
					c.OnShed(ctx, err)
					return
				}
				http.Error(ctx.ResponseWriter, "service unavailable", http.StatusServiceUnavailable)
				return
			}

			finished := false
			defer func() {
				if !finished {
					// next (or the classifier) panicked: report overload and
					// let the panic continue unchanged.
					done(shedx.Dropped)
				}
			}()
			next(ctx)
			status := ctx.ResponseWriter.Status
			if status == 0 {
				// A status set with Output.SetStatus is written lazily.
				status = ctx.Output.Status
			}
			if status == 0 {
				status = http.StatusOK
			}
			done(c.Classify(status, ctx.Request.Context().Err()))
			finished = true
		}
	}
}

func defaultShed(retryAfter time.Duration) func(*beecontext.Context, error) {
	secs := shedx.RetryAfterSeconds(retryAfter)
	return func(ctx *beecontext.Context, _ error) {
		h := ctx.ResponseWriter.Header()
		if secs != "" {
			h.Set("Retry-After", secs)
		}
		h.Set("Content-Type", "text/plain; charset=utf-8")
		h.Set("X-Content-Type-Options", "nosniff")
		ctx.ResponseWriter.WriteHeader(http.StatusServiceUnavailable)
		_, _ = ctx.ResponseWriter.Write([]byte("service overloaded, retry later\n"))
	}
}

// HeaderPriority returns a priority function that reads the named request
// header via [shedx.ParsePriority]. A missing or unknown value is
// shedx.PriorityNormal.
func HeaderPriority(header string) func(*beecontext.Context) shedx.Priority {
	return func(ctx *beecontext.Context) shedx.Priority {
		return shedx.ParsePriority(ctx.Request.Header.Get(header))
	}
}
