// Package shedxfiber adapts a [shedx.Shedder] to Fiber v3 middleware.
package shedxfiber

import (
	"errors"
	"net/http"
	"time"

	"github.com/bakhod1r/shedx"
	"github.com/gofiber/fiber/v3"
)

// Config configures [New].
type Config struct {
	// Priority ranks the request; nil means shedx.PriorityNormal for all.
	Priority func(fiber.Ctx) shedx.Priority
	// RetryAfter is the Retry-After value on shed. Zero means 1s; negative omits the header.
	RetryAfter time.Duration
	// OnShed produces the response for a shed request; nil means 503 + Retry-After + short text body.
	// err is the shed error (matches shedx.ErrShed). Its return value is returned from the middleware.
	OnShed func(c fiber.Ctx, err error) error
	// Classify maps the finished response to an Outcome; nil means shedx.ClassifyHTTP.
	Classify func(status int, err error) shedx.Outcome
}

// New returns Fiber middleware that admits each request through s. At most
// the first cfg is used. It panics if s is nil.
//
// Admitted requests run the rest of the chain and Done is called exactly
// once, with shedx.Dropped if a later handler panics (the panic is not
// recovered).
func New(s shedx.Shedder, cfg ...Config) fiber.Handler {
	if s == nil {
		panic("shedxfiber: New requires a non-nil Shedder")
	}
	var c Config
	if len(cfg) > 0 {
		c = cfg[0]
	}
	if c.Classify == nil {
		c.Classify = shedx.ClassifyHTTP
	}
	ra := c.RetryAfter
	if ra == 0 {
		ra = time.Second
	}
	secs := shedx.RetryAfterSeconds(ra)

	return func(ctx fiber.Ctx) error {
		if c.Priority != nil {
			ctx.SetContext(shedx.WithPriority(ctx.Context(), c.Priority(ctx)))
		}
		rctx := ctx.Context()
		done, err := s.Acquire(rctx)
		if err != nil {
			if errors.Is(err, shedx.ErrShed) {
				if c.OnShed != nil {
					return c.OnShed(ctx, err)
				}
				if secs != "" {
					ctx.Set(fiber.HeaderRetryAfter, secs)
				}
				ctx.Set(fiber.HeaderContentType, "text/plain; charset=utf-8")
				ctx.Set("X-Content-Type-Options", "nosniff")
				return ctx.Status(http.StatusServiceUnavailable).SendString("service overloaded, retry later\n")
			}
			return ctx.Status(http.StatusServiceUnavailable).SendString("service unavailable\n")
		}

		finished := false
		defer func() {
			if !finished {
				// a later handler (or the classifier) panicked: report
				// overload and let the panic continue unchanged.
				done(shedx.Dropped)
			}
		}()
		herr := ctx.Next()
		var status int
		var fe *fiber.Error
		switch {
		case herr == nil:
			status = ctx.Response().StatusCode()
		case errors.As(herr, &fe):
			status = fe.Code
		default:
			status = http.StatusInternalServerError
		}
		out := c.Classify(status, ctx.Context().Err())
		finished = true
		done(out)
		return herr
	}
}

// HeaderPriority returns a priority function that reads the named request
// header via [shedx.ParsePriority]; missing or unknown values are
// shedx.PriorityNormal.
func HeaderPriority(header string) func(fiber.Ctx) shedx.Priority {
	return func(c fiber.Ctx) shedx.Priority {
		return shedx.ParsePriority(c.Get(header))
	}
}
