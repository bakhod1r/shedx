// Package shedxgin adapts a shedx.Shedder to a Gin middleware.
package shedxgin

import (
	"errors"
	"net/http"
	"time"

	"github.com/bakhod1r/shedx"
	"github.com/gin-gonic/gin"
)

// Config configures New. The zero value is valid.
type Config struct {
	// Priority ranks the request; nil means shedx.PriorityNormal for all.
	Priority func(*gin.Context) shedx.Priority
	// RetryAfter is the Retry-After value on shed. Zero means 1s; negative omits the header.
	RetryAfter time.Duration
	// OnShed writes the response for a shed request; nil means 503 + Retry-After + short text body.
	// err is the shed error (matches shedx.ErrShed).
	OnShed func(c *gin.Context, err error)
	// Classify maps the finished response to an Outcome; nil means shedx.ClassifyHTTP.
	Classify func(status int, err error) shedx.Outcome
}

// New returns Gin middleware that admits each request through s. A shed
// request is aborted and later handlers never run. Done is called exactly
// once, with shedx.Dropped if a later handler panics (the panic is not
// recovered). New panics if s is nil; only the first Config is used.
func New(s shedx.Shedder, cfg ...Config) gin.HandlerFunc {
	if s == nil {
		panic("shedxgin: New requires a non-nil Shedder")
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
	onShed := c.OnShed
	if onShed == nil {
		onShed = func(ctx *gin.Context, _ error) {
			if secs != "" {
				ctx.Header("Retry-After", secs)
			}
			ctx.Header("X-Content-Type-Options", "nosniff")
			ctx.Data(http.StatusServiceUnavailable, "text/plain; charset=utf-8",
				[]byte("service overloaded, retry later\n"))
		}
	}

	return func(ctx *gin.Context) {
		if c.Priority != nil {
			ctx.Request = ctx.Request.WithContext(
				shedx.WithPriority(ctx.Request.Context(), c.Priority(ctx)))
		}
		done, err := s.Acquire(ctx.Request.Context())
		if err != nil {
			if errors.Is(err, shedx.ErrShed) {
				onShed(ctx, err)
				ctx.Abort()
				return
			}
			ctx.AbortWithStatus(http.StatusServiceUnavailable)
			return
		}

		finished := false
		defer func() {
			if !finished {
				// a later handler (or the classifier) panicked
				done(shedx.Dropped)
			}
		}()
		ctx.Next()
		done(c.Classify(ctx.Writer.Status(), ctx.Request.Context().Err()))
		finished = true
	}
}

// HeaderPriority ranks requests by the named header via shedx.ParsePriority.
func HeaderPriority(header string) func(*gin.Context) shedx.Priority {
	return func(c *gin.Context) shedx.Priority {
		return shedx.ParsePriority(c.GetHeader(header))
	}
}
