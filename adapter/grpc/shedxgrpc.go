// Package shedxgrpc adapts a shedx.Shedder to gRPC server interceptors.
package shedxgrpc

import (
	"context"
	"errors"

	"github.com/bakhod1r/shedx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type config struct {
	priority   func(ctx context.Context, fullMethod string) shedx.Priority
	shedCode   codes.Code
	classifier func(err error) shedx.Outcome
	skip       func(ctx context.Context, fullMethod string) bool

	prioritySet bool // WithPriorityFunc was applied
}

// Option configures an interceptor.
type Option func(*config)

// WithPriorityFunc ranks a call from its context and full method name.
// Applies to both server and client interceptors. Default on the server:
// every call is shedx.PriorityNormal. Default on the client: the priority
// already on the context (shedx.PriorityFrom). A nil f is ignored.
func WithPriorityFunc(f func(ctx context.Context, fullMethod string) shedx.Priority) Option {
	return func(c *config) {
		if f != nil {
			c.priority = f
			c.prioritySet = true
		}
	}
}

// WithShedCode sets the status code returned for a shed call.
// Applies to both server and client interceptors; on the client it is the
// code of the error returned locally, without invoking the call.
// Default: codes.ResourceExhausted.
func WithShedCode(c codes.Code) Option {
	return func(cfg *config) { cfg.shedCode = c }
}

// WithClassifier maps the handler's (server) or the call's (client) error to an
// Outcome. Applies to both. Default: ClassifyError.
// A nil f is ignored.
func WithClassifier(f func(err error) shedx.Outcome) Option {
	return func(c *config) {
		if f != nil {
			c.classifier = f
		}
	}
}

// WithSkip exempts calls (for example health checks) from shedding. Applies to
// both server and client interceptors.
// A nil f is ignored.
func WithSkip(f func(ctx context.Context, fullMethod string) bool) Option {
	return func(c *config) {
		if f != nil {
			c.skip = f
		}
	}
}

func newConfig(s shedx.Shedder, opts []Option) *config {
	if s == nil {
		panic("shedxgrpc: nil Shedder")
	}
	c := &config{
		priority:   func(context.Context, string) shedx.Priority { return shedx.PriorityNormal },
		shedCode:   codes.ResourceExhausted,
		classifier: ClassifyError,
	}
	for _, o := range opts {
		if o != nil {
			o(c)
		}
	}
	return c
}

// admit ranks and acquires. It returns the context for the handler, Done, or
// an error to return to the client.
func (c *config) admit(ctx context.Context, s shedx.Shedder, method string) (context.Context, shedx.Done, error) {
	ctx = shedx.WithPriority(ctx, c.priority(ctx, method))
	done, err := s.Acquire(ctx)
	if err != nil {
		if errors.Is(err, shedx.ErrShed) {
			return ctx, nil, status.Error(c.shedCode, err.Error())
		}
		return ctx, nil, status.FromContextError(err).Err()
	}
	return ctx, done, nil
}

// UnaryServerInterceptor sheds unary calls with s. It panics if s is nil.
func UnaryServerInterceptor(s shedx.Shedder, opts ...Option) grpc.UnaryServerInterceptor {
	c := newConfig(s, opts)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if c.skip != nil && c.skip(ctx, info.FullMethod) {
			return handler(ctx, req)
		}
		ctx, done, err := c.admit(ctx, s, info.FullMethod)
		if err != nil {
			return nil, err
		}
		finished := false
		defer func() {
			if !finished {
				done(shedx.Dropped)
			}
		}()
		resp, herr := handler(ctx, req)
		finished = true
		done(c.classifier(herr))
		return resp, herr
	}
}

type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedStream) Context() context.Context { return w.ctx }

// StreamServerInterceptor sheds streaming calls with s; the slot is held for
// the whole stream. It panics if s is nil.
func StreamServerInterceptor(s shedx.Shedder, opts ...Option) grpc.StreamServerInterceptor {
	c := newConfig(s, opts)
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if c.skip != nil && c.skip(ss.Context(), info.FullMethod) {
			return handler(srv, ss)
		}
		ctx, done, err := c.admit(ss.Context(), s, info.FullMethod)
		if err != nil {
			return err
		}
		finished := false
		defer func() {
			if !finished {
				done(shedx.Dropped)
			}
		}()
		herr := handler(srv, &wrappedStream{ServerStream: ss, ctx: ctx})
		finished = true
		done(c.classifier(herr))
		return herr
	}
}

// MetadataPriority reads the priority from the incoming metadata key, using
// shedx.ParsePriority. Missing key gives PriorityNormal.
func MetadataPriority(key string) func(ctx context.Context, fullMethod string) shedx.Priority {
	return func(ctx context.Context, _ string) shedx.Priority {
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return shedx.PriorityNormal
		}
		v := md.Get(key)
		if len(v) == 0 {
			return shedx.PriorityNormal
		}
		return shedx.ParsePriority(v[0])
	}
}

// ClassifyError maps a handler error to an Outcome: nil is Success; Canceled
// is Ignored; ResourceExhausted, Unavailable and DeadlineExceeded are Dropped;
// anything else is Success.
func ClassifyError(err error) shedx.Outcome {
	if err == nil {
		return shedx.Success
	}
	if errors.Is(err, context.Canceled) {
		return shedx.Ignored
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return shedx.Dropped
	}
	switch status.Code(err) {
	case codes.Canceled:
		return shedx.Ignored
	case codes.ResourceExhausted, codes.Unavailable, codes.DeadlineExceeded:
		return shedx.Dropped
	}
	return shedx.Success
}
