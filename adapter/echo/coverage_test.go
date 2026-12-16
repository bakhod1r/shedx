package shedxecho

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bakhod1r/shedx"
	"github.com/labstack/echo/v5"
)

// plainWriter hides any Unwrap method, so echo.UnwrapResponse fails.
type plainWriter struct{ http.ResponseWriter }

func TestStatusOfNonUnwrappableResponse(t *testing.T) {
	var got int
	cfg := Config{Classify: func(status int, _ error) shedx.Outcome {
		got = status
		return shedx.Success
	}}
	e := echo.New()
	e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			c.SetResponse(plainWriter{c.Response()})
			return next(c)
		}
	})
	e.Use(New(&fakeShedder{}, cfg))
	e.GET("/", func(c *echo.Context) error { return nil })
	e.ServeHTTP(httptest.NewRecorder(), get())
	if got != http.StatusOK {
		t.Fatalf("status %d, want 200", got)
	}
}
