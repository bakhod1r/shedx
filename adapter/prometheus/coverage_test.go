package shedxprom

import (
	"context"
	"testing"

	"github.com/bakhod1r/shedx"
	"github.com/prometheus/client_golang/prometheus"
)

func TestOutOfRangeOutcome(t *testing.T) {
	reg := prometheus.NewRegistry()
	s := MustInstrument(reg, "o", shedx.NewConcurrency(1))
	done, err := s.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	done(shedx.Outcome(200))
	expect(t, reg, "shedx_done_total", map[string]string{"outcome": "ignored"}, 1)
}

func TestInstrumentRegisterFailureRollsBack(t *testing.T) {
	reg := prometheus.NewRegistry()
	clash := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "shedx_requests_total", Help: "clash",
		ConstLabels: prometheus.Labels{"limiter": "x"},
	}, []string{"result", "priority"})
	if err := reg.Register(clash); err != nil {
		t.Fatal(err)
	}
	if _, err := Instrument(reg, "x", shedx.NewConcurrency(1)); err == nil {
		t.Fatal("expected register error")
	}
	// The collector registered before the clash must have been rolled back.
	fams, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fams {
		if f.GetName() == "shedx_limit" {
			t.Fatal("stats collector left registered after failed Instrument")
		}
	}
}
