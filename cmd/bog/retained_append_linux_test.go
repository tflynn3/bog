package main

import (
	"testing"
	"time"
)

func TestAutomaticCheckpointBurstGrace(t *testing.T) {
	start := time.Now()
	for _, tc := range []struct {
		name          string
		elapsed       time.Duration
		overThreshold bool
		busy          bool
		want          bool
	}{
		{"still ingesting", maintenanceBurstGrace / 2, true, true, false},
		{"sustained ingest", maintenanceBurstGrace, true, true, true},
		{"tail quiet or at hard limit", time.Millisecond, true, false, true},
		{"below threshold", maintenanceBurstGrace, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var idle idleObservation
			if idle.thresholdDue(start, true, true) {
				t.Fatal("checkpoint interrupted the start of the burst")
			}
			if got := idle.thresholdDue(start.Add(tc.elapsed), tc.overThreshold, tc.busy); got != tc.want {
				t.Fatalf("checkpoint due = %t, want %t", got, tc.want)
			}
		})
	}
}
