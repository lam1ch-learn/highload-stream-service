package main

import (
	"encoding/json"
	"testing"
	"time"
)

func TestRollingAverageAndAnomaly(t *testing.T) {
	a := &Analyzer{}
	for i := 0; i < 20; i++ {
		r := a.Add(Event{Timestamp: time.Now(), DeviceID: "d", CPU: 20, RPS: 100})
		if r.Anomaly {
			t.Fatalf("normal event %d marked anomalous", i)
		}
	}
	out := a.Add(Event{DeviceID: "d", CPU: 90, RPS: 900})
	if !out.Anomaly {
		t.Fatal("large deviation was not detected")
	}
	if out.AverageCPU != 20 || out.AverageRPS != 100 {
		t.Fatalf("unexpected rolling means: %+v", out)
	}
	if _, err := json.Marshal(out); err != nil {
		t.Fatalf("anomaly result must be valid JSON: %v", err)
	}
}
func TestWindowKeepsLastFiftySamples(t *testing.T) {
	a := &Analyzer{}
	for i := 0; i < 60; i++ {
		a.Add(Event{CPU: float64(i), RPS: float64(i)})
	}
	if len(a.points) != windowSize {
		t.Fatalf("window size=%d", len(a.points))
	}
	if a.points[0].cpu != 10 {
		t.Fatalf("oldest point=%v, want 10", a.points[0].cpu)
	}
}

func TestAnalyzerStateIsSeparatePerDevice(t *testing.T) {
	s := &Server{analyzers: make(map[string]*Analyzer)}
	for i := 0; i < 10; i++ {
		s.analyzerFor("device-a").Add(Event{CPU: 20, RPS: 100})
	}
	first := s.analyzerFor("device-b").Add(Event{CPU: 95, RPS: 900})
	if first.Anomaly {
		t.Fatal("first event from a new device must not use another device's history")
	}
}
