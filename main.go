package main

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"log"
	"math"
	"net/http"
	_ "net/http/pprof"
	"os"
	"strings"
	"sync"
	"time"
)

const windowSize = 50

type Event struct {
	Timestamp time.Time `json:"timestamp"`
	DeviceID  string    `json:"device_id"`
	CPU       float64   `json:"cpu"`
	RPS       float64   `json:"rps"`
}
type Result struct {
	Event      Event   `json:"event"`
	AverageCPU float64 `json:"average_cpu"`
	AverageRPS float64 `json:"average_rps"`
	Anomaly    bool    `json:"anomaly"`
	ZScore     float64 `json:"z_score"`
}
type sample struct{ cpu, rps float64 }
type Analyzer struct {
	mu     sync.Mutex
	points []sample
}

func (a *Analyzer) Add(e Event) Result {
	a.mu.Lock()
	defer a.mu.Unlock()
	meanCPU, sdCPU := stats(a.points, func(s sample) float64 { return s.cpu })
	meanRPS, sdRPS := stats(a.points, func(s sample) float64 { return s.rps })
	zCPU, zRPS := 0.0, 0.0
	if sdCPU > 0 {
		zCPU = math.Abs(e.CPU-meanCPU) / sdCPU
	} else if len(a.points) > 0 && e.CPU != meanCPU {
		zCPU = 1e6
	}
	if sdRPS > 0 {
		zRPS = math.Abs(e.RPS-meanRPS) / sdRPS
	} else if len(a.points) > 0 && e.RPS != meanRPS {
		zRPS = 1e6
	}
	out := Result{Event: e, AverageCPU: meanCPU, AverageRPS: meanRPS, Anomaly: len(a.points) >= 5 && (zCPU > 2 || zRPS > 2), ZScore: math.Max(zCPU, zRPS)}
	a.points = append(a.points, sample{e.CPU, e.RPS})
	if len(a.points) > windowSize {
		a.points = a.points[len(a.points)-windowSize:]
	}
	return out
}
func stats(in []sample, field func(sample) float64) (float64, float64) {
	if len(in) == 0 {
		return 0, 0
	}
	sum := 0.0
	for _, s := range in {
		sum += field(s)
	}
	mean := sum / float64(len(in))
	v := 0.0
	for _, s := range in {
		d := field(s) - mean
		v += d * d
	}
	return mean, math.Sqrt(v / float64(len(in)))
}

type job struct {
	event Event
	done  chan Result
}
type Server struct {
	analyzersMu sync.Mutex
	analyzers   map[string]*Analyzer
	redis       *redis.Client
	jobs        chan job
}

var (
	requests  = prometheus.NewCounter(prometheus.CounterOpts{Name: "stream_requests_total", Help: "Events accepted"})
	anomalies = prometheus.NewCounter(prometheus.CounterOpts{Name: "stream_anomalies_total", Help: "Anomalies detected"})
	latency   = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "stream_request_duration_seconds", Help: "HTTP request duration", Buckets: prometheus.DefBuckets})
)

func newServer(client *redis.Client) *Server {
	prometheus.MustRegister(requests, anomalies, latency)
	s := &Server{analyzers: make(map[string]*Analyzer), redis: client, jobs: make(chan job, 4096)}
	go s.worker()
	return s
}

func (s *Server) analyzerFor(deviceID string) *Analyzer {
	s.analyzersMu.Lock()
	defer s.analyzersMu.Unlock()
	if s.analyzers[deviceID] == nil {
		s.analyzers[deviceID] = &Analyzer{}
	}
	return s.analyzers[deviceID]
}

func (s *Server) worker() {
	for j := range s.jobs {
		r := s.analyzerFor(j.event.DeviceID).Add(j.event)
		if s.redis != nil {
			b, _ := json.Marshal(r)
			ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			_ = s.redis.Set(ctx, "latest:"+j.event.DeviceID, b, time.Minute).Err()
			cancel()
		}
		if r.Anomaly {
			anomalies.Inc()
		}
		j.done <- r
	}
}
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() { latency.Observe(time.Since(start).Seconds()) }()
	if strings.HasPrefix(r.URL.Path, "/debug/pprof/") {
		http.DefaultServeMux.ServeHTTP(w, r)
		return
	}
	switch r.URL.Path {
	case "/health":
		w.Write([]byte("ok\n"))
	case "/metrics":
		promhttp.Handler().ServeHTTP(w, r)
	case "/analyze":
		s.analyze(w, r)
	case "/latest":
		s.latest(w, r)
	default:
		http.NotFound(w, r)
	}
}
func (s *Server) analyze(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", 405)
		return
	}
	var e Event
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	d.DisallowUnknownFields()
	if err := d.Decode(&e); err != nil {
		http.Error(w, "invalid event", 400)
		return
	}
	if e.DeviceID == "" || math.IsNaN(e.CPU) || math.IsInf(e.CPU, 0) || e.CPU < 0 || e.CPU > 100 || math.IsNaN(e.RPS) || math.IsInf(e.RPS, 0) || e.RPS < 0 {
		http.Error(w, "device_id, cpu (0..100) and non-negative rps are required", 400)
		return
	}
	if e.Timestamp.IsZero() {
		e.Timestamp = time.Now().UTC()
	}
	done := make(chan Result, 1)
	select {
	case s.jobs <- job{e, done}:
	case <-r.Context().Done():
		return
	default:
		http.Error(w, "busy", 503)
		return
	}
	select {
	case out := <-done:
		requests.Inc()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(out)
	case <-r.Context().Done():
		return
	case <-time.After(2 * time.Second):
		http.Error(w, "analysis timeout", 504)
	}
}
func (s *Server) latest(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("device_id")
	if id == "" {
		http.Error(w, "device_id required", 400)
		return
	}
	if s.redis == nil {
		http.Error(w, "cache unavailable", 503)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
	defer cancel()
	b, err := s.redis.Get(ctx, "latest:"+id).Bytes()
	if errors.Is(err, redis.Nil) {
		http.NotFound(w, r)
		return
	}
	if err != nil {
		http.Error(w, "cache unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}
func main() {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	client := redis.NewClient(&redis.Options{Addr: addr, PoolSize: 64, MinIdleConns: 8})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	err := client.Ping(ctx).Err()
	cancel()
	if err != nil {
		log.Fatalf("Redis is required: %v", err)
	}
	srv := &http.Server{Addr: ":8080", Handler: newServer(client), ReadHeaderTimeout: 2 * time.Second, IdleTimeout: 30 * time.Second}
	log.Println("stream service listening on :8080")
	log.Fatal(srv.ListenAndServe())
}
