package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

const (
	histMinUs = 1
	histMaxUs = 120_000_000
	histSig   = 3
)

type histogram struct {
	h *hdr.Histogram
}

func newHistogram() *histogram {
	return &histogram{h: hdr.New(histMinUs, histMaxUs, histSig)}
}

func (h *histogram) record(d time.Duration) {
	if h == nil || h.h == nil {
		return
	}
	us := d.Microseconds()
	if us < histMinUs {
		us = histMinUs
	}
	if us > histMaxUs {
		us = histMaxUs
	}
	_ = h.h.RecordValue(us)
}

func (h *histogram) summary() map[string]any {
	if h == nil || h.h == nil || h.h.TotalCount() == 0 {
		return map[string]any{"count": 0}
	}
	usToMs := func(v float64) float64 { return round(v/1000.0, 4) }
	return map[string]any{
		"count":   h.h.TotalCount(),
		"min_ms":  usToMs(float64(h.h.Min())),
		"mean_ms": usToMs(h.h.Mean()),
		"p50_ms":  usToMs(float64(h.h.ValueAtQuantile(50))),
		"p90_ms":  usToMs(float64(h.h.ValueAtQuantile(90))),
		"p99_ms":  usToMs(float64(h.h.ValueAtQuantile(99))),
		"p999_ms": usToMs(float64(h.h.ValueAtQuantile(99.9))),
		"max_ms":  usToMs(float64(h.h.Max())),
	}
}

func round(v float64, digits int) float64 {
	p := math.Pow(10, float64(digits))
	return math.Round(v*p) / p
}

type collector struct {
	mu sync.Mutex

	scheduled  int64
	started    int64
	completed  int64
	successful int64
	failed     int64
	dropped    int64
	queued     int64

	dropReasons map[string]int64
	errors      map[string]int64
	statuses    map[string]int64
	models      map[string]int64
	repeats     int64

	latency      *histogram
	ttft         *histogram
	gap          *histogram
	queueWait    *histogram
	streamChunks int64
	streamReqs   int64
	bytesRead    int64
}

func newCollector() *collector {
	return &collector{
		dropReasons: map[string]int64{},
		errors:      map[string]int64{},
		statuses:    map[string]int64{},
		models:      map[string]int64{},
		latency:     newHistogram(),
		ttft:        newHistogram(),
		gap:         newHistogram(),
		queueWait:   newHistogram(),
	}
}

func (c *collector) incDrop(reason string) {
	c.mu.Lock()
	c.dropped++
	c.dropReasons[reason]++
	c.mu.Unlock()
}

func (c *collector) addErr(kind string) {
	c.mu.Lock()
	c.failed++
	c.errors[kind]++
	c.mu.Unlock()
}

type workItem struct {
	sample     sample
	intendedAt time.Time
	collector  *collector
}

type phaseState struct {
	collector *collector
	scheduled atomic.Int64
	active    atomic.Int64
	wg        sync.WaitGroup
	startedAt time.Time
	duration  time.Duration
}

type runner struct {
	cfg      config
	client   *http.Client
	workload workload
	queue    chan workItem
	phase    atomic.Pointer[phaseState]
}

type config struct {
	url          string
	mode         string
	rps          float64
	duration     time.Duration
	warmup       time.Duration
	concurrency  int
	maxQueue     int
	queueTimeout time.Duration
	seed         int64
	workload     string
	model        string
	modelCycle   string
	repeatRate   float64
	fixture      string
	apiKey       string
	timeout      time.Duration
	output       string
	label        string
	drainTimeout time.Duration
}

func main() {
	var cfg config
	flag.StringVar(&cfg.url, "url", "", "target chat completions URL")
	flag.StringVar(&cfg.mode, "mode", "constant", "arrival mode: constant|poisson")
	flag.Float64Var(&cfg.rps, "rps", 10, "target arrivals per second")
	flag.DurationVar(&cfg.duration, "duration", 2*time.Second, "measurement duration")
	flag.DurationVar(&cfg.warmup, "warmup", 500*time.Millisecond, "discarded warmup duration")
	flag.IntVar(&cfg.concurrency, "concurrency", 256, "maximum in-flight requests")
	flag.IntVar(&cfg.maxQueue, "max-queue", 2048, "bounded pending arrival queue capacity")
	flag.DurationVar(&cfg.queueTimeout, "queue-timeout", 2*time.Second, "max wait from scheduled arrival before drop")
	flag.Int64Var(&cfg.seed, "seed", 1, "deterministic seed")
	flag.StringVar(&cfg.workload, "workload", "w1", "workload: w1|w2|w3|w4|w4-seed|w5")
	flag.StringVar(&cfg.model, "model", "standard", "single request model")
	flag.StringVar(&cfg.modelCycle, "model-cycle", "", "comma-separated model cycle")
	flag.Float64Var(&cfg.repeatRate, "repeat-rate", 0, "W3 exact repeat rate (0..1)")
	flag.StringVar(&cfg.fixture, "fixture", "", "fixture path for W3 or W4")
	flag.StringVar(&cfg.apiKey, "api-key", "", "optional Bearer API key")
	flag.DurationVar(&cfg.timeout, "timeout", 30*time.Second, "per-request timeout")
	flag.StringVar(&cfg.output, "output", "", "output JSON path (stdout if empty)")
	flag.StringVar(&cfg.label, "label", "", "label embedded in output JSON")
	flag.DurationVar(&cfg.drainTimeout, "drain-timeout", 30*time.Second, "max drain wait after measurement")
	flag.Parse()

	if strings.TrimSpace(cfg.url) == "" {
		fmt.Fprintln(os.Stderr, "loadgen: -url is required")
		os.Exit(2)
	}
	if cfg.concurrency <= 0 {
		fmt.Fprintln(os.Stderr, "loadgen: -concurrency must be positive")
		os.Exit(2)
	}
	if cfg.maxQueue <= 0 {
		fmt.Fprintln(os.Stderr, "loadgen: -max-queue must be positive")
		os.Exit(2)
	}
	if cfg.mode != "constant" && cfg.mode != "poisson" {
		fmt.Fprintln(os.Stderr, "loadgen: -mode must be constant or poisson")
		os.Exit(2)
	}
	models := parseModels(cfg.modelCycle, cfg.model)
	wl, err := newWorkload(cfg.workload, models, cfg.seed, cfg.repeatRate, cfg.fixture)
	if err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(2)
	}
	if strings.EqualFold(cfg.workload, "w4-seed") {
		if err := runSeed(cfg, wl); err != nil {
			fmt.Fprintln(os.Stderr, "loadgen seed:", err)
			os.Exit(1)
		}
		return
	}
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          cfg.concurrency * 2,
		MaxIdleConnsPerHost:   cfg.concurrency * 2,
		MaxConnsPerHost:       0,
		IdleConnTimeout:       90 * time.Second,
		ExpectContinueTimeout: time.Second,
		DisableCompression:    true,
		ForceAttemptHTTP2:     false,
	}
	client := &http.Client{Transport: transport, Timeout: cfg.timeout}
	r := &runner{
		cfg:      cfg,
		client:   client,
		workload: wl,
		queue:    make(chan workItem, cfg.maxQueue),
	}
	for i := 0; i < cfg.concurrency; i++ {
		go r.worker()
	}
	if cfg.warmup > 0 {
		warm := newCollector()
		r.runPhase(warm, cfg.warmup)
	}
	measure := newCollector()
	started := time.Now().UTC()
	r.runPhase(measure, cfg.duration)
	finished := time.Now().UTC()

	out := map[string]any{
		"tool":               "loadgen",
		"version":            "phase8-v1",
		"label":              cfg.label,
		"target_url":         cfg.url,
		"workload":           cfg.workload,
		"arrival_mode":       cfg.mode,
		"target_rps":         cfg.rps,
		"duration_seconds":   cfg.duration.Seconds(),
		"warmup_seconds":     cfg.warmup.Seconds(),
		"concurrency_limit":  cfg.concurrency,
		"max_queue":          cfg.maxQueue,
		"queue_timeout_ms":   cfg.queueTimeout.Seconds() * 1000,
		"seed":               cfg.seed,
		"models":             models,
		"repeat_rate_target": cfg.repeatRate,
		"started_at":         started.Format(time.RFC3339Nano),
		"finished_at":        finished.Format(time.RFC3339Nano),
	}
	measure.mu.Lock()
	diff := finished.Sub(started).Seconds()
	achieved := 0.0
	wallThroughput := 0.0
	if cfg.duration > 0 {
		achieved = float64(measure.completed) / cfg.duration.Seconds()
	} else if diff > 0 {
		achieved = float64(measure.completed) / diff
	}
	if diff > 0 {
		wallThroughput = float64(measure.completed) / diff
	}
	startedCount := measure.started
	failed := measure.failed
	dropped := measure.dropped
	scheduled := measure.scheduled
	repeatFrac := 0.0
	if measure.scheduled > 0 {
		repeatFrac = float64(measure.repeats) / float64(measure.scheduled)
	}
	reqErrRate := 0.0
	if startedCount > 0 {
		reqErrRate = float64(failed) / float64(startedCount)
	}
	dropRate := 0.0
	lossRate := 0.0
	if scheduled > 0 {
		dropRate = float64(dropped) / float64(scheduled)
		lossRate = float64(failed+dropped) / float64(scheduled)
	}
	out["scheduled_arrivals"] = scheduled
	out["started_requests"] = measure.started
	out["completed_requests"] = measure.completed
	out["successful_responses"] = measure.successful
	out["failed_responses"] = measure.failed
	out["dropped_arrivals"] = measure.dropped
	out["queued_arrivals"] = measure.queued
	out["drop_reasons"] = copyIntMap(measure.dropReasons)
	out["error_taxonomy"] = copyIntMap(measure.errors)
	out["responses_by_status"] = copyIntMap(measure.statuses)
	out["model_counts"] = copyIntMap(measure.models)
	out["observed_repeat_fraction"] = round(repeatFrac, 4)
	out["achieved_rps"] = round(achieved, 3)
	out["completed_per_wall_second"] = round(wallThroughput, 3)
	out["request_error_rate"] = round(reqErrRate, 6)
	out["drop_rate"] = round(dropRate, 6)
	out["loss_rate"] = round(lossRate, 6)
	out["latency_ms"] = measure.latency.summary()
	out["ttft_ms"] = measure.ttft.summary()
	out["inter_chunk_gap_ms"] = measure.gap.summary()
	out["queue_wait_ms"] = measure.queueWait.summary()
	out["bytes_read"] = measure.bytesRead
	if measure.streamReqs > 0 {
		out["stream_chunk_count"] = map[string]any{
			"requests": measure.streamReqs,
			"total":    measure.streamChunks,
			"mean":     round(float64(measure.streamChunks)/float64(measure.streamReqs), 2),
		}
	}
	measure.mu.Unlock()

	writeJSON(cfg.output, out)
}

func copyIntMap(in map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func writeJSON(path string, payload any) {
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, "loadgen: marshal:", err)
		os.Exit(1)
	}
	data = append(data, '\n')
	if path == "" {
		_, _ = os.Stdout.Write(data)
		return
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, "loadgen: write:", err)
		os.Exit(1)
	}
}

func (r *runner) runPhase(collector *collector, duration time.Duration) {
	st := &phaseState{collector: collector, duration: duration}
	st.startedAt = time.Now()
	r.phase.Store(st)
	defer func() {
		r.phase.Store(nil)
	}()
	interval := time.Duration(0)
	if r.cfg.rps > 0 {
		interval = time.Duration(float64(time.Second) / r.cfg.rps)
	}
	rng := rand.New(rand.NewSource(r.cfg.seed ^ int64(duration/time.Millisecond) ^ 0x9e3779b9))
	start := time.Now()
	end := start.Add(duration)
	nextAt := start
	if r.cfg.rps <= 0 {
		time.Sleep(duration)
	} else {
		for {
			now := time.Now()
			if !now.Before(end) && !nextAt.Before(end) {
				break
			}
			if nextAt.After(now) {
				d := time.Until(nextAt)
				remaining := time.Until(end)
				if remaining <= 0 {
					break
				}
				if d > remaining {
					time.Sleep(remaining)
					break
				}
				timer := time.NewTimer(d)
				<-timer.C
				continue
			}
			for !nextAt.After(now) && nextAt.Before(end) {
				r.emit(st, nextAt)
				if r.cfg.mode == "poisson" {
					delta := rng.ExpFloat64() / r.cfg.rps
					nextAt = nextAt.Add(time.Duration(delta * float64(time.Second)))
				} else {
					nextAt = nextAt.Add(interval)
				}
			}
			if !time.Now().Before(end) {
				break
			}
		}
	}
	if !waitTimeout(&st.wg, r.cfg.drainTimeout) {
		fmt.Fprintf(os.Stderr, "loadgen: drain timeout after %.1fs\n", r.cfg.drainTimeout.Seconds())
		os.Exit(1)
	}
	collector.mu.Lock()
	collector.scheduled = st.scheduled.Load()
	collector.mu.Unlock()
}

func waitTimeout(wg *sync.WaitGroup, timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

func (r *runner) emit(st *phaseState, intendedAt time.Time) {
	s := r.workload.Next()
	st.scheduled.Add(1)
	st.collector.mu.Lock()
	st.collector.scheduled++
	if s.Repeat {
		st.collector.repeats++
	}
	st.collector.mu.Unlock()
	item := workItem{sample: s, intendedAt: intendedAt, collector: st.collector}
	queued := st.active.Load() >= int64(r.cfg.concurrency) || len(r.queue) > 0
	select {
	case r.queue <- item:
		st.wg.Add(1)
		if queued {
			st.collector.mu.Lock()
			st.collector.queued++
			st.collector.mu.Unlock()
		}
	default:
		st.collector.incDrop("queue_full")
	}
}

func (r *runner) worker() {
	for item := range r.queue {
		st := r.phase.Load()
		if st != nil {
			st.active.Add(1)
		}
		r.process(item)
		if st != nil {
			st.active.Add(-1)
		}
		if st != nil {
			st.wg.Done()
		}
	}
}

type apiMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type apiRequest struct {
	Model       string       `json:"model"`
	Messages    []apiMessage `json:"messages"`
	Stream      bool         `json:"stream"`
	Temperature float64      `json:"temperature"`
	MaxTokens   int          `json:"max_tokens"`
}

func buildBody(s sample) ([]byte, error) {
	req := apiRequest{
		Model:       s.Model,
		Messages:    []apiMessage{{Role: "user", Content: s.Prompt}},
		Stream:      s.Stream,
		Temperature: 0,
		MaxTokens:   s.MaxTokens,
	}
	return json.Marshal(req)
}

func (r *runner) process(item workItem) {
	col := item.collector
	queueWait := time.Since(item.intendedAt)
	if queueWait > r.cfg.queueTimeout {
		col.mu.Lock()
		col.queueWait.record(queueWait)
		col.mu.Unlock()
		col.incDrop("queue_timeout")
		return
	}
	startSend := time.Now()
	col.mu.Lock()
	col.started++
	col.queueWait.record(queueWait)
	col.models[item.sample.Model]++
	col.mu.Unlock()

	body, err := buildBody(item.sample)
	if err != nil {
		col.addErr("encode_error")
		return
	}
	ctxTimeout := r.cfg.timeout
	ctx, cancel := contextWithTimeout(ctxTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.cfg.url, bytes.NewReader(body))
	if err != nil {
		col.addErr("request_build_error")
		col.mu.Lock()
		col.completed++
		col.mu.Unlock()
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if r.cfg.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+r.cfg.apiKey)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		col.mu.Lock()
		col.completed++
		col.latency.record(time.Since(item.intendedAt))
		col.mu.Unlock()
		col.addErr(classifyTransportError(err))
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		n, _ := io.Copy(io.Discard, resp.Body)
		elapsed := time.Since(item.intendedAt)
		col.mu.Lock()
		col.completed++
		col.latency.record(elapsed)
		col.bytesRead += n
		col.statuses[fmt.Sprintf("%d", resp.StatusCode)]++
		col.mu.Unlock()
		col.addErr(fmt.Sprintf("http_%d", resp.StatusCode))
		return
	}
	if item.sample.Stream {
		r.readStream(item, resp.Body, startSend)
		return
	}
	n, readErr := io.Copy(io.Discard, resp.Body)
	elapsed := time.Since(item.intendedAt)
	col.mu.Lock()
	col.completed++
	col.latency.record(elapsed)
	col.bytesRead += n
	col.statuses[fmt.Sprintf("%d", resp.StatusCode)]++
	col.mu.Unlock()
	if readErr != nil {
		col.addErr(classifyTransportError(readErr))
		return
	}
	col.mu.Lock()
	col.successful++
	col.mu.Unlock()
}

func contextWithTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

func classifyTransportError(err error) string {
	if err == nil {
		return "unknown"
	}
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return "timeout"
	}
	return "connection_error"
}

type chunkJSON struct {
	Choices []struct {
		Delta struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"delta"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage json.RawMessage `json:"usage"`
}

func (r *runner) readStream(item workItem, body io.Reader, startSend time.Time) {
	col := item.collector
	reader := bufio.NewReaderSize(body, 32*1024)
	var firstContentAt time.Time
	var lastContentAt time.Time
	chunkCount := int64(0)
	sawDone := false
	readBytes := int64(0)
	sawData := false
	for {
		line, err := reader.ReadBytes('\n')
		readBytes += int64(len(line))
		trimmed := strings.TrimSpace(string(line))
		if strings.HasPrefix(trimmed, "data:") {
			payload := strings.TrimSpace(strings.TrimPrefix(trimmed, "data:"))
			if payload == "[DONE]" {
				sawDone = true
				break
			}
			sawData = true
			var chunk chunkJSON
			if json.Unmarshal([]byte(payload), &chunk) == nil {
				for _, choice := range chunk.Choices {
					if choice.Delta.Content != "" {
						now := time.Now()
						if firstContentAt.IsZero() {
							firstContentAt = now
							col.mu.Lock()
							col.ttft.record(firstContentAt.Sub(item.intendedAt))
							col.mu.Unlock()
						} else {
							col.mu.Lock()
							col.gap.record(now.Sub(lastContentAt))
							col.mu.Unlock()
						}
						lastContentAt = now
						chunkCount++
					}
				}
			}
		}
		if err != nil {
			if err == io.EOF {
				break
			}
			col.mu.Lock()
			col.completed++
			col.latency.record(time.Since(item.intendedAt))
			col.bytesRead += readBytes
			col.mu.Unlock()
			col.addErr(classifyTransportError(err))
			return
		}
	}
	elapsed := time.Since(item.intendedAt)
	col.mu.Lock()
	col.completed++
	col.latency.record(elapsed)
	col.bytesRead += readBytes
	col.streamReqs++
	col.streamChunks += chunkCount
	col.mu.Unlock()
	if !sawData || !sawDone || chunkCount == 0 {
		col.addErr("invalid_response")
		return
	}
	col.mu.Lock()
	col.successful++
	col.mu.Unlock()
}

func runSeed(cfg config, wl workload) error {
	data, err := os.ReadFile(cfg.fixture)
	if err != nil {
		return err
	}
	var fx paraphraseFixture
	if err := json.Unmarshal(data, &fx); err != nil {
		return err
	}
	transport := &http.Transport{
		Proxy:               nil,
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 64,
		DisableCompression:  true,
	}
	client := &http.Client{Transport: transport, Timeout: cfg.timeout}
	models := parseModels(cfg.modelCycle, cfg.model)
	sem := make(chan struct{}, 1)
	var wg sync.WaitGroup
	var mu sync.Mutex
	okCount, errCount := 0, 0
	var firstErr error
	for i := range fx.Pairs {
		pair := fx.Pairs[i]
		model := models[i%len(models)]
		wg.Add(1)
		sem <- struct{}{}
		go func(p paraphrasePair, m string) {
			defer wg.Done()
			defer func() { <-sem }()
			s := sample{Prompt: p.Base, Model: m, MaxTokens: 16}
			body, err := buildBody(s)
			if err != nil {
				mu.Lock()
				errCount++
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return
			}
			req, err := http.NewRequest(http.MethodPost, cfg.url, bytes.NewReader(body))
			if err != nil {
				mu.Lock()
				errCount++
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return
			}
			req.Header.Set("Content-Type", "application/json")
			if cfg.apiKey != "" {
				req.Header.Set("Authorization", "Bearer "+cfg.apiKey)
			}
			resp, err := client.Do(req)
			if err != nil {
				mu.Lock()
				errCount++
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			mu.Lock()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				okCount++
			} else {
				errCount++
				if firstErr == nil {
					firstErr = fmt.Errorf("seed status %d", resp.StatusCode)
				}
			}
			mu.Unlock()
		}(pair, model)
	}
	wg.Wait()
	if errCount > 0 {
		return fmt.Errorf("%d seed requests failed: %v", errCount, firstErr)
	}
	fmt.Fprintf(os.Stderr, "loadgen: seeded %d paraphrase bases (models=%v)\n", okCount, models)
	_ = wl
	return nil
}

func sortStringInts(m map[string]int64) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
