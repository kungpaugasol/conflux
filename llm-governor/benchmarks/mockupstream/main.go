package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

type config struct {
	addr              string
	seed              int64
	latencyMode       string
	latencyFixed      time.Duration
	latencyMedian     time.Duration
	latencySigma      float64
	chunkDelay        time.Duration
	defaultCompletion int
	promptCharsPerTok int
}

type chatRequest struct {
	Model     string        `json:"model"`
	Messages  []chatMessage `json:"messages"`
	Stream    bool          `json:"stream"`
	MaxTokens *int          `json:"max_tokens"`
	Seed      *int64        `json:"seed"`
}

type chatMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

type choiceMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type choice struct {
	Index        int           `json:"index"`
	Message      choiceMessage `json:"message"`
	FinishReason string        `json:"finish_reason"`
}

type completionResponse struct {
	ID      string   `json:"id"`
	Object  string   `json:"object"`
	Created int64    `json:"created"`
	Model   string   `json:"model"`
	Choices []choice `json:"choices"`
	Usage   usage    `json:"usage"`
}

type chunkDelta struct {
	Role    string `json:"role,omitempty"`
	Content string `json:"content,omitempty"`
}

type chunkChoice struct {
	Index        int        `json:"index"`
	Delta        chunkDelta `json:"delta"`
	FinishReason string     `json:"finish_reason"`
}

type chunkResponse struct {
	ID      string        `json:"id,omitempty"`
	Object  string        `json:"object"`
	Created int64         `json:"created,omitempty"`
	Model   string        `json:"model,omitempty"`
	Choices []chunkChoice `json:"choices"`
	Usage   *usage        `json:"usage,omitempty"`
}

func env(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return fallback
}

func envInt(key string, fallback int) int {
	v, err := strconv.Atoi(env(key, strconv.Itoa(fallback)))
	if err != nil || v <= 0 {
		return fallback
	}
	return v
}

func envInt64(key string, fallback int64) int64 {
	v, err := strconv.ParseInt(env(key, strconv.FormatInt(fallback, 10)), 10, 64)
	if err != nil {
		return fallback
	}
	return v
}

func envFloat(key string, fallback float64) float64 {
	v, err := strconv.ParseFloat(env(key, strconv.FormatFloat(fallback, 'f', -1, 64)), 64)
	if err != nil {
		return fallback
	}
	return v
}

func envDuration(key string, fallback time.Duration) time.Duration {
	v, err := time.ParseDuration(env(key, fallback.String()))
	if err != nil || v < 0 {
		return fallback
	}
	return v
}

func loadConfig() config {
	return config{
		addr:              env("MOCK_ADDR", ":8090"),
		seed:              envInt64("MOCK_SEED", 42),
		latencyMode:       strings.ToLower(env("MOCK_LATENCY_MODE", "fixed")),
		latencyFixed:      envDuration("MOCK_LATENCY_FIXED", 10*time.Millisecond),
		latencyMedian:     envDuration("MOCK_LATENCY_LOGNORMAL_MEDIAN", 10*time.Millisecond),
		latencySigma:      envFloat("MOCK_LATENCY_LOGNORMAL_SIGMA", 0.5),
		chunkDelay:        envDuration("MOCK_CHUNK_DELAY", 150*time.Microsecond),
		defaultCompletion: envInt("MOCK_DEFAULT_COMPLETION_TOKENS", 16),
		promptCharsPerTok: envInt("MOCK_PROMPT_CHARS_PER_TOKEN", 4),
	}
}

func (c config) latencyFor(sum [32]byte) time.Duration {
	if c.latencyMode != "lognormal" {
		return c.latencyFixed
	}
	seed := c.seed ^ int64(binary.LittleEndian.Uint64(sum[:8]))
	rng := rand.New(rand.NewSource(seed))
	median := float64(c.latencyMedian) / float64(time.Second)
	seconds := median * math.Exp(c.latencySigma*rng.NormFloat64())
	return time.Duration(seconds * float64(time.Second))
}

func payloadHash(req chatRequest, seed int64) [32]byte {
	h := sha256.New()
	fmt.Fprintf(h, "seed=%d;model=%s;stream=%t;", seed, req.Model, req.Stream)
	if req.MaxTokens != nil {
		fmt.Fprintf(h, "max_tokens=%d;", *req.MaxTokens)
	}
	for _, m := range req.Messages {
		fmt.Fprintf(h, "role=%s;content=%s;", m.Role, m.Content)
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func promptTokens(messages []chatMessage, charsPerToken int) int {
	if charsPerToken <= 0 {
		charsPerToken = 4
	}
	n := 0
	for _, m := range messages {
		var s string
		if err := json.Unmarshal(m.Content, &s); err == nil {
			n += len(s)
			continue
		}
		n += len(m.Content)
	}
	tokens := (n + charsPerToken - 1) / charsPerToken
	if tokens < 1 {
		tokens = 1
	}
	return tokens
}

func completionTokens(req chatRequest, fallback int) int {
	if req.MaxTokens != nil && *req.MaxTokens > 0 {
		return *req.MaxTokens
	}
	return fallback
}

func tokenText(sum [32]byte, index, total int) string {
	b := sum[(index+int(sum[0]))%len(sum)]
	return fmt.Sprintf("t%02x%d ", b, index%10)
}

func completionText(sum [32]byte, total int) string {
	var b strings.Builder
	for i := 0; i < total; i++ {
		b.WriteString(tokenText(sum, i, total))
	}
	return b.String()
}

func completionID(sum [32]byte) string {
	return fmt.Sprintf("chatcmpl-bench-%x", sum[:8])
}

func createdTS(sum [32]byte) int64 {
	return 1700000000 + int64(binary.LittleEndian.Uint32(sum[:4])%1000000)
}

type server struct {
	cfg config
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/healthz":
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
		return
	case "/v1/chat/completions", "/chat/completions":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		s.handleChat(w, r)
		return
	default:
		http.NotFound(w, r)
	}
}

func (s *server) handleChat(w http.ResponseWriter, r *http.Request) {
	var req chatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":{"message":"invalid json"}}`, http.StatusBadRequest)
		return
	}
	seed := s.cfg.seed
	if req.Seed != nil {
		seed = *req.Seed
	}
	sum := payloadHash(req, seed)
	latency := s.cfg.latencyFor(sum)
	if !sleepCtx(r, latency) {
		return
	}
	completion := completionTokens(req, s.cfg.defaultCompletion)
	pt := promptTokens(req.Messages, s.cfg.promptCharsPerTok)
	u := usage{PromptTokens: pt, CompletionTokens: completion, TotalTokens: pt + completion}
	id := completionID(sum)
	created := createdTS(sum)
	if !req.Stream {
		resp := completionResponse{
			ID:      id,
			Object:  "chat.completion",
			Created: created,
			Model:   req.Model,
			Choices: []choice{{
				Index:        0,
				Message:      choiceMessage{Role: "assistant", Content: completionText(sum, completion)},
				FinishReason: "stop",
			}},
			Usage: u,
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	flusher, _ := w.(http.Flusher)
	writeEvent := func(v any) bool {
		data, err := json.Marshal(v)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return false
		}
		if flusher != nil {
			flusher.Flush()
		}
		return true
	}
	for i := 0; i < completion; i++ {
		if i > 0 && s.cfg.chunkDelay > 0 {
			if !sleepCtx(r, s.cfg.chunkDelay) {
				return
			}
		}
		role := ""
		if i == 0 {
			role = "assistant"
		}
		finish := ""
		if i == completion-1 {
			finish = "stop"
		}
		chunk := chunkResponse{
			ID:      id,
			Object:  "chat.completion.chunk",
			Created: created,
			Model:   req.Model,
			Choices: []chunkChoice{{
				Index:        0,
				Delta:        chunkDelta{Role: role, Content: tokenText(sum, i, completion)},
				FinishReason: finish,
			}},
		}
		if !writeEvent(chunk) {
			return
		}
	}
	uCopy := u
	if !writeEvent(chunkResponse{
		ID:      id,
		Object:  "chat.completion.chunk",
		Created: created,
		Model:   req.Model,
		Usage:   &uCopy,
	}) {
		return
	}
	if _, err := fmt.Fprint(w, "data: [DONE]\n\n"); err != nil {
		return
	}
	if flusher != nil {
		flusher.Flush()
	}
}

func sleepCtx(r *http.Request, d time.Duration) bool {
	if d <= 0 {
		select {
		case <-r.Context().Done():
			return false
		default:
			return true
		}
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-r.Context().Done():
		return false
	case <-timer.C:
		return true
	}
}

func main() {
	cfg := loadConfig()
	srv := &http.Server{
		Addr:              cfg.addr,
		Handler:           &server{cfg: cfg},
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      120 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Printf("mock upstream listening addr=%s latency_mode=%s fixed=%s median=%s sigma=%.3f chunk_delay=%s completion=%d seed=%d",
		cfg.addr, cfg.latencyMode, cfg.latencyFixed, cfg.latencyMedian, cfg.latencySigma, cfg.chunkDelay, cfg.defaultCompletion, cfg.seed)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
