package integration

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const (
	keyIngestA  = "integration-ingest-a-key"
	keyApproveA = "integration-approve-a-key"
	keyReadA    = "integration-read-a-key"
	keyDualA    = "integration-dual-a-key"
	keyIngestB  = "integration-ingest-b-key"
	keyReadB    = "integration-read-b-key"
)

var (
	gatewayBinary string
	gatewayRoot   string
)

func repoRoot(t testing.TB) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	root, err := filepath.Abs(filepath.Join(wd, "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func TestMain(m *testing.M) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	gatewayRoot = root
	dir, err := os.MkdirTemp("", "conflux-integration-gateway-*")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	gatewayBinary = filepath.Join(dir, "gateway")
	build := exec.Command("go", "build", "-o", gatewayBinary, "./cmd/gateway")
	build.Dir = filepath.Join(root, "services", "gateway-go")
	if out, err := build.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "gateway build failed: %v\n%s\n", err, out)
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func freePort(t testing.TB) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func sha256Hex(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func cleanEnv(overrides map[string]string, blockedPrefixes ...string) []string {
	env := make([]string, 0, len(os.Environ())+len(overrides))
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		blocked := false
		for _, prefix := range blockedPrefixes {
			if strings.HasPrefix(key, prefix) {
				blocked = true
				break
			}
		}
		if !blocked {
			env = append(env, entry)
		}
	}
	for key, value := range overrides {
		env = append(env, key+"="+value)
	}
	return env
}

func waitForHealth(t testing.TB, url string, logs *lockedBuffer, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 500 * time.Millisecond}
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s:\n%s", url, logs.String())
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type processHandle struct {
	cmd   *exec.Cmd
	logs  *lockedBuffer
	once  sync.Once
	done  chan error
	state atomic.Bool
}

func startProcess(t testing.TB, name, dir string, env []string, args ...string) *processHandle {
	t.Helper()
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Dir = dir
	cmd.Env = env
	logs := &lockedBuffer{}
	cmd.Stdout = logs
	cmd.Stderr = logs
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", name, err)
	}
	handle := &processHandle{cmd: cmd, logs: logs, done: make(chan error, 1)}
	go func() {
		handle.done <- cmd.Wait()
		handle.state.Store(true)
	}()
	return handle
}

func (p *processHandle) stop(t testing.TB) {
	t.Helper()
	p.once.Do(func() {
		if p == nil || p.cmd == nil || p.cmd.Process == nil {
			return
		}
		_ = p.cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-p.done:
		case <-time.After(5 * time.Second):
			_ = p.cmd.Process.Kill()
			<-p.done
		}
	})
}

type wfiProcess struct {
	handle  *processHandle
	grpc    string
	httpURL string
}

func startWFI(t testing.TB, root string) *wfiProcess {
	t.Helper()
	grpcPort := freePort(t)
	httpPort := freePort(t)
	env := cleanEnv(map[string]string{
		"WORKFLOW_INTEL_GRPC_ADDR":           fmt.Sprintf("tcp://127.0.0.1:%d", grpcPort),
		"WORKFLOW_INTEL_HTTP_PORT":           fmt.Sprintf("%d", httpPort),
		"WORKFLOW_INTEL_HOST":                "127.0.0.1",
		"WORKFLOW_INTEL_LOG_LEVEL":           "WARNING",
		"WORKFLOW_INTEL_GRPC_SHUTDOWN_GRACE": "0.5",
	}, "WORKFLOW_INTEL_", "WFI_", "GRPC_ADDR", "GRPC_SHUTDOWN_GRACE", "LOG_LEVEL")
	handle := startProcess(t, "workflow-intelligence", filepath.Join(root, "services", "workflow-intelligence"), env,
		"uv", "run", "--extra", "dev", "python", "-m", "app.entrypoint")
	httpURL := fmt.Sprintf("http://127.0.0.1:%d", httpPort)
	waitForHealth(t, httpURL+"/healthz", handle.logs, 30*time.Second)
	t.Cleanup(func() { handle.stop(t) })
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", grpcPort), 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	return &wfiProcess{
		handle:  handle,
		grpc:    fmt.Sprintf("tcp://127.0.0.1:%d", grpcPort),
		httpURL: httpURL,
	}
}

func (w *wfiProcess) stop(t testing.TB) func() {
	t.Helper()
	once := sync.Once{}
	return func() {
		once.Do(func() { w.handle.stop(t) })
	}
}

type scriptedGatewayProvider struct {
	server *httptest.Server
	calls  atomic.Int64
}

var (
	arithRe = regexp.MustCompile(`Compute\s+(-?\d+)\s*([-+*])\s*(-?\d+)`)
	routeRe = regexp.MustCompile(`Route\s+([A-Z0-9][A-Z0-9-]*)\s+is confirmed`)
	jsonRe  = regexp.MustCompile(`a=(\d+)\s+and\s+b=(\d+)`)
	taskRe  = regexp.MustCompile(`Task \([^)]*\):\s*([^\n]+)`)
)

func solvePromptText(prompt string) string {
	if match := arithRe.FindStringSubmatch(prompt); len(match) == 4 {
		var a, b int
		_, _ = fmt.Sscanf(match[1], "%d", &a)
		_, _ = fmt.Sscanf(match[3], "%d", &b)
		switch match[2] {
		case "+":
			return fmt.Sprintf("%d", a+b)
		case "-":
			return fmt.Sprintf("%d", a-b)
		default:
			return fmt.Sprintf("%d", a*b)
		}
	}
	if match := routeRe.FindStringSubmatch(prompt); len(match) == 2 {
		return match[1]
	}
	if match := jsonRe.FindStringSubmatch(prompt); len(match) == 3 {
		var a, b int
		_, _ = fmt.Sscanf(match[1], "%d", &a)
		_, _ = fmt.Sscanf(match[2], "%d", &b)
		raw, _ := json.Marshal(map[string]int{"a": a, "b": b, "sum": a + b, "product": a * b})
		return string(raw)
	}
	return "ok"
}

func startScriptedProvider(t testing.TB) *scriptedGatewayProvider {
	t.Helper()
	provider := &scriptedGatewayProvider{}
	provider.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		var body struct {
			Model    string `json:"model"`
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		provider.calls.Add(1)
		all := make([]string, 0, len(body.Messages))
		for _, message := range body.Messages {
			all = append(all, message.Content)
		}
		joined := strings.Join(all, "\n")
		task := joined
		if match := taskRe.FindStringSubmatch(joined); len(match) == 2 {
			task = match[1]
		}
		content := solvePromptText(task)
		if body.Model == "cheap" {
			content = "WRONG"
		}
		promptTokens := max(1, len(joined)/4)
		completionTokens := max(1, len(content)/4)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":      "chatcmpl-integration",
			"object":  "chat.completion",
			"created": 1700000000,
			"model":   body.Model,
			"choices": []map[string]any{{
				"index":         0,
				"message":       map[string]string{"role": "assistant", "content": content},
				"finish_reason": "stop",
			}},
			"usage": map[string]int{
				"prompt_tokens":     promptTokens,
				"completion_tokens": completionTokens,
				"total_tokens":      promptTokens + completionTokens,
			},
		})
	}))
	t.Cleanup(provider.server.Close)
	return provider
}

type gatewayProcess struct {
	handle  *processHandle
	baseURL string
}

type gatewayOptions struct {
	optimizationPolicy string
	withWFI            bool
}

func startGateway(t testing.TB, root string, provider *scriptedGatewayProvider, wfi *wfiProcess, opts gatewayOptions) *gatewayProcess {
	t.Helper()
	port := freePort(t)
	dir := t.TempDir()
	tenants := fmt.Sprintf(`{
	  "version":"integration-tenants-v1",
	  "tenants":[
	    {"id":"tenant-a","keys":[
	      {"id":"key-ingest-a","sha256":%q,"scopes":["workflows:read","workflows:write","workflows:analyze"]},
	      {"id":"key-approve-a","sha256":%q,"scopes":["workflows:read","workflow:approve"]},
	      {"id":"key-read-a","sha256":%q,"scopes":["workflows:read"]},
	      {"id":"key-dual-a","sha256":%q,"scopes":["workflows:read","workflows:write","workflows:analyze","workflow:approve"]}
	    ],"allowed_models":["fast","cheap"],
	     "rate_limit":{"requests_per_second":1000000,"burst":1000000,"tokens_per_minute":1000000000},
	     "budget":{"daily_microdollars":1000000000,"monthly_microdollars":5000000000,"per_request_microdollars":1000000000},
	     "cache_enabled":false,"cache_semantic_enabled":false},
	    {"id":"tenant-b","keys":[
	      {"id":"key-ingest-b","sha256":%q,"scopes":["workflows:read","workflows:write","workflows:analyze"]},
	      {"id":"key-read-b","sha256":%q,"scopes":["workflows:read"]}
	    ],"allowed_models":["fast","cheap"],
	     "rate_limit":{"requests_per_second":1000000,"burst":1000000,"tokens_per_minute":1000000000},
	     "budget":{"daily_microdollars":1000000000,"monthly_microdollars":5000000000,"per_request_microdollars":1000000000},
	     "cache_enabled":false,"cache_semantic_enabled":false}
	  ]
	}`, sha256Hex(keyIngestA), sha256Hex(keyApproveA), sha256Hex(keyReadA), sha256Hex(keyDualA), sha256Hex(keyIngestB), sha256Hex(keyReadB))
	pricing := `{
	  "version":"pricing-integration-v1",
	  "models":{
	    "fast":{"provider":"local","input_microdollars_per_million_tokens":1000000,"output_microdollars_per_million_tokens":2000000},
	    "cheap":{"provider":"local","input_microdollars_per_million_tokens":100000,"output_microdollars_per_million_tokens":200000},
	    "big":{"provider":"local","input_microdollars_per_million_tokens":2000000,"output_microdollars_per_million_tokens":4000000}
	  }
	}`
	policy := `{
	  "version":"policy-integration-v1",
	  "strategy":"static",
	  "static_map":{"fast":"fast","cheap":"cheap","big":"big","standard":"fast"},
	  "fallback_chain":["fast","cheap"],
	  "context_windows":{"fast":100000,"cheap":100000,"big":100000,"standard":100000},
	  "default_context_window":100000
	}`
	tenantsPath := filepath.Join(dir, "tenants.json")
	pricingPath := filepath.Join(dir, "pricing.json")
	policyPath := filepath.Join(dir, "policy.json")
	for path, content := range map[string]string{tenantsPath: tenants, pricingPath: pricing, policyPath: policy} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	walDir := filepath.Join(dir, "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatal(err)
	}
	optimizationPolicy := opts.optimizationPolicy
	if optimizationPolicy == "" {
		optimizationPolicy = `{"allowed_types":["duplicate_suppression"],"max_quality_risk":"high","holdout_fraction":0.0,"auto_apply":false}`
	}
	wfiEnabled := "false"
	addr := ""
	if opts.withWFI && wfi != nil {
		wfiEnabled = "true"
		addr = wfi.grpc
	}
	overrides := map[string]string{
		"GATEWAY_ADDR":                    fmt.Sprintf("127.0.0.1:%d", port),
		"GATEWAY_PORT":                    fmt.Sprintf("%d", port),
		"GATEWAY_LOG_LEVEL":               "error",
		"GATEWAY_SHUTDOWN_TIMEOUT":        "2s",
		"GATEWAY_REQUEST_TIMEOUT":         "10s",
		"GATEWAY_PROVIDER_LOCAL_BASE_URL": provider.server.URL + "/v1",
		"GATEWAY_MODEL_MAP":               `{"fast":"local","cheap":"local","big":"local","standard":"local"}`,
		"GATEWAY_WORKFLOW_HMAC_SECRET":    "integration-workflow-hmac-secret",
		"CONFIG_TENANTS_PATH":             tenantsPath,
		"CONFIG_PRICING_PATH":             pricingPath,
		"CONFIG_POLICY_PATH":              policyPath,
		"CACHE_ENABLED":                   "false",
		"SEMANTIC_ENABLED":                "false",
		"AUDIT_WAL_DIR":                   walDir,
		"AUDIT_FAILURE_MODE":              "degrade",
		"AUDIT_POSTGRES_DSN":              "",
		"SEMANTIC_POSTGRES_DSN":           "",
		"INTEL_ENABLED":                   wfiEnabled,
		"INTEL_ADDR":                      addr,
		"INTEL_WORKFLOW_TIMEOUT":          "5s",
		"WORKFLOW_OPTIMIZATION_POLICY":    optimizationPolicy,
	}
	env := cleanEnv(overrides,
		"GATEWAY_", "CONFIG_", "CACHE_", "SEMANTIC_", "AUDIT_", "EVENT_", "WORKFLOW_", "INTEL_", "OTEL_", "METRICS_",
	)
	handle := startProcess(t, "gateway", root, env, gatewayBinary)
	baseURL := fmt.Sprintf("http://127.0.0.1:%d", port)
	waitForHealth(t, baseURL+"/healthz", handle.logs, 20*time.Second)
	t.Cleanup(func() { handle.stop(t) })
	return &gatewayProcess{handle: handle, baseURL: baseURL}
}

func httpRequest(t testing.TB, method, url, apiKey string, body string, headers map[string]string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, raw
}

func holdout(workflowID string, fractionBps int) bool {
	if fractionBps <= 0 || workflowID == "" {
		return false
	}
	if fractionBps >= 10000 {
		return true
	}
	sum := sha256.Sum256([]byte(workflowID))
	bucket := uint64(sum[0])<<56 | uint64(sum[1])<<48 | uint64(sum[2])<<40 | uint64(sum[3])<<32 |
		uint64(sum[4])<<24 | uint64(sum[5])<<16 | uint64(sum[6])<<8 | uint64(sum[7])
	return int(bucket%10000) < fractionBps
}

func findWorkflowID(prefix string, wantHoldout bool, fractionBps int) string {
	for index := 0; index < 100000; index++ {
		candidate := fmt.Sprintf("%s-%d", prefix, index)
		if holdout(candidate, fractionBps) == wantHoldout {
			return candidate
		}
	}
	panic("could not find workflow id for holdout classification")
}

func chat(t testing.TB, baseURL, apiKey, body string, headers map[string]string) (int, []byte) {
	t.Helper()
	return httpRequest(t, http.MethodPost, baseURL+"/v1/chat/completions", apiKey, body, headers)
}
