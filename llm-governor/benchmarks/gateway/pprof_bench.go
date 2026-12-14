package main

import (
	"encoding/json"
	"net/http"
	_ "net/http/pprof"
	"os"
	"runtime"
	"strings"
	"time"
)

func init() {
	addr := strings.TrimSpace(os.Getenv("BENCH_PPROF_ADDR"))
	if addr == "" {
		return
	}
	http.HandleFunc("/debug/bench/stats", func(w http.ResponseWriter, _ *http.Request) {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		numGC := int64(ms.NumGC)
		count := int(numGC)
		if count > len(ms.PauseNs) {
			count = len(ms.PauseNs)
		}
		pauses := make([]float64, count)
		for j := 0; j < count; j++ {
			idx := int((numGC - int64(count) + int64(j)) % int64(len(ms.PauseNs)))
			pauses[j] = float64(ms.PauseNs[idx]) / 1e6
		}
		payload := map[string]any{
			"goroutines":        runtime.NumGoroutine(),
			"gomaxprocs":        runtime.GOMAXPROCS(0),
			"num_gc":            ms.NumGC,
			"gc_pause_last_ms":  pauses,
			"pause_total_ns":    ms.PauseTotalNs,
			"heap_alloc_bytes":  ms.HeapAlloc,
			"heap_inuse_bytes":  ms.HeapInuse,
			"sys_bytes":         ms.Sys,
			"mallocs":           ms.Mallocs,
			"frees":             ms.Frees,
			"last_gc_unix_nano": ms.LastGC,
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(payload)
	})
	go func() {
		srv := &http.Server{Addr: addr, Handler: http.DefaultServeMux, ReadHeaderTimeout: 5 * time.Second}
		_ = srv.ListenAndServe()
	}()
}
