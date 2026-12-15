# Conflux — Metadata-Driven LLM Interceptor & Governor

An enterprise-grade middleware designed for autonomous, cost-aware LLM governance. It acts as a silent interceptor between non-technical users or agentic workflows and upstream model providers.

## Architecture Pipeline

```
[ Intake Compiler ]
       │
       ▼
 [ Context Optimizer ]
       │
       ▼
 [ Semantic Cache ] ◄───► [ Dynamic Router ]
       │                         │
       ▼                         ▼
[ Execution Guardrails ] ──► [ Model Enclave ]
                                 │
                                 ▼
 [ Telemetry & ML Layer ] ◄──┼── Audit Trail
                                 │
                                 ▼
                    [ Human-in-the-Loop Governor ]
```

### 1. Intake Compiler
- **Pre-flight Compiler:** Validates prompt structure, enforces schema compliance, and strips injection attempts before execution.
- **Pre-flight Cost Estimator:** Calculates token overhead across model options, enforcing hard budget caps before the request leaves the local network.

### 2. Context Optimizer
- **Redundancy Purging:** Programmatically prunes redundant tokens, system instructions, and overly verbose chat histories.
- **Token Density Maximization:** Compresses context payloads to maximize context window efficiency without losing semantic intent.

### 3. Dynamic Router
- **Heuristic-ML Hybrid:** Evaluates prompts against both a rules-based baseline and a real-time machine learning model.
- **Intelligent Enclave Allocation:** Routes complex reasoning tasks to frontier models while directing low-entropy queries to lightweight, cost-effective models.

### 4. Execution Guardrails
- **Circuit Breakers:** Implements hard stops on token usage, depth of agentic loops, and recursive calls to prevent runaway API spending.

### 5. Semantic Cache Layer
- **Vector Similarity Routing:** Queries cached embeddings prior to model inference; returns sub-second responses for repeat or near-identical prompts.

### 6. Telemetry & ML Governance
- **Tamper-Evident Audit Ledger:** Logs every decision, payload, latency metric, and cost calculation with timestamped attribution.
- **Policy Review:** Telemetry feeds offline replay evaluation and human-reviewed static policy updates; no online adaptive reward loop is used.

## Results

<!-- claims:begin:root -->
- Gateway C5 median p50 59.839 ms vs direct C0 11.815 ms (Session A, [C5](llm-governor/benchmarks/results/2026-12-14-perf/C5-W1-rps50.json), [C0](llm-governor/benchmarks/results/2026-12-14-perf/C0-W1-rps250.json)).
- Calibrated ML accuracy 0.695652 [0.579164, 0.791504] at synthetic cost 2437 micro-USD; best deterministic baseline `always-medium` accuracy 0.695652 at 2437 micro-USD ([evaluation](llm-governor/benchmarks/routing/results/2026-12-15-router/evaluation.json)).
- Paired bootstrap cost difference 0.0 micro-USD CI [0.0, 0.0]; accuracy difference 0.0 CI [0.0, 0.0] ([evaluation](llm-governor/benchmarks/routing/results/2026-12-15-router/evaluation.json)).
- Calibration max ECE 0.236091 (criterion 0.1): not acceptable; decision `not_promoted` ([training](llm-governor/benchmarks/routing/results/2026-12-15-training/training_report.json)).
- C5 heuristic-v0 vs C4 deterministic p50 delta median 3.056 ms; in-process advisor p50 heuristic-v0 37.181 us vs ml-calibrated 1323.929 us ([ablation](llm-governor/benchmarks/routing/results/2026-12-15-router/ablation.json)).
- Full report: [docs/benchmarks/README.md](llm-governor/docs/benchmarks/README.md); claim mapping: [claims.md](llm-governor/docs/benchmarks/claims.md); promotion: [ml-routing-promotion.md](llm-governor/docs/decisions/ml-routing-promotion.md).
<!-- claims:end:root -->

## Deployment

Built for containerized scaling across cloud environments. Use the provided Helm charts to deploy the full stack onto Kubernetes with horizontal pod autoscaling on the dynamic router pods.
