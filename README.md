# llm-cost-router

[![CI](https://github.com/clearspan-engineering/llm-cost-router/actions/workflows/ci.yml/badge.svg)](https://github.com/clearspan-engineering/llm-cost-router/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
![Go](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)

> **Zero-dependency Go OpenAI-compatible AI Gateway & Queue-Aware Hybrid Overflow Proxy.**

Built by [Clearspan Engineering](https://clearspanengineering.com) to bridge self-hosted vLLM/SGLang GPU clusters and commercial frontier LLM APIs (Gemini, OpenAI, Anthropic) with live KV-cache saturation spillover, sliding-window tenant FinOps budgets, and FOCUS 1.1 cost attribution.

## Architecture Overview

```mermaid
flowchart LR
    Apps["Enterprise Apps & Agents<br/>(OpenAI SDK / MCP / RAG)"]
    GW["llm-cost-router<br/>(Hybrid AI Gateway)"]
    VLLM["Self-Hosted vLLM / SGLang<br/>(Local GPUs + /metrics)"]
    Frontier["Frontier LLM APIs<br/>(Gemini / OpenAI / Claude)"]
    FinOps["Prometheus & FinOps<br/>(FOCUS 1.1 NDJSON Ledger)"]

    Apps -->|"POST /v1/chat/completions"| GW
    GW -->|"Fast Path & Soft Downgrade"| VLLM
    VLLM -.->|"KV-Cache % & Queue Probe"| GW
    GW -->|"Queue Spillover & 5xx Failover"| Frontier
    GW -->|"/metrics & 0600 NDJSON"| FinOps
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for full C4 Level 1/2/3 diagrams and the hybrid spillover + budget downgrade decision flowchart.

## Key Capabilities

- **Queue-Aware Hybrid Spill-Over:** Continuously probes vLLM / SGLang Prometheus endpoints (`vllm:kv_cache_usage_perc`, `vllm:num_requests_waiting`) and automatically spills overflow requests to frontier APIs before tail latency degrades, returning traffic to local GPUs once saturation clears.
- **Seamless Mid-Request Failover & Circuit Breaking:** Transparently fails over on upstream `429`, `5xx`, or transport errors while opening per-backend circuit-breaker cooldowns.
- **Sliding-Window Tenant Budgets & Soft Downgrades:** Tracks rolling 1-hour and 24-hour USD and token spend per tenant (`X-Tenant-ID` or constant-time Bearer API key mapping). Automatically forces expensive requests onto cheaper/local backends when the soft threshold (e.g. `80%`) is crossed, and circuit-breaks with `429 Budget Exceeded` at `100%`.
- **Non-Streaming JSON & SSE Streaming Passthrough:** Streams `stream: true` responses chunk-by-chunk via `http.Flusher` without buffering TTFT while capturing usage chunks (or estimating fallback completion tokens cleanly).
- **Tenant-Scoped Deterministic Cache:** Optional bounded LRU + TTL in-memory cache (`--cache-ttl`) for `temperature: 0` RAG/classification requests to eliminate duplicate token spend without cross-tenant leakage.
- **FinOps FOCUS 1.1 + OpenTelemetry GenAI Ledger:** Appends structured NDJSON cost attribution records (mode `0600`) including `estimated_cost_usd`, `saved_vs_frontier_usd`, `cost_center`, `route_reason`, and `spillover`, alongside live `/metrics` (Prometheus) and `/admin/summary` endpoints.
- **Zero External Dependencies:** Pure Go 1.24 standard library static binary with strict header scrubbing, SSRF/redirect guards, constant-time API key auth, and 10 MiB payload caps.

## Quickstart

```bash
make build

# 1. Run the offline self-contained hybrid routing & FinOps demo (zero network calls)
./bin/llm-cost-router --demo

# 2. Export the demo report as Markdown or JSON (mode 0600)
./bin/llm-cost-router --demo --format markdown --output finops-demo.md
./bin/llm-cost-router --demo --format json

# 3. Strictly validate a hybrid routing policy in CI
./bin/llm-cost-router --validate-config --config examples/hybrid-vllm-policy.json

# 4. Run the OpenAI-compatible gateway server
export OPENAI_API_KEY="sk-..."
export GEMINI_API_KEY="..."
export ROUTER_KEY_PLATFORM="platform-secret-token"
export ROUTER_KEY_ANALYTICS="analytics-secret-token"

./bin/llm-cost-router \
  --serve \
  --config examples/hybrid-vllm-policy.json \
  --listen :8080 \
  --ledger ./focus-ledger.ndjson \
  --cache-ttl 5m
```

### Example Request

```bash
curl -s http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer ${ROUTER_KEY_PLATFORM}" \
  -H "Content-Type: application/json" \
  -H "X-LLM-Tier: fast" \
  -d '{
    "model": "enterprise-fast",
    "temperature": 0,
    "messages": [{"role": "user", "content": "Classify alert severity: disk 95% full."}]
  }'
```

## Gateway Endpoints

| Endpoint | Method | Purpose |
|---|---|---|
| `/v1/chat/completions` | `POST` | OpenAI-compatible chat completions (JSON + SSE streaming) |
| `/v1/models` | `GET` | Lists configured routing aliases and upstream backend models |
| `/healthz` | `GET` | Gateway and per-backend health + KV-cache/queue snapshot |
| `/metrics` | `GET` | Prometheus exposition metrics (requests, spillovers, savings, KV-cache) |
| `/admin/summary` | `GET` | JSON FinOps summary, tenant budgets, backend stats, recent traces |

## CLI Flags

| Flag | Default | Description |
|---|---|---|
| `--demo` | `false` | Run offline self-contained hybrid routing & FinOps savings demo |
| `--serve` | `false` | Start the OpenAI-compatible HTTP gateway server |
| `--config` | `""` | Path to strict JSON policy & routing configuration file |
| `--validate-config` | `false` | Validate `--config` with `DisallowUnknownFields()` and exit |
| `--listen` | `""` | Override HTTP listen address (e.g. `:8080`) |
| `--ledger` | `""` | Override FOCUS 1.1 NDJSON ledger output path (mode `0600`) |
| `--cache-ttl` | `0s` | Override deterministic response cache TTL (e.g. `5m`) |
| `--format` | `terminal` | Output format for `--demo`: `terminal`, `markdown`, or `json` |
| `--output` | `""` | Write `--demo` report to file (mode `0600`) |
| `--version` | `false` | Print binary version and exit |

## Container & Kubernetes Deployment

- **Distroless Container:** Multi-stage static Go 1.24 build on `gcr.io/distroless/static-debian12:nonroot` — see [Dockerfile](Dockerfile).
- **Hardened Kubernetes Manifest:** Non-root (`65532`), `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, `seccompProfile: RuntimeDefault` — see [deploy/k8s/deployment.yaml](deploy/k8s/deployment.yaml).
- **Security Architecture:** See [SECURITY.md](SECURITY.md) for header scrubbing, SSRF/redirect defense, constant-time auth, and vulnerability reporting.

## License

Apache License 2.0 — see [LICENSE](LICENSE).

---

### Maintained by [Clearspan Engineering](https://clearspanengineering.com)

Free to self-host under Apache License 2.0 with zero vendor lock-in. Need hybrid vLLM/GKE GPU architecture, enterprise AI FinOps guardrails, or custom gateway integrations? Contact James Greene at [james.greene@clearspanengineering.com](mailto:james.greene@clearspanengineering.com).
