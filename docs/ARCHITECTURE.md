# Architecture — llm-cost-router

`llm-cost-router` is a zero-dependency Go 1.24 OpenAI-compatible AI Gateway and Queue-Aware Hybrid Overflow Proxy designed to sit between enterprise applications/agents and both self-hosted GPU inference clusters (vLLM / SGLang) and commercial frontier APIs (Gemini, OpenAI, Anthropic).

---

## C4 Level 1 — System Context

```mermaid
flowchart LR
    Apps["Enterprise Apps & AI Agents<br/>(OpenAI SDK / LangGraph / MCP)"]
    Gateway["llm-cost-router<br/>(Zero-Dep Go AI Gateway &<br/>FinOps Control Plane)"]
    VLLM["Self-Hosted vLLM / SGLang Cluster<br/>(Private GPU Nodes + /metrics)"]
    Frontier["Commercial Frontier APIs<br/>(Gemini / OpenAI / Anthropic)"]
    FinOps["FinOps & Observability Stack<br/>(Prometheus / BigQuery FOCUS 1.1 / OTel)"]

    Apps -->|"POST /v1/chat/completions<br/>(Bearer Tenant Key, X-LLM-Tier)"| Gateway
    Gateway -->|"Fast Path & Soft Downgrades<br/>(Low Unit Cost)"| VLLM
    VLLM -.->|"Prometheus Probe<br/>(KV-Cache % & Queue Depth)"| Gateway
    Gateway -->|"Queue Spillover, 5xx Failover &<br/>Reasoning Tier"| Frontier
    Gateway -->|"GET /metrics &<br/>FOCUS 1.1 NDJSON Ledger (0600)"| FinOps
```

---

## C4 Level 2 — Container Architecture

```mermaid
flowchart TD
    Client["Client Workloads<br/>(Apps, RAG Services, Agents)"]

    subgraph RouterContainer["llm-cost-router Static Binary (Distroless Non-Root)"]
        HTTP["OpenAI-Compatible HTTP Server<br/>(/v1/chat/completions, /v1/models,<br/>/healthz, /metrics, /admin/summary)"]
        ProbeLoop["Background vLLM/SGLang<br/>Saturation Probe Loop"]
        BudgetEngine["Sliding-Window Budget Engine<br/>(Rolling 1h & 24h USD / Token Caps)"]
        Cache["Tenant-Scoped Deterministic Cache<br/>(Bounded LRU + TTL, temp=0)"]
        LedgerWriter["FOCUS 1.1 / OTel GenAI Ledger<br/>(0600 NDJSON + Ring Aggregator)"]
    end

    Policy["JSON Policy File<br/>(Strict DisallowUnknownFields)"]
    VLLM["vLLM / SGLang Inference Pods"]
    Frontier["Frontier LLM APIs"]
    Prom["Prometheus Scraper"]

    Client -->|"HTTPS / HTTP"| HTTP
    Policy -->|"Loaded at Startup"| RouterContainer
    HTTP --> BudgetEngine
    HTTP --> Cache
    HTTP -->|"Sanitized Request<br/>(Provider Key from Env)"| VLLM
    HTTP -->|"Sanitized Request<br/>(No Client Auth Forwarded)"| Frontier
    ProbeLoop -->|"GET /metrics<br/>(2 MiB Cap, No Redirects)"| VLLM
    HTTP --> LedgerWriter
    Prom -->|"GET /metrics"| HTTP
```

---

## C4 Level 3 — Internal Package Components

```mermaid
flowchart LR
    CLI["cmd/llm-cost-router<br/>(CLI: --serve, --demo,<br/>--validate-config)"]

    subgraph Internal["internal/"]
        CFG["internal/config<br/>Strict JSON Parser,<br/>SSRF URL Validator"]
        HEALTH["internal/health<br/>Prometheus Parser,<br/>KV-Cache & Queue Probe,<br/>Circuit Breaker"]
        BUDGET["internal/budget<br/>1440-Bucket Sliding Window,<br/>Soft Downgrade & Hard 429"]
        PROXY["internal/proxy<br/>Auth, Router, LRU Cache,<br/>JSON & SSE Stream Relay,<br/>Header Sanitizer"]
        LEDGER["internal/ledger<br/>FOCUS 1.1 NDJSON Writer,<br/>In-Memory Ring & /metrics"]
        DEMO["internal/demo<br/>In-Process Mock vLLM & Frontier,<br/>Executive FinOps Report"]
    end

    CLI --> CFG
    CLI --> PROXY
    CLI --> DEMO
    DEMO --> CFG
    DEMO --> HEALTH
    DEMO --> BUDGET
    DEMO --> PROXY
    DEMO --> LEDGER
    PROXY --> CFG
    PROXY --> HEALTH
    PROXY --> BUDGET
    PROXY --> LEDGER
    LEDGER --> HEALTH
    LEDGER --> BUDGET
```

---

## Hybrid Spillover & Budget Downgrade Decision Flowchart

```mermaid
flowchart TD
    Start["Incoming POST /v1/chat/completions"] --> Auth{"Constant-Time<br/>Tenant Auth Valid?"}
    Auth -- "No" --> Err401["Return 401 Unauthorized"]
    Auth -- "Yes" --> Parse["Bound Body (10 MiB) &<br/>Match Route (Alias + Tier + Prompt Size)"]
    Parse --> Budget{"Check Tenant Rolling<br/>1h / 24h Budget"}

    Budget -- "Hard Cap Crossed (100%)" --> Err429["Return 429 Budget Exceeded<br/>+ Record FOCUS Ledger Event"]
    Budget -- "Within Cap" --> CacheCheck{"Exact-Match Cache Hit?<br/>(non-stream, temp=0, tenant-scoped)"}

    CacheCheck -- "HIT" --> ServeCache["Return Cached 200 OK<br/>($0 Cost, 100% Savings)"]
    CacheCheck -- "MISS" --> SoftCheck{"Soft Budget Threshold<br/>Crossed (e.g. >=80%)?"}

    SoftCheck -- "Yes & downgradeTo Set" --> Downgrade["Force Candidate to Downgrade Target<br/>(e.g. local_vllm) + Mark Downgraded"]
    SoftCheck -- "No" --> SpillCheck{"Primary is local_vllm &<br/>Spillover Enabled?"}

    SpillCheck -- "Yes" --> HealthCheck{"vLLM Healthy,<br/>KV-Cache < Threshold &<br/>Queue < Threshold?"}
    HealthCheck -- "No (Saturated / Circuit Open)" --> Spill["Spill Over to Frontier Fallback<br/>(Mark kv_cache_spillover / queue_spillover)"]
    HealthCheck -- "Yes" --> Primary["Send to Primary Backend"]
    SpillCheck -- "No" --> Primary

    Downgrade --> Upstream["Sanitized Upstream Call<br/>(No Redirects, Provider Key from Env)"]
    Spill --> Upstream
    Primary --> Upstream

    Upstream --> RespCheck{"Upstream 2xx?"}
    RespCheck -- "429 / 5xx / Net Err" --> NextCand{"More Fallbacks<br/>Remaining?"}
    NextCand -- "Yes" --> Failover["Record Failure in Circuit Breaker<br/>& Fail Over to Next Candidate"]
    Failover --> Upstream
    NextCand -- "No" --> Err502["Return Upstream Error + Record Ledger"]

    RespCheck -- "200 OK" --> Relay["Relay JSON or SSE Stream<br/>+ Account Exact/Fallback Usage Tokens"]
    Relay --> Finalize["Update Sliding-Window Budget,<br/>Store Cache (if eligible),<br/>Write FOCUS 1.1 NDJSON Record"]
```
