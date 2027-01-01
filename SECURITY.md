# Security Policy

## Supported Versions
Only the latest release on `main` receives security updates.

## Reporting a Vulnerability
Please report security issues privately to **james.greene@clearspanengineering.com** with reproduction steps and impact assessment. Do not open public GitHub issues for suspected vulnerabilities.

## Security Design Controls
- **Zero external runtime dependencies:** Compiles purely against the Go 1.24 standard library (`CGO_ENABLED=0` static binary), minimizing software supply-chain attack surface.
- **Strict header scrubbing:** Incoming client `Authorization`, `Cookie`, `X-Api-Key`, `X-Tenant-ID`, and arbitrary request headers are never forwarded to upstream inference providers. Upstream requests are built from scratch with only safe MIME/request-ID headers plus the backend's own provider credential resolved from `apiKeyEnv`.
- **Constant-time client authentication:** Tenant Bearer keys are compared using `crypto/subtle.ConstantTimeCompare` across all configured tenant keys to prevent timing and key-index side channels.
- **SSRF & redirect protection:** Both inference endpoints (`baseUrl`) and Prometheus metrics probes (`metricsUrl`) validate schemes (`https://` required for remote hosts; `http://` restricted to loopback or `local_vllm` backends that explicitly set `allowInsecureHttp: true`), reject URLs containing embedded userinfo credentials, and disable HTTP `3xx` redirects (`http.ErrUseLastResponse`).
- **Bounded payloads & slowloris defense:** Incoming client request bodies and upstream JSON/SSE responses are hard-capped at `10 MiB` (`2 MiB` for Prometheus `/metrics` probes). The HTTP server sets `ReadHeaderTimeout` and per-backend upstream request timeouts.
- **Tenant-isolated caching:** Exact-match deterministic cache keys hash `tenant_id` into the SHA-256 digest so cached completions are never shared across tenants.
- **Restricted file permissions:** NDJSON FinOps FOCUS 1.1 ledger files and `--output` report files are written with strict `0600` permissions (owner read/write only).
- **Hardened container & Kubernetes posture:** Ships with a distroless `nonroot` image and a Kubernetes manifest enforcing `runAsNonRoot`, `readOnlyRootFilesystem`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `automountServiceAccountToken: false`, and `seccompProfile.type: RuntimeDefault`.
