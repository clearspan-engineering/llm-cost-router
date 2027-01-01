# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS builder

WORKDIR /src

COPY go.mod ./
COPY cmd/ ./cmd/
COPY internal/ ./internal/

ARG VERSION=v0.1.0

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath \
    -ldflags="-s -w -X main.version=${VERSION}" \
    -o /out/llm-cost-router ./cmd/llm-cost-router

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /out/llm-cost-router /usr/local/bin/llm-cost-router
COPY examples/hybrid-vllm-policy.json /etc/llm-cost-router/policy.json

USER nonroot:nonroot

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/llm-cost-router"]
CMD ["--serve", "--config", "/etc/llm-cost-router/policy.json"]
