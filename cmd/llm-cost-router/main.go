// Command llm-cost-router runs the zero-dependency OpenAI-compatible AI Gateway
// & Queue-Aware Hybrid Overflow Proxy.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/clearspan-engineering/llm-cost-router/internal/budget"
	"github.com/clearspan-engineering/llm-cost-router/internal/config"
	"github.com/clearspan-engineering/llm-cost-router/internal/demo"
	"github.com/clearspan-engineering/llm-cost-router/internal/health"
	"github.com/clearspan-engineering/llm-cost-router/internal/ledger"
	"github.com/clearspan-engineering/llm-cost-router/internal/proxy"
)

var version = "dev"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("llm-cost-router", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		demoMode       = fs.Bool("demo", false, "Run offline self-contained hybrid routing & FinOps savings demo")
		serveMode      = fs.Bool("serve", false, "Start the OpenAI-compatible HTTP gateway server")
		configPath     = fs.String("config", "", "Path to JSON routing & budget policy file")
		validateConfig = fs.Bool("validate-config", false, "Strictly validate --config and exit")
		listenAddr     = fs.String("listen", "", "Override HTTP listen address (e.g. :8080)")
		ledgerPath     = fs.String("ledger", "", "Override FinOps FOCUS 1.1 NDJSON ledger file path (mode 0600)")
		cacheTTL       = fs.Duration("cache-ttl", 0, "Override exact-match deterministic prompt cache TTL (e.g. 5m)")
		format         = fs.String("format", "terminal", "Report format for --demo: terminal, markdown, json")
		outputPath     = fs.String("output", "", "Write --demo report to file with mode 0600")
		showVersion    = fs.Bool("version", false, "Print binary version and exit")
	)

	fs.Usage = func() {
		fmt.Fprintf(stderr, "llm-cost-router %s — Zero-dependency OpenAI-compatible AI Gateway & Queue-Aware Hybrid Overflow Proxy\n\n", version)
		fmt.Fprintf(stderr, "Usage:\n")
		fmt.Fprintf(stderr, "  llm-cost-router --demo [--format terminal|markdown|json] [--output report.md] [--ledger ledger.ndjson]\n")
		fmt.Fprintf(stderr, "  llm-cost-router --validate-config --config examples/hybrid-vllm-policy.json\n")
		fmt.Fprintf(stderr, "  llm-cost-router --serve --config examples/hybrid-vllm-policy.json [--listen :8080] [--ledger ledger.ndjson]\n\n")
		fmt.Fprintf(stderr, "Flags:\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		return 1
	}

	if *showVersion {
		fmt.Fprintf(stdout, "llm-cost-router %s\n", version)
		return 0
	}

	if *validateConfig {
		if strings.TrimSpace(*configPath) == "" {
			fmt.Fprintln(stderr, "error: --validate-config requires --config <path>")
			return 1
		}
		cfg, err := config.LoadFile(*configPath)
		if err != nil {
			fmt.Fprintf(stderr, "config validation failed: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "config valid: %s (backends=%d, routes=%d, tenants=%d)\n",
			*configPath, len(cfg.Backends), len(cfg.Routes), len(cfg.Tenants))
		return 0
	}

	if *demoMode {
		return runDemo(stdout, stderr, *format, *outputPath, *ledgerPath)
	}

	if *serveMode {
		if strings.TrimSpace(*configPath) == "" {
			fmt.Fprintln(stderr, "error: --serve requires --config <path>")
			return 1
		}
		return runServe(stdout, stderr, *configPath, *listenAddr, *ledgerPath, *cacheTTL)
	}

	fs.Usage()
	return 1
}

func runDemo(stdout, stderr io.Writer, format, outputPath, ledgerPath string) int {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rep, err := demo.Run(ctx, ledgerPath)
	if err != nil {
		fmt.Fprintf(stderr, "demo failed: %v\n", err)
		return 1
	}

	var rendered string
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "terminal", "":
		rendered = demo.RenderTerminal(rep, shouldUseColor(stdout) && outputPath == "")
	case "markdown", "md":
		rendered = demo.RenderMarkdown(rep)
	case "json":
		rendered, err = demo.RenderJSON(rep)
		if err != nil {
			fmt.Fprintf(stderr, "render json failed: %v\n", err)
			return 1
		}
	default:
		fmt.Fprintf(stderr, "error: unsupported --format %q (use terminal, markdown, or json)\n", format)
		return 1
	}

	if strings.TrimSpace(outputPath) != "" {
		if err := writeSecureFile(outputPath, []byte(rendered)); err != nil {
			fmt.Fprintf(stderr, "write output %q failed: %v\n", outputPath, err)
			return 1
		}
		fmt.Fprintf(stdout, "wrote demo report (%s) to %s (mode 0600)\n", format, outputPath)
		return 0
	}

	_, _ = io.WriteString(stdout, rendered)
	return 0
}

func runServe(stdout, stderr io.Writer, configPath, listenOverride, ledgerOverride string, cacheTTL time.Duration) int {
	cfg, err := config.LoadFile(configPath)
	if err != nil {
		fmt.Fprintf(stderr, "load config failed: %v\n", err)
		return 1
	}
	if strings.TrimSpace(listenOverride) != "" {
		cfg.ListenAddr = listenOverride
	}
	if strings.TrimSpace(ledgerOverride) != "" {
		cfg.LedgerPath = ledgerOverride
	}
	if cacheTTL > 0 {
		cfg.Cache.Enabled = true
		cfg.Cache.TTLSeconds = int(cacheTTL.Seconds())
		if cfg.Cache.TTLSeconds < 1 {
			cfg.Cache.TTLSeconds = 1
		}
		if cfg.Cache.MaxEntries == 0 {
			cfg.Cache.MaxEntries = config.DefaultCacheMaxEntries
		}
	}

	ldg, err := ledger.New(cfg.LedgerPath, 1000)
	if err != nil {
		fmt.Fprintf(stderr, "init ledger failed: %v\n", err)
		return 1
	}
	defer ldg.Close()

	budgets := budget.NewTracker(cfg.Tenants)
	monitor := health.NewMonitor(cfg)
	gw := proxy.NewGateway(cfg, budgets, monitor, ldg)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go monitor.Start(ctx)

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           gw,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		fmt.Fprintf(stdout, "llm-cost-router %s listening on %s (backends=%d, routes=%d, tenants=%d)\n",
			version, cfg.ListenAddr, len(cfg.Backends), len(cfg.Routes), len(cfg.Tenants))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			fmt.Fprintf(stderr, "server error: %v\n", err)
			return 1
		}
	case <-ctx.Done():
		fmt.Fprintln(stdout, "shutting down llm-cost-router gracefully...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			fmt.Fprintf(stderr, "graceful shutdown error: %v\n", err)
			return 1
		}
	}
	return 0
}

func writeSecureFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return err
	}
	return os.Chmod(path, 0o600)
}

func shouldUseColor(w io.Writer) bool {
	if os.Getenv("NO_COLOR") != "" {
		return false
	}
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return (fi.Mode() & os.ModeCharDevice) != 0
}
