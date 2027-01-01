package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLIVersionAndValidateConfig(t *testing.T) {
	var out, errBuf bytes.Buffer
	if code := run([]string{"--version"}, &out, &errBuf); code != 0 {
		t.Fatalf("--version exited %d: %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "llm-cost-router") {
		t.Fatalf("unexpected --version output: %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	policyPath := filepath.Join("..", "..", "examples", "hybrid-vllm-policy.json")
	if code := run([]string{"--validate-config", "--config", policyPath}, &out, &errBuf); code != 0 {
		t.Fatalf("--validate-config exited %d: %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "config valid:") {
		t.Fatalf("unexpected validate output: %q", out.String())
	}
}

func TestCLIDemoOutputSecurePermissions(t *testing.T) {
	outFile := filepath.Join(t.TempDir(), "report.md")
	var out, errBuf bytes.Buffer

	code := run([]string{"--demo", "--format", "markdown", "--output", outFile}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("--demo failed (%d): %s", code, errBuf.String())
	}

	fi, err := os.Stat(outFile)
	if err != nil {
		t.Fatalf("stat output file: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected output file permissions 0600, got %04o", fi.Mode().Perm())
	}
	raw, _ := os.ReadFile(outFile)
	if !strings.Contains(string(raw), "FinOps Savings Summary") {
		t.Fatalf("unexpected markdown file contents: %s", string(raw))
	}
}
