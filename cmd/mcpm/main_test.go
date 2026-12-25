package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/noir-chat-9661/mcpm/internal/core"
)

func TestCmdAddAndImportHTTP(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("MCPM_HOME", tmp)
	t.Setenv("MCPM_CONFIG", filepath.Join(tmp, "config.json"))

	err := cmdAdd(parseArgs([]string{
		"add", "vrcx-0",
		"--url", "http://127.0.0.1:8798/mcp",
		"--header", "Authorization: Bearer tok-123",
		"--header", "X-Custom=abc=def",
	}))
	if err != nil {
		t.Fatalf("cmdAdd failed: %v", err)
	}

	cfg, err := core.LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	sc, ok := cfg.Servers["vrcx-0"]
	if !ok {
		t.Fatal("vrcx-0 not saved")
	}
	if sc.URL != "http://127.0.0.1:8798/mcp" {
		t.Fatalf("unexpected URL: %q", sc.URL)
	}
	if sc.Headers["Authorization"] != "Bearer tok-123" || sc.Headers["X-Custom"] != "abc=def" {
		t.Fatalf("unexpected headers: %+v", sc.Headers)
	}

	importPath := filepath.Join(tmp, "import.json")
	importJSON := `{
  "mcpServers": {
    "remote-http": {
      "url": "https://example.com/mcp",
      "headers": {
        "Authorization": "Bearer abc"
      }
    }
  }
}`
	if err := os.WriteFile(importPath, []byte(importJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := cmdImport(parseArgs([]string{"import", importPath})); err != nil {
		t.Fatalf("cmdImport failed: %v", err)
	}
	cfg, err = core.LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	imp, ok := cfg.Servers["remote-http"]
	if !ok || imp.URL != "https://example.com/mcp" || imp.Headers["Authorization"] != "Bearer abc" {
		t.Fatalf("unexpected imported config: %+v", imp)
	}
}
