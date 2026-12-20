package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestCLISubcommands(t *testing.T) {
	var out, errBuf bytes.Buffer
	if err := run([]string{"version"}, &out, &errBuf); err != nil {
		t.Fatalf("version failed: %v", err)
	}
	if !strings.Contains(out.String(), "gitlab-jetstream") {
		t.Errorf("unexpected version output: %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if err := run([]string{"bootstrap-sql", "--role", "gs_ro", "--publication", "gs_pub"}, &out, &errBuf); err != nil {
		t.Fatalf("bootstrap-sql failed: %v", err)
	}
	if !strings.Contains(out.String(), `CREATE PUBLICATION "gs_pub"`) || !strings.Contains(out.String(), `"gs_ro"`) {
		t.Errorf("bootstrap-sql output missing role/publication: %s", out.String())
	}

	if err := run([]string{"unknown-cmd"}, &out, &errBuf); err == nil {
		t.Fatal("expected error for unknown subcommand")
	}
}
