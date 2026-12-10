package formatter

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFormatFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "piperun.hcl")
	unformatted := "piperun{\nversion=2\n}\nstage \"hello\"{\nscript=\"echo hi\"\n}\n"
	if err := os.WriteFile(path, []byte(unformatted), 0644); err != nil {
		t.Fatal(err)
	}

	if err := FormatFile(path); err != nil {
		t.Fatalf("FormatFile failed: %v", err)
	}

	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := "piperun {\n  version = 2\n}\nstage \"hello\" {\n  script = \"echo hi\"\n}\n"
	if string(got) != want {
		t.Errorf("formatted content:\ngot:\n%s\nwant:\n%s", string(got), want)
	}
}

func TestFormatFileMissing(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.hcl")
	if err := FormatFile(missing); err == nil {
		t.Fatal("expected error for missing file, got nil")
	}
}
