package main

import (
	"bytes"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/piperun/piperun/internal/schema"
)

func writeTempHCL(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestParseCLIFlagsBeforeAndAfterPositional(t *testing.T) {
	cfg, err := parseCLI([]string{
		"deploy",
		"-f", "custom.hcl",
		"-dry-run",
		"-var", "service=api",
		"-var", "tag=v1=2",
		"+stage.extra",
		"^stage.slow",
	}, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cfg.filePath != "custom.hcl" {
		t.Errorf("filePath = %q, want custom.hcl", cfg.filePath)
	}
	if !cfg.dryRun {
		t.Error("expected dryRun = true")
	}
	if cfg.lifecycle != "deploy" {
		t.Errorf("lifecycle = %q, want deploy", cfg.lifecycle)
	}
	if !reflect.DeepEqual([]string(cfg.vars), []string{"service=api", "tag=v1=2"}) {
		t.Errorf("vars = %v, want [service=api tag=v1=2]", cfg.vars)
	}
	if !reflect.DeepEqual(cfg.allow, []string{"extra"}) {
		t.Errorf("allow = %v, want [extra]", cfg.allow)
	}
	if !reflect.DeepEqual(cfg.block, []string{"slow"}) {
		t.Errorf("block = %v, want [slow]", cfg.block)
	}
}

func TestParseCLIHelpAndDoubleDash(t *testing.T) {
	var buf bytes.Buffer
	_, err := parseCLI([]string{"--help"}, &buf)
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("expected flag.ErrHelp, got %v", err)
	}
	if buf.Len() == 0 {
		t.Error("expected usage output on --help")
	}

	cfg, err := parseCLI([]string{"-f", "a.hcl", "--", "-custom"}, nil)
	if err != nil {
		t.Fatalf("unexpected error with --: %v", err)
	}
	if cfg.filePath != "a.hcl" || cfg.lifecycle != "-custom" {
		t.Errorf("got filePath=%q lifecycle=%q", cfg.filePath, cfg.lifecycle)
	}
}

func TestParseCLIErrors(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{name: "var_missing_equals", args: []string{"-var", "foo"}},
		{name: "var_empty_key", args: []string{"-var", "=bar"}},
		{name: "empty_allow_stage", args: []string{"+stage."}},
		{name: "empty_block_stage", args: []string{"^stage."}},
		{name: "unknown_flag", args: []string{"-unknown"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseCLI(tc.args, nil); err == nil {
				t.Fatalf("expected error for args %v, got nil", tc.args)
			}
		})
	}
}

func TestBuildVarMap(t *testing.T) {
	defined := map[string]*schema.Variable{
		"service":    {Name: "service", Default: "myapp"},
		"env":        {Name: "env", Default: "dev"},
		"token":      {Name: "token"},
		"overridden": {Name: "overridden", Default: "nonempty"},
	}
	got := buildVarMap([]string{"env=prod", "overridden=", "extra=1=2"}, defined)
	want := map[string]string{
		"service":    "myapp",
		"env":        "prod",
		"token":      "",
		"overridden": "",
		"extra":      "1=2",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("buildVarMap = %v, want %v", got, want)
	}
}

func TestValidateFileValid(t *testing.T) {
	path := writeTempHCL(t, "valid.hcl", `
piperun {
  version = 2
}
stage "lint" {
  script = "echo lint"
}
stage "build" {
  depends_on = ["stage.lint"]
  script     = "echo build"
}
`)
	p, err := validateFile(path)
	if err != nil {
		t.Fatalf("expected valid pipeline, got error: %v", err)
	}
	if len(p.Stages) != 2 {
		t.Fatalf("expected 2 stages, got %d", len(p.Stages))
	}
}

func TestValidateFileErrors(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{
			name: "cycle",
			content: `
stage "a" {
  depends_on = ["stage.b"]
  script     = "echo a"
}
stage "b" {
  depends_on = ["stage.a"]
  script     = "echo b"
}
`,
		},
		{
			name: "unknown_dependency",
			content: `
stage "a" {
  depends_on = ["stage.missing"]
  script     = "echo a"
}
`,
		},
		{
			name: "unknown_top_level_block",
			content: `
stge "a" {
  script = "echo a"
}
`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeTempHCL(t, tc.name+".hcl", tc.content)
			if _, err := validateFile(path); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}
