package main

import (
	"os"
	"path/filepath"
	"testing"
)

func writeTempHCL(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	return path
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
