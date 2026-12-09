package parser

import (
	"testing"
)

const sampleHCL = `
piperun {
  version = 2
}

variable "name" {
  type    = "string"
  default = "world"
}

stage "greet" {
  script = "echo hello"
}

stage "build" {
  depends_on = ["stage.greet"]
  script     = "echo building"
}
`

func TestParseSample(t *testing.T) {
	p, err := Parse([]byte(sampleHCL), "test.hcl")
	if err != nil {
		t.Fatal(err)
	}
	if p.Version != 2 {
		t.Errorf("expected version 2, got %d", p.Version)
	}
	if len(p.Stages) != 2 {
		t.Errorf("expected 2 stages, got %d", len(p.Stages))
	}
	if len(p.Variables) != 1 {
		t.Errorf("expected 1 variable, got %d", len(p.Variables))
	}
	// depends_on should strip "stage." prefix
	build := p.Stages["build"]
	if build == nil {
		t.Fatal("missing stage 'build'")
	}
	if len(build.DependsOn) != 1 || build.DependsOn[0] != "greet" {
		t.Errorf("expected depends_on=[greet], got %v", build.DependsOn)
	}
}

func TestParseInvalid(t *testing.T) {
	_, err := Parse([]byte("this is not valid hcl!!!"), "bad.hcl")
	if err == nil {
		t.Fatal("expected error for invalid HCL")
	}
}

func TestParseLocals(t *testing.T) {
	src := `
piperun {
  version = 2
}

variable "env" {
  default = "prod"
}

locals {
  image = "${local.app}-${var.env}:v1"
  deps  = ["stage.lint"]
}

locals {
  app     = "myapp"
  port    = 8080
  enabled = true
}

stage "lint" {
  script = "echo linting ${local.app}"
}

stage "deploy" {
  depends_on = local.deps
  script     = "echo deploying ${local.image} on ${local.port} (${local.enabled})"

  container {
    image = "alpine:${local.app}"
  }

  pre_hook {
    script = "echo pre ${local.app}"
  }
  post_hook {
    script = "echo post ${local.image}"
  }
}
`
	p, err := Parse([]byte(src), "locals.hcl")
	if err != nil {
		t.Fatalf("unexpected parse error: %v", err)
	}

	if got := p.Locals["app"]; got != "myapp" {
		t.Errorf("locals.app = %q, want %q", got, "myapp")
	}
	if got := p.Locals["image"]; got != "myapp-${var.env}:v1" {
		t.Errorf("locals.image = %q, want %q", got, "myapp-${var.env}:v1")
	}
	if got := p.Locals["port"]; got != "8080" {
		t.Errorf("locals.port = %q, want %q", got, "8080")
	}
	if got := p.Locals["enabled"]; got != "true" {
		t.Errorf("locals.enabled = %q, want %q", got, "true")
	}

	deploy := p.Stages["deploy"]
	if deploy == nil {
		t.Fatal("missing stage 'deploy'")
	}
	if len(deploy.DependsOn) != 1 || deploy.DependsOn[0] != "lint" {
		t.Errorf("deploy.DependsOn = %v, want [lint]", deploy.DependsOn)
	}
	wantScript := "echo deploying myapp-${var.env}:v1 on 8080 (true)"
	if deploy.Script != wantScript {
		t.Errorf("deploy.Script = %q, want %q", deploy.Script, wantScript)
	}
	if deploy.Container == nil || deploy.Container.Image != "alpine:myapp" {
		t.Errorf("deploy.Container = %+v, want image alpine:myapp", deploy.Container)
	}
	if deploy.PreHook == nil || deploy.PreHook.Script != "echo pre myapp" {
		t.Errorf("deploy.PreHook = %+v", deploy.PreHook)
	}
	if deploy.PostHook == nil || deploy.PostHook.Script != "echo post myapp-${var.env}:v1" {
		t.Errorf("deploy.PostHook = %+v", deploy.PostHook)
	}
}

func TestParseLocalsErrors(t *testing.T) {
	cases := []struct {
		name string
		src  string
	}{
		{
			name: "cycle",
			src: `
locals {
  a = local.b
  b = local.a
}
`,
		},
		{
			name: "missing",
			src: `
locals {
  a = local.does_not_exist
}
`,
		},
		{
			name: "duplicate_across_blocks",
			src: `
locals {
  a = "1"
}
locals {
  a = "2"
}
`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse([]byte(tc.src), tc.name+".hcl"); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestParseSchemaValidationErrors(t *testing.T) {
	cases := []struct {
		name string
		src  string
	}{
		{
			name: "unknown_top_level_block",
			src: `
stge "hello" {
  script = "echo hi"
}
`,
		},
		{
			name: "unknown_top_level_attribute",
			src: `
version = 2
`,
		},
		{
			name: "multiple_piperun_blocks",
			src: `
piperun { version = 1 }
piperun { version = 2 }
`,
		},
		{
			name: "duplicate_stage",
			src: `
stage "a" { script = "echo 1" }
stage "a" { script = "echo 2" }
`,
		},
		{
			name: "duplicate_variable",
			src: `
variable "v" { default = "1" }
variable "v" { default = "2" }
`,
		},
		{
			name: "multiple_containers",
			src: `
stage "a" {
  container { image = "alpine" }
  container { image = "ubuntu" }
  script = "echo hi"
}
`,
		},
		{
			name: "multiple_pre_hooks",
			src: `
stage "a" {
  pre_hook { script = "echo 1" }
  pre_hook { script = "echo 2" }
  script = "echo hi"
}
`,
		},
		{
			name: "multiple_post_hooks",
			src: `
stage "a" {
  post_hook { script = "echo 1" }
  post_hook { script = "echo 2" }
  script = "echo hi"
}
`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse([]byte(tc.src), tc.name+".hcl"); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}
