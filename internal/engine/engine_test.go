package engine

import (
	"context"
	"io"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/piperun/piperun/internal/schema"
)

func TestEngineSimple(t *testing.T) {
	p := &schema.Pipeline{
		Version: 2,
		Stages: map[string]*schema.Stage{
			"hello": {
				Name:   "hello",
				Script: "echo hello from piperun",
			},
		},
		Variables: make(map[string]*schema.Variable),
		Locals:    make(map[string]string),
	}

	eng := New(p)
	results, err := eng.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(results))
	}
	if results[0].Status != "success" {
		t.Errorf("expected success, got %s", results[0].Status)
	}
}

func TestEngineDependencyOrder(t *testing.T) {
	p := &schema.Pipeline{
		Version: 2,
		Stages: map[string]*schema.Stage{
			"first": {Name: "first", Script: "echo first"},
			"second": {
				Name:      "second",
				Script:    "echo second",
				DependsOn: []string{"first"},
			},
		},
		Variables: make(map[string]*schema.Variable),
		Locals:    make(map[string]string),
	}

	eng := New(p)
	results, err := eng.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}
	// Both should succeed
	for _, r := range results {
		if r.Status != "success" {
			t.Errorf("stage %s: expected success, got %s", r.Stage, r.Status)
		}
	}
}

func TestEngineLifecycleSkip(t *testing.T) {
	p := &schema.Pipeline{
		Version: 2,
		Stages: map[string]*schema.Stage{
			"deploy_only": {
				Name:      "deploy_only",
				Script:    "echo deploy",
				Lifecycle: []string{"deploy"},
			},
		},
		Variables: make(map[string]*schema.Variable),
		Locals:    make(map[string]string),
	}

	eng := New(p)
	eng.Lifecycle = "build" // not "deploy", so it should be skipped
	results, err := eng.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if results[0].Status != "skipped" {
		t.Errorf("expected skipped, got %s", results[0].Status)
	}
}

func TestEngineBlockList(t *testing.T) {
	p := &schema.Pipeline{
		Version: 2,
		Stages: map[string]*schema.Stage{
			"a": {Name: "a", Script: "echo a"},
			"b": {Name: "b", Script: "echo b"},
		},
		Variables: make(map[string]*schema.Variable),
		Locals:    make(map[string]string),
	}

	eng := New(p)
	eng.Block = []string{"b"}
	results, err := eng.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range results {
		if r.Stage == "b" && r.Status != "skipped" {
			t.Errorf("expected b to be skipped, got %s", r.Status)
		}
	}
}

func TestEvalConditionEnvEqual(t *testing.T) {
	eng := New(&schema.Pipeline{
		Variables: make(map[string]*schema.Variable),
		Locals:    make(map[string]string),
	})

	t.Setenv("TEST_COND_EQ", "hello")

	if !eng.evalCondition(`env("TEST_COND_EQ") == "hello"`) {
		t.Error("expected true for env == hello")
	}
	if eng.evalCondition(`env("TEST_COND_EQ") == "world"`) {
		t.Error("expected false for env == world")
	}
}

func TestEvalConditionEnvNotEqual(t *testing.T) {
	eng := New(&schema.Pipeline{
		Variables: make(map[string]*schema.Variable),
		Locals:    make(map[string]string),
	})

	t.Setenv("TEST_COND_NEQ", "hello")

	if eng.evalCondition(`env("TEST_COND_NEQ") != "hello"`) {
		t.Error("expected false for env != hello")
	}
	if !eng.evalCondition(`env("TEST_COND_NEQ") != "world"`) {
		t.Error("expected true for env != world")
	}
}

func TestEvalConditionVarEqual(t *testing.T) {
	eng := New(&schema.Pipeline{
		Variables: map[string]*schema.Variable{},
		Locals:    make(map[string]string),
	})
	eng.Variables["debug"] = "true"

	if !eng.evalCondition(`var("debug") == "true"`) {
		t.Error("expected true for var debug == true")
	}
	if eng.evalCondition(`var("debug") == "false"`) {
		t.Error("expected false for var debug == false")
	}
}

func TestEvalConditionNumericComparison(t *testing.T) {
	eng := New(&schema.Pipeline{
		Variables: map[string]*schema.Variable{},
		Locals:    make(map[string]string),
	})
	eng.Variables["port"] = "8080"

	if !eng.evalCondition(`var("port") > "1024"`) {
		t.Error("expected 8080 > 1024")
	}
	if eng.evalCondition(`var("port") < "1024"`) {
		t.Error("expected 8080 not < 1024")
	}
	if !eng.evalCondition(`var("port") >= "8080"`) {
		t.Error("expected 8080 >= 8080")
	}
	if !eng.evalCondition(`var("port") <= "8080"`) {
		t.Error("expected 8080 <= 8080")
	}
}

func TestEvalConditionRegex(t *testing.T) {
	eng := New(&schema.Pipeline{
		Variables: make(map[string]*schema.Variable),
		Locals:    make(map[string]string),
	})

	t.Setenv("TEST_REGEX", "feature-123")

	if !eng.evalCondition(`env("TEST_REGEX") =~ "feature-\d+"`) {
		t.Error("expected regex match")
	}
	if eng.evalCondition(`env("TEST_REGEX") =~ "^release-"`) {
		t.Error("expected no regex match")
	}
	if !eng.evalCondition(`env("TEST_REGEX") !~ "^release-"`) {
		t.Error("expected regex not match")
	}
}

func TestEvalConditionLogicalOperators(t *testing.T) {
	eng := New(&schema.Pipeline{
		Variables: make(map[string]*schema.Variable),
		Locals:    make(map[string]string),
	})

	t.Setenv("TEST_CI", "true")
	t.Setenv("TEST_BRANCH", "main")

	// AND
	if !eng.evalCondition(`env("TEST_CI") == "true" && env("TEST_BRANCH") == "main"`) {
		t.Error("expected AND to be true")
	}
	if eng.evalCondition(`env("TEST_CI") == "true" && env("TEST_BRANCH") == "dev"`) {
		t.Error("expected AND to be false")
	}

	// OR
	if !eng.evalCondition(`env("TEST_CI") == "true" || env("TEST_BRANCH") == "dev"`) {
		t.Error("expected OR to be true")
	}
	if eng.evalCondition(`env("TEST_CI") == "false" || env("TEST_BRANCH") == "dev"`) {
		t.Error("expected OR to be false")
	}
}

func TestEvalConditionNegation(t *testing.T) {
	eng := New(&schema.Pipeline{
		Variables: make(map[string]*schema.Variable),
		Locals:    make(map[string]string),
	})

	t.Setenv("TEST_NEG", "true")

	if eng.evalCondition(`!env("TEST_NEG") == "true"`) {
		t.Error("expected negation to be false")
	}
	if !eng.evalCondition(`!env("TEST_NEG") == "false"`) {
		t.Error("expected negation to be true")
	}
}

func TestEvalConditionTruthy(t *testing.T) {
	eng := New(&schema.Pipeline{
		Variables: make(map[string]*schema.Variable),
		Locals:    make(map[string]string),
	})

	t.Setenv("TEST_TRUTHY", "yes")

	if !eng.evalCondition(`env("TEST_TRUTHY")`) {
		t.Error("expected truthy check to be true")
	}

	t.Setenv("TEST_FALSY", "false")
	if eng.evalCondition(`env("TEST_FALSY")`) {
		t.Error("expected 'false' to be falsy")
	}

	t.Setenv("TEST_ZERO", "0")
	if eng.evalCondition(`env("TEST_ZERO")`) {
		t.Error("expected '0' to be falsy")
	}
}

func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	defer func() { os.Stdout = old }()

	fn()

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	return string(out)
}

func TestEngineDryRunContainer(t *testing.T) {
	// Ensure neither docker nor sh can be resolved or executed in dry-run mode.
	t.Setenv("PATH", t.TempDir())

	p := &schema.Pipeline{
		Version: 2,
		Stages: map[string]*schema.Stage{
			"in_docker": {
				Name:      "in_docker",
				Container: &schema.Container{Image: "node:${var.node_ver}-alpine"},
				Script:    "node --version && echo ${local.env}",
				PreHook:   &schema.Hook{Script: "echo pre ${var.node_ver}"},
				PostHook:  &schema.Hook{Script: "echo post ${local.env}"},
			},
		},
		Variables: make(map[string]*schema.Variable),
		Locals:    map[string]string{"env": "ci"},
	}

	eng := New(p)
	eng.DryRun = true
	eng.Variables["node_ver"] = "20"

	var (
		results []Result
		runErr  error
	)
	out := captureStdout(t, func() {
		results, runErr = eng.Run(context.Background())
	})

	if runErr != nil {
		t.Fatalf("unexpected error in dry-run: %v", runErr)
	}
	if len(results) != 1 || results[0].Status != "success" {
		t.Fatalf("expected 1 success result, got %+v", results)
	}
	for _, want := range []string{
		"(dry-run) pre_hook: echo pre 20",
		"(dry-run) docker run --rm node:20-alpine sh -c node --version && echo ci",
		"(dry-run) post_hook: echo post ci",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("expected output to contain %q, got:\n%s", want, out)
		}
	}
}

func TestEngineDryRunContainerNoScript(t *testing.T) {
	t.Setenv("PATH", t.TempDir())

	p := &schema.Pipeline{
		Version: 2,
		Stages: map[string]*schema.Stage{
			"in_docker": {
				Name:      "in_docker",
				Container: &schema.Container{Image: "hello-world"},
			},
		},
		Variables: make(map[string]*schema.Variable),
		Locals:    make(map[string]string),
	}

	eng := New(p)
	eng.DryRun = true

	var (
		results []Result
		runErr  error
	)
	out := captureStdout(t, func() {
		results, runErr = eng.Run(context.Background())
	})

	if runErr != nil {
		t.Fatalf("unexpected error in dry-run: %v", runErr)
	}
	if len(results) != 1 || results[0].Status != "success" {
		t.Fatalf("expected 1 success result, got %+v", results)
	}
	want := "(dry-run) docker run --rm hello-world"
	if !strings.Contains(out, want) {
		t.Errorf("expected output to contain %q, got:\n%s", want, out)
	}
}

func TestEngineInterpolateLocalsWithVars(t *testing.T) {
	p := &schema.Pipeline{
		Version: 2,
		Stages: map[string]*schema.Stage{
			"greet": {
				Name:   "greet",
				Script: "echo ${local.tag}",
			},
		},
		Variables: make(map[string]*schema.Variable),
		Locals: map[string]string{
			"prefix": "app",
			"tag":    "${local.prefix}-${var.env}",
		},
	}

	eng := New(p)
	eng.Variables["env"] = "prod"

	var (
		results []Result
		runErr  error
	)
	out := captureStdout(t, func() {
		results, runErr = eng.Run(context.Background())
	})

	if runErr != nil {
		t.Fatalf("unexpected error: %v", runErr)
	}
	if len(results) != 1 || results[0].Status != "success" {
		t.Fatalf("expected 1 success result, got %+v", results)
	}
	if !strings.Contains(out, "app-prod") {
		t.Errorf("expected output to contain %q, got:\n%s", "app-prod", out)
	}
}

func TestEngineAllowForceIncludeWithLifecycle(t *testing.T) {
	p := &schema.Pipeline{
		Version: 2,
		Stages: map[string]*schema.Stage{
			"compile":    {Name: "compile", Lifecycle: []string{"build"}, Script: "echo compile"},
			"push_image": {Name: "push_image", Lifecycle: []string{"deploy"}, Script: "echo push"},
			"other":      {Name: "other", Lifecycle: []string{"other"}, Script: "echo other"},
		},
		Variables: make(map[string]*schema.Variable),
		Locals:    make(map[string]string),
	}

	eng := New(p)
	eng.Lifecycle = "build"
	eng.Allow = []string{"push_image"}
	eng.Block = []string{"compile"}

	results, err := eng.Run(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got := make(map[string]string, len(results))
	for _, r := range results {
		got[r.Stage] = r.Status
	}

	// compile is explicitly blocked; push_image is force-included; other does not match lifecycle.
	if got["compile"] != "skipped" {
		t.Errorf("compile status = %q, want skipped", got["compile"])
	}
	if got["push_image"] != "success" {
		t.Errorf("push_image status = %q, want success", got["push_image"])
	}
	if got["other"] != "skipped" {
		t.Errorf("other status = %q, want skipped", got["other"])
	}

	// Without Block, both lifecycle-matched and force-included stages run.
	eng2 := New(p)
	eng2.Lifecycle = "build"
	eng2.Allow = []string{"push_image"}
	results2, err := eng2.Run(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got2 := make(map[string]string, len(results2))
	for _, r := range results2 {
		got2[r.Stage] = r.Status
	}
	if got2["compile"] != "success" || got2["push_image"] != "success" || got2["other"] != "skipped" {
		t.Errorf("unexpected statuses with lifecycle+allow: %v", got2)
	}
}

func TestEvalConditionEdgeCases(t *testing.T) {
	eng := New(&schema.Pipeline{
		Variables: make(map[string]*schema.Variable),
		Locals:    make(map[string]string),
	})

	t.Setenv("TEST_A", "1")
	t.Setenv("TEST_B", "1")
	t.Setenv("TEST_BS", `foo\`)
	t.Setenv("TEST_QUOTED", `"hello"`)
	t.Setenv("TEST_NAN", "nan")
	t.Setenv("TEST_INF", "inf")

	// Matching outer parens vs adjacent parenthesized groups
	if !eng.evalCondition(`(env("TEST_A") == "1") != (env("TEST_B") == "2")`) {
		t.Error("expected (A==1) != (B==2) to be true")
	}
	if eng.evalCondition(`(env("TEST_A") == "1") == (env("TEST_B") == "2")`) {
		t.Error("expected (A==1) == (B==2) to be false")
	}
	if !eng.evalCondition(`((env("TEST_A")) == "1")`) {
		t.Error("expected wrapped value lookup to equal 1")
	}
	if !eng.evalCondition(`(env("TEST_A") == "1") == "true"`) {
		t.Error("expected (A==1) == \"true\" to be true")
	}

	// Trailing escaped backslash and embedded escaped quotes
	if !eng.evalCondition(`env("TEST_BS") == "foo\\"`) {
		t.Error("expected trailing escaped backslash to match")
	}
	if !eng.evalCondition(`env("TEST_QUOTED") == "\"hello\""`) {
		t.Error("expected embedded escaped quotes to match")
	}

	// Non-finite floats ("nan", "inf") compare as strings rather than IEEE NaN
	if !eng.evalCondition(`env("TEST_NAN") == "nan"`) {
		t.Error("expected nan == nan to be true")
	}
	if !eng.evalCondition(`env("TEST_INF") == "inf"`) {
		t.Error("expected inf == inf to be true")
	}

	// Malformed or unrecognized standalone expressions should fail safe to false
	if eng.evalCondition(`"`) {
		t.Error("expected malformed lone quote to evaluate false")
	}
	if eng.evalCondition(`unrecognized_expr`) {
		t.Error("expected unrecognized expression to evaluate false")
	}
	if eng.evalCondition(`env("TEST_A") + env("TEST_B")`) {
		t.Error("expected invalid combined lookup expression to evaluate false")
	}
}

func TestEngineDeclaredVarDefaultsAndUnsetFallback(t *testing.T) {
	p := &schema.Pipeline{
		Version: 2,
		Stages: map[string]*schema.Stage{
			"show": {
				Name:   "show",
				If:     `var("mode") == "fast" && var("token") == ""`,
				Script: "echo mode=${var.mode} token=[${var.token}]",
			},
		},
		Variables: map[string]*schema.Variable{
			"mode":  {Name: "mode", Default: "fast"},
			"token": {Name: "token"}, // no default
		},
		Locals: make(map[string]string),
	}

	eng := New(p)
	var (
		results []Result
		runErr  error
	)
	out := captureStdout(t, func() {
		results, runErr = eng.Run(context.Background())
	})

	if runErr != nil {
		t.Fatalf("unexpected error running stage with unset variable: %v", runErr)
	}
	if len(results) != 1 || results[0].Status != "success" {
		t.Fatalf("expected 1 success result, got %+v", results)
	}
	if !strings.Contains(out, "mode=fast token=[]") {
		t.Errorf("expected output to contain %q, got:\n%s", "mode=fast token=[]", out)
	}
}

func TestShellCommandForOS(t *testing.T) {
	cases := []struct {
		goos     string
		wantCmd  string
		wantArgs []string
	}{
		{goos: "linux", wantCmd: "sh", wantArgs: []string{"-c", "echo hi"}},
		{goos: "darwin", wantCmd: "sh", wantArgs: []string{"-c", "echo hi"}},
		{goos: "windows", wantCmd: "cmd", wantArgs: []string{"/C", "echo hi"}},
	}

	for _, tc := range cases {
		cmd, args := shellCommandForOS(tc.goos, "echo hi")
		if cmd != tc.wantCmd || !reflect.DeepEqual(args, tc.wantArgs) {
			t.Errorf("shellCommandForOS(%q) = (%q, %v), want (%q, %v)", tc.goos, cmd, args, tc.wantCmd, tc.wantArgs)
		}
	}
}
