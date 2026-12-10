// Package engine runs a parsed pipeline: builds the DAG, resolves layers,
// and executes stages concurrently within each layer.
package engine

import (
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/piperun/piperun/internal/dag"
	"github.com/piperun/piperun/internal/logger"
	"github.com/piperun/piperun/internal/schema"
)

// Result captures the outcome of a single stage execution.
type Result struct {
	Stage    string
	Status   string // "success", "failed", "skipped"
	Duration time.Duration
	Err      error
}

// Engine orchestrates pipeline execution.
type Engine struct {
	Pipeline  *schema.Pipeline
	Log       *logger.Logger
	Lifecycle string   // e.g. "default", "build", "deploy"
	Allow     []string // +stage.x inclusions
	Block     []string // ^stage.x exclusions
	DryRun    bool
	Variables map[string]string // CLI-provided variable overrides
}

// New creates a new Engine for the given pipeline.
func New(p *schema.Pipeline) *Engine {
	return &Engine{
		Pipeline:  p,
		Log:       logger.New(),
		Lifecycle: "default",
		Variables: make(map[string]string),
	}
}

// ResolveLayers builds the stage dependency graph and returns concurrent execution layers.
func ResolveLayers(p *schema.Pipeline) ([]dag.Layer, error) {
	g := dag.New()
	for name, st := range p.Stages {
		g.AddNode(name, st.DependsOn)
	}

	layers, err := g.Resolve()
	if err != nil {
		return nil, fmt.Errorf("dag resolve: %w", err)
	}
	return layers, nil
}

// Run executes the full pipeline.
func (e *Engine) Run(ctx context.Context) ([]Result, error) {
	e.Log.System(fmt.Sprintf("piperun (version=%d, lifecycle=%s)", e.Pipeline.Version, e.Lifecycle))

	layers, err := ResolveLayers(e.Pipeline)
	if err != nil {
		return nil, err
	}

	var allResults []Result

	for _, layer := range layers {
		var wg sync.WaitGroup
		var mu sync.Mutex
		layerResults := make([]Result, 0, len(layer.Stages))

		for _, stageName := range layer.Stages {
			stage := e.Pipeline.Stages[stageName]
			if stage == nil {
				continue
			}

			// Lifecycle filtering
			if !e.shouldRun(stage) {
				e.Log.Info(stageName, "skipped")
				mu.Lock()
				layerResults = append(layerResults, Result{Stage: stageName, Status: "skipped"})
				mu.Unlock()
				continue
			}

			wg.Add(1)
			go func(st *schema.Stage) {
				defer wg.Done()
				res := e.executeStage(ctx, st)
				mu.Lock()
				layerResults = append(layerResults, res)
				mu.Unlock()
			}(stage)
		}
		wg.Wait()
		allResults = append(allResults, layerResults...)

		// If any stage in the layer failed, abort
		for _, r := range layerResults {
			if r.Status == "failed" {
				e.Log.Done()
				return allResults, fmt.Errorf("stage %q failed: %v", r.Stage, r.Err)
			}
		}
	}

	e.Log.Done()
	return allResults, nil
}

// shouldRun decides if a stage should execute based on lifecycle, allow/block lists.
func (e *Engine) shouldRun(st *schema.Stage) bool {
	// Explicit block
	for _, b := range e.Block {
		if b == st.Name {
			return false
		}
	}
	// Explicit allow (+stage.x) force-includes the stage regardless of lifecycle
	for _, a := range e.Allow {
		if a == st.Name {
			return true
		}
	}
	// Lifecycle filtering
	if len(st.Lifecycle) > 0 {
		for _, l := range st.Lifecycle {
			if l == e.Lifecycle || l == "all" {
				return true
			}
		}
		return false
	}
	return true
}

// executeStage runs a single stage (with hooks).
func (e *Engine) executeStage(ctx context.Context, st *schema.Stage) Result {
	name := st.Name
	e.Log.Info(name, fmt.Sprintf("[+] %s", name))

	return e.executeSingleStage(ctx, st, name, nil)
}

// executeSingleStage runs the actual stage logic (hooks, condition, script/container).
func (e *Engine) executeSingleStage(ctx context.Context, st *schema.Stage, name string, eachValue *string) Result {
	start := time.Now()

	// Pre-hook
	if st.PreHook != nil {
		hookScript := e.interpolateWithEach(st.PreHook.Script, eachValue)
		if e.DryRun {
			e.Log.Info(name, fmt.Sprintf("(dry-run) pre_hook: %s", hookScript))
		} else {
			e.Log.Info(name, fmt.Sprintf("pre_hook: %s", hookScript))
			if err := e.runScript(ctx, name, hookScript); err != nil {
				e.Log.Error(name, fmt.Sprintf("pre_hook failed: %v", err))
				return Result{Stage: name, Status: "failed", Duration: time.Since(start), Err: err}
			}
		}
	}

	// Conditional
	if st.If != "" {
		if !e.evalCondition(st.If) {
			e.Log.Info(name, "condition false -> skipped")
			return Result{Stage: name, Status: "skipped", Duration: time.Since(start)}
		}
	}

	// Container-based execution
	if st.Container != nil {
		image := e.interpolateWithEach(st.Container.Image, eachValue)
		script := e.interpolateWithEach(st.Script, eachValue)
		if e.DryRun {
			if script != "" {
				e.Log.Info(name, fmt.Sprintf("(dry-run) docker run --rm %s sh -c %s", image, script))
			} else {
				e.Log.Info(name, fmt.Sprintf("(dry-run) docker run --rm %s", image))
			}
		} else if err := e.runContainer(ctx, name, image, script); err != nil {
			e.Log.Error(name, fmt.Sprintf("failed: %v", err))
			return Result{Stage: name, Status: "failed", Duration: time.Since(start), Err: err}
		}
	} else if st.Script != "" {
		// Script-based execution
		script := e.interpolateWithEach(st.Script, eachValue)
		if e.DryRun {
			e.Log.Info(name, fmt.Sprintf("(dry-run) %s", script))
		} else {
			if err := e.runScript(ctx, name, script); err != nil {
				e.Log.Error(name, fmt.Sprintf("failed: %v", err))
				return Result{Stage: name, Status: "failed", Duration: time.Since(start), Err: err}
			}
		}
	}

	// Post-hook
	if st.PostHook != nil {
		hookScript := e.interpolateWithEach(st.PostHook.Script, eachValue)
		if e.DryRun {
			e.Log.Info(name, fmt.Sprintf("(dry-run) post_hook: %s", hookScript))
		} else {
			e.Log.Info(name, fmt.Sprintf("post_hook: %s", hookScript))
			if err := e.runScript(ctx, name, hookScript); err != nil {
				e.Log.Error(name, fmt.Sprintf("post_hook failed: %v", err))
				return Result{Stage: name, Status: "failed", Duration: time.Since(start), Err: err}
			}
		}
	}

	return Result{Stage: name, Status: "success", Duration: time.Since(start)}
}

func shellCommandForOS(goos, script string) (string, []string) {
	if goos == "windows" {
		return "cmd", []string{"/C", script}
	}
	return "sh", []string{"-c", script}
}

// runScript executes a shell script line.
func (e *Engine) runScript(ctx context.Context, stage, script string) error {
	shell, args := shellCommandForOS(runtime.GOOS, script)
	cmd := exec.CommandContext(ctx, shell, args...)
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			e.Log.Info(stage, line)
		}
	}
	return err
}

// runContainer runs a stage inside a docker container.
func (e *Engine) runContainer(ctx context.Context, stage, image, script string) error {
	e.Log.Info(stage, fmt.Sprintf("🐳 pulling %s", image))

	pullCmd := exec.CommandContext(ctx, "docker", "pull", image)
	if out, err := pullCmd.CombinedOutput(); err != nil {
		return fmt.Errorf("docker pull %s: %s (%w)", image, string(out), err)
	}

	args := []string{"run", "--rm", image}
	if script != "" {
		args = append(args, "sh", "-c", script)
	}
	runCmd := exec.CommandContext(ctx, "docker", args...)
	runCmd.Env = os.Environ()
	out, err := runCmd.CombinedOutput()
	if len(out) > 0 {
		for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			e.Log.Info(stage, fmt.Sprintf("🐳 %s", line))
		}
	}
	return err
}

// variableValue resolves a pipeline variable from explicit overrides first,
// falling back to its declared default value in Pipeline.Variables.
func (e *Engine) variableValue(key string) (string, bool) {
	if val, ok := e.Variables[key]; ok {
		return val, true
	}
	if e.Pipeline != nil {
		if vDef, ok := e.Pipeline.Variables[key]; ok {
			return vDef.Default, true
		}
	}
	return "", false
}

// interpolateWithEach performs ${local.xxx}, ${var.xxx}, and ${each.value} substitution.
func (e *Engine) interpolateWithEach(s string, eachValue *string) string {
	result := s
	// Expand locals first (in bounded passes) so locals can reference other locals or ${var.xxx}.
	if e.Pipeline != nil {
		for pass := 0; pass < len(e.Pipeline.Locals); pass++ {
			changed := false
			for k, v := range e.Pipeline.Locals {
				placeholder := fmt.Sprintf("${local.%s}", k)
				if strings.Contains(result, placeholder) {
					result = strings.ReplaceAll(result, placeholder, v)
					changed = true
				}
			}
			if !changed {
				break
			}
		}
	}
	// Variable interpolation (explicit overrides first, then declared defaults)
	for k, v := range e.Variables {
		result = strings.ReplaceAll(result, fmt.Sprintf("${var.%s}", k), v)
	}
	if e.Pipeline != nil {
		for k, vDef := range e.Pipeline.Variables {
			if _, ok := e.Variables[k]; !ok {
				result = strings.ReplaceAll(result, fmt.Sprintf("${var.%s}", k), vDef.Default)
			}
		}
	}
	// each.value interpolation
	if eachValue != nil {
		result = strings.ReplaceAll(result, "${each.value}", *eachValue)
	}
	return result
}

// evalCondition evaluates a condition expression.
// Supported patterns:
//
//	env("KEY") == "value"   - env var equals value
//	env("KEY") != "value"   - env var not equal to value
//	env("KEY") > "value"    - env var greater than value
//	env("KEY") < "value"    - env var less than value
//	env("KEY") >= "value"   - env var greater than or equal
//	env("KEY") <= "value"   - env var less than or equal
//	env("KEY") =~ "pattern" - env var matches regex
//	env("KEY") !~ "pattern" - env var does not match regex
//	var("KEY") == "value"   - variable equals value (same operators as env)
//	!expr                   - negation
//	expr1 && expr2          - logical AND
//	expr1 || expr2          - logical OR
//	env("KEY")              - truthy check (non-empty, non-"false", non-"0")
func (e *Engine) evalCondition(expr string) bool {
	expr = strings.TrimSpace(expr)

	// Handle || (OR) - lowest precedence
	if idx := findOperatorOutsideParens(expr, "||"); idx >= 0 {
		left := expr[:idx]
		right := expr[idx+2:]
		return e.evalCondition(left) || e.evalCondition(right)
	}

	// Handle && (AND) - higher precedence than ||
	if idx := findOperatorOutsideParens(expr, "&&"); idx >= 0 {
		left := expr[:idx]
		right := expr[idx+2:]
		return e.evalCondition(left) && e.evalCondition(right)
	}

	// Handle negation: !expr
	if strings.HasPrefix(expr, "!") {
		return !e.evalCondition(expr[1:])
	}

	// Handle parenthesized expressions only when outer '(' matches outer ')'.
	if hasMatchingOuterParens(expr) {
		return e.evalCondition(expr[1 : len(expr)-1])
	}

	// Try binary operators: =~ !~ == != >= <= > <
	for _, op := range []string{"=~", "!~", "==", "!=", ">=", "<=", ">", "<"} {
		if idx := findOperatorOutsideParens(expr, op); idx >= 0 {
			left := strings.TrimSpace(expr[:idx])
			right := strings.TrimSpace(expr[idx+len(op):])
			return e.evalBinaryOp(left, op, right)
		}
	}

	// Truthy check for env("KEY") or var("KEY")
	return e.resolveValue(expr)
}

// scanOutsideQuotes walks expr left-to-right outside quotes, updating paren
// depth and invoking visit on each unquoted character until visit returns true.
func scanOutsideQuotes(expr string, visit func(i int, depth int) bool) {
	depth := 0
	inQuote := false
	quoteChar := byte(0)

	for i := 0; i < len(expr); i++ {
		c := expr[i]
		if inQuote {
			if c == '\\' {
				i++
				continue
			}
			if c == quoteChar {
				inQuote = false
			}
			continue
		}

		switch c {
		case '"', '\'':
			inQuote = true
			quoteChar = c
		case '(':
			depth++
			if visit(i, depth) {
				return
			}
		case ')':
			depth--
			if visit(i, depth) {
				return
			}
		default:
			if visit(i, depth) {
				return
			}
		}
	}
}

// hasMatchingOuterParens reports whether expr is wrapped in a single matching
// pair of outer parentheses (e.g. "(a && b)" is true, "(a) != (b)" is false).
func hasMatchingOuterParens(expr string) bool {
	if len(expr) < 2 || expr[0] != '(' || expr[len(expr)-1] != ')' {
		return false
	}
	matched := false
	scanOutsideQuotes(expr, func(i int, depth int) bool {
		if depth == 0 {
			matched = i == len(expr)-1
			return true
		}
		return false
	})
	return matched
}

// isSubCondition reports whether expr represents a boolean sub-expression rather
// than a plain value lookup or literal.
func isSubCondition(expr string) bool {
	expr = strings.TrimSpace(expr)
	for hasMatchingOuterParens(expr) {
		expr = strings.TrimSpace(expr[1 : len(expr)-1])
	}
	if strings.HasPrefix(expr, "!") {
		return true
	}
	for _, op := range []string{"||", "&&", "=~", "!~", "==", "!=", ">=", "<=", ">", "<"} {
		if findOperatorOutsideParens(expr, op) >= 0 {
			return true
		}
	}
	return false
}

// findOperatorOutsideParens finds the last occurrence of op that is not inside
// parentheses or quotes, returning its index or -1 if not found.
func findOperatorOutsideParens(expr, op string) int {
	lastIdx := -1
	skipUntil := -1
	scanOutsideQuotes(expr, func(i int, depth int) bool {
		if i < skipUntil || depth != 0 || !strings.HasPrefix(expr[i:], op) {
			return false
		}
		if (op == ">" || op == "<") && ((i+1 < len(expr) && expr[i+1] == '=') || (i > 0 && (expr[i-1] == '=' || expr[i-1] == '!'))) {
			return false
		}
		lastIdx = i
		skipUntil = i + len(op)
		return false
	})
	return lastIdx
}

// evalBinaryOp evaluates a binary operation like left op right.
func (e *Engine) evalBinaryOp(left, op, right string) bool {
	if (op == "==" || op == "!=") && (isSubCondition(left) || isSubCondition(right)) {
		leftVal := e.resolveComparisonOperand(left)
		rightVal := e.resolveComparisonOperand(right)
		if op == "==" {
			return leftVal == rightVal
		}
		return leftVal != rightVal
	}

	leftVal := e.resolveValueRaw(left)
	rightVal := e.resolveValueRaw(right)

	if leftNum, err1 := strconv.ParseFloat(leftVal, 64); err1 == nil && !math.IsNaN(leftNum) && !math.IsInf(leftNum, 0) {
		if rightNum, err2 := strconv.ParseFloat(rightVal, 64); err2 == nil && !math.IsNaN(rightNum) && !math.IsInf(rightNum, 0) {
			switch op {
			case "==":
				return leftNum == rightNum
			case "!=":
				return leftNum != rightNum
			case ">":
				return leftNum > rightNum
			case "<":
				return leftNum < rightNum
			case ">=":
				return leftNum >= rightNum
			case "<=":
				return leftNum <= rightNum
			}
		}
	}

	switch op {
	case "==":
		return leftVal == rightVal
	case "!=":
		return leftVal != rightVal
	case ">":
		return leftVal > rightVal
	case "<":
		return leftVal < rightVal
	case ">=":
		return leftVal >= rightVal
	case "<=":
		return leftVal <= rightVal
	case "=~":
		re, err := regexp.Compile(rightVal)
		if err != nil {
			return false
		}
		return re.MatchString(leftVal)
	case "!~":
		re, err := regexp.Compile(rightVal)
		if err != nil {
			return true
		}
		return !re.MatchString(leftVal)
	}

	return false
}

func (e *Engine) resolveComparisonOperand(expr string) string {
	if isSubCondition(expr) {
		return strconv.FormatBool(e.evalCondition(expr))
	}
	return e.resolveValueRaw(expr)
}

func parseLookupExpr(expr string) (kind, key string, ok bool) {
	if len(expr) < 7 || !strings.HasSuffix(expr, "\")") {
		return "", "", false
	}
	switch {
	case strings.HasPrefix(expr, "env(\""):
		key = expr[5 : len(expr)-2]
		kind = "env"
	case strings.HasPrefix(expr, "var(\""):
		key = expr[5 : len(expr)-2]
		kind = "var"
	default:
		return "", "", false
	}
	if strings.ContainsRune(key, '"') {
		return "", "", false
	}
	return kind, key, true
}

// resolveValue returns true if the expression is truthy.
// Unrecognized standalone expressions fail safe and return false.
func (e *Engine) resolveValue(expr string) bool {
	expr = strings.TrimSpace(expr)
	for hasMatchingOuterParens(expr) {
		expr = strings.TrimSpace(expr[1 : len(expr)-1])
	}
	if _, _, ok := parseLookupExpr(expr); ok {
		val := e.resolveValueRaw(expr)
		return val != "" && val != "false" && val != "0"
	}
	return expr == "true" || expr == `"true"`
}

// resolveValueRaw returns the raw string value of an expression.
func (e *Engine) resolveValueRaw(expr string) string {
	expr = strings.TrimSpace(expr)
	for hasMatchingOuterParens(expr) {
		expr = strings.TrimSpace(expr[1 : len(expr)-1])
	}

	if kind, key, ok := parseLookupExpr(expr); ok {
		if kind == "env" {
			return os.Getenv(key)
		}
		if val, exists := e.variableValue(key); exists {
			return val
		}
		return ""
	}

	// Strip quotes and unescape \" and \\ if present
	if len(expr) >= 2 && strings.HasPrefix(expr, "\"") && strings.HasSuffix(expr, "\"") {
		return unescapeQuoted(expr[1 : len(expr)-1])
	}

	return expr
}

func unescapeQuoted(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			next := s[i+1]
			if next == '\\' || next == '"' {
				b.WriteByte(next)
				i++
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
