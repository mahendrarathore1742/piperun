// piperun – a declarative pipeline orchestrator powered by HCL.
//
// Usage:
//
//	piperun [lifecycle] [flags] [+stage.name] [^stage.name]
//
// Lifecycles: default, build, deploy, test, or any custom name.
// Flags:
//
//	-f          path to pipeline file (default: piperun.hcl)
//	-dry-run    print what would run without executing
//	-var        set a variable: -var key=value
//	-fmt        format a pipeline file in-place
//	-validate   parse and validate without executing
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/piperun/piperun/internal/engine"
	"github.com/piperun/piperun/internal/formatter"
	"github.com/piperun/piperun/internal/parser"
	"github.com/piperun/piperun/internal/schema"
)

var version = "0.1.0"

type cliConfig struct {
	filePath   string
	dryRun     bool
	doFmt      bool
	doValidate bool
	showVer    bool
	vars       flagSlice
	lifecycle  string
	allow      []string
	block      []string
}

func parseCLI(args []string, errOut io.Writer) (cliConfig, error) {
	cfg := cliConfig{
		lifecycle: "default",
	}

	fs := flag.NewFlagSet("piperun", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&cfg.filePath, "f", "piperun.hcl", "path to pipeline file")
	fs.BoolVar(&cfg.dryRun, "dry-run", false, "dry-run mode")
	fs.BoolVar(&cfg.doFmt, "fmt", false, "format the pipeline file")
	fs.BoolVar(&cfg.doValidate, "validate", false, "validate without executing")
	fs.BoolVar(&cfg.showVer, "version", false, "print version")
	fs.Var(&cfg.vars, "var", "set variable: key=value (repeatable)")

	var positional []string
	remaining := args
	for len(remaining) > 0 {
		if err := fs.Parse(remaining); err != nil {
			if errors.Is(err, flag.ErrHelp) && errOut != nil {
				fs.SetOutput(errOut)
				fs.Usage()
			}
			return cliConfig{}, err
		}
		if fs.NArg() == 0 {
			break
		}
		// If "--" ended flag parsing, keep all remaining args as positional.
		if idx := len(remaining) - fs.NArg() - 1; idx >= 0 && remaining[idx] == "--" {
			positional = append(positional, fs.Args()...)
			break
		}
		positional = append(positional, fs.Arg(0))
		remaining = fs.Args()[1:]
	}

	for _, arg := range positional {
		switch {
		case strings.HasPrefix(arg, "+stage."):
			name := strings.TrimPrefix(arg, "+stage.")
			if name == "" {
				return cliConfig{}, fmt.Errorf("invalid stage selector %q: missing stage name", arg)
			}
			cfg.allow = append(cfg.allow, name)
		case strings.HasPrefix(arg, "^stage."):
			name := strings.TrimPrefix(arg, "^stage.")
			if name == "" {
				return cliConfig{}, fmt.Errorf("invalid stage selector %q: missing stage name", arg)
			}
			cfg.block = append(cfg.block, name)
		default:
			cfg.lifecycle = arg
		}
	}

	return cfg, nil
}

func buildVarMap(vars []string, defined map[string]*schema.Variable) map[string]string {
	varMap := make(map[string]string)
	for _, v := range vars {
		parts := strings.SplitN(v, "=", 2)
		if len(parts) == 2 {
			varMap[parts[0]] = parts[1]
		}
	}
	for k, vDef := range defined {
		if _, ok := varMap[k]; !ok && vDef.Default != "" {
			varMap[k] = vDef.Default
		}
	}
	return varMap
}

func main() {
	cfg, err := parseCLI(os.Args[1:], os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(2)
	}

	if cfg.showVer {
		fmt.Printf("piperun version %s\n", version)
		os.Exit(0)
	}

	// -fmt mode
	if cfg.doFmt {
		if err := formatter.FormatFile(cfg.filePath); err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("formatted", cfg.filePath)
		os.Exit(0)
	}

	// -validate mode
	if cfg.doValidate {
		validated, err := validateFile(cfg.filePath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("✓ %s is valid (%d stages, %d variables)\n", cfg.filePath, len(validated.Stages), len(validated.Variables))
		os.Exit(0)
	}

	// Parse the pipeline
	pipeline, err := parser.ParseFile(cfg.filePath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}

	eng := engine.New(pipeline)
	eng.Lifecycle = cfg.lifecycle
	eng.Allow = cfg.allow
	eng.Block = cfg.block
	eng.DryRun = cfg.dryRun
	eng.Variables = buildVarMap(cfg.vars, pipeline.Variables)

	ctx := context.Background()
	_, runErr := eng.Run(ctx)
	if runErr != nil {
		fmt.Fprintf(os.Stderr, "\nerror: %v\n", runErr)
		os.Exit(1)
	}
}

func validateFile(path string) (*schema.Pipeline, error) {
	pipeline, err := parser.ParseFile(path)
	if err != nil {
		return nil, err
	}
	if _, err := engine.ResolveLayers(pipeline); err != nil {
		return nil, err
	}
	return pipeline, nil
}

// flagSlice allows repeatable -var flags.
type flagSlice []string

func (f *flagSlice) String() string { return strings.Join(*f, ", ") }
func (f *flagSlice) Set(v string) error {
	parts := strings.SplitN(v, "=", 2)
	if len(parts) != 2 || parts[0] == "" {
		return fmt.Errorf("invalid -var %q: expected key=value", v)
	}
	*f = append(*f, v)
	return nil
}
