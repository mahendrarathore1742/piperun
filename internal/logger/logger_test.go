package logger

import (
	"io"
	"os"
	"strings"
	"sync"
	"testing"
)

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

func TestLoggerMethodsAndColours(t *testing.T) {
	l := New()
	if c1, c2 := l.colourFor("lint"), l.colourFor("lint"); c1 != c2 {
		t.Errorf("expected stable colour for stage, got %q and %q", c1, c2)
	}
	if cOther := l.colourFor("build"); cOther == l.colourFor("lint") {
		t.Errorf("expected distinct round-robin colours for lint and build")
	}

	out := captureStdout(t, func() {
		l.System("starting")
		l.Info("lint", "ok")
		l.Warn("lint", "warning")
		l.Error("build", "failed")
		l.Done()
	})

	for _, want := range []string{"starting", "[stage.lint]", "ok", "warning", "[stage.build]", "failed", "took "} {
		if !strings.Contains(out, want) {
			t.Errorf("expected output to contain %q, got:\n%s", want, out)
		}
	}
}

func TestLoggerConcurrent(t *testing.T) {
	l := New()
	_ = captureStdout(t, func() {
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				stage := "s" + string(rune('a'+id))
				l.Info(stage, "running")
				l.Warn(stage, "careful")
				l.Error(stage, "err")
			}(i)
		}
		wg.Wait()
	})
}
