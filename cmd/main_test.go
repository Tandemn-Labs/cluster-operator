package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestMain(m *testing.M) {
	if os.Getenv("GO_TEST_MANAGER_CLI") == "1" {
		main()
		return
	}
	os.Exit(m.Run())
}

func TestManagerRequiresResourceMapEndpoint(t *testing.T) {
	t.Setenv("GO_TEST_MANAGER_CLI", "1")
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "missing"))
	for _, args := range [][]string{nil, {"--resource-map-endpoint="}, {"--resource-map-endpoint= \t "}} {
		_, err := exec.CommandContext(t.Context(), os.Args[0], args...).Output()
		exit, ok := err.(*exec.ExitError)
		if !ok || exit.ExitCode() != 2 {
			t.Fatalf("manager %q: got %v, want exit status 2", args, err)
		}
		if !strings.Contains(string(exit.Stderr), "--resource-map-endpoint is required") {
			t.Errorf("manager %q: unexpected stderr: %s", args, exit.Stderr)
		}
	}
}
