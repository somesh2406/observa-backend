package main

import (
	"strings"
	"testing"
)

func TestRunRejectsInvalidArguments(t *testing.T) {
	t.Setenv(configEnvironmentVariable, "")
	cases := map[string][]string{
		"missing config path": {},
		"positional argument": {"-config", "x.json", "extra"},
		"unknown flag":        {"-port", "1"},
		"unreadable config":   {"-config", "does-not-exist.json"},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			if err := run(args); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestRunUsesEnvironmentConfigPath(t *testing.T) {
	t.Setenv(configEnvironmentVariable, "from-env-does-not-exist.json")
	err := run(nil)
	if err == nil || !strings.Contains(err.Error(), "from-env-does-not-exist.json") {
		t.Fatalf("err = %v", err)
	}
}
