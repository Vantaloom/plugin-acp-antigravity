package main

import (
	"context"

	"vantaloom.dev/sdk/go/acp/adapterkit"
)

// Launch tests use stub programs: the L42 version gate gets a tested version instead of running them.
func init() {
	adapterkit.RunVersionCommand = func(context.Context, string, []string) (string, error) { return "1.5.32", nil }
}
