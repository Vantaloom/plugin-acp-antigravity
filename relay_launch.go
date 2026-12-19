package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"vantaloom.dev/plugins/acp-antigravity/relay"
	"vantaloom.dev/sdk/go/acp/adapterkit"
)

// agy is started behind this plugin's own relay (relay/relay.go): it names agy's tools for the host and mirrors
// agy's sub-agents (G9). `<this exe> --relay-agy-stdio <agy> <agy's args…>`.
const flagRelayAgyStdio = "--relay-agy-stdio"

// launchThroughRelay puts the relay in front of the launch the adapter prepared.
func launchThroughRelay(draft *adapterkit.LaunchDraft) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	draft.Args = append([]string{flagRelayAgyStdio, draft.ExecutablePath}, draft.Args...)
	draft.ExecutablePath = self
	return nil
}

// runRelayIfAsked runs the relay when this process was started as one; false = run as the adapter plugin.
func runRelayIfAsked() bool {
	if len(os.Args) < 3 || os.Args[1] != flagRelayAgyStdio {
		return false
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := relay.Serve(ctx, relay.Options{AgyPath: os.Args[2], Args: os.Args[3:]}); err != nil {
		os.Exit(1)
	}
	return true
}
