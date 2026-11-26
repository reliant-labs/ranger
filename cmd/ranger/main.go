// yours: scaffolded once, never touched again — forge will not overwrite this file
// forge writes it ONCE (write-if-absent). The command tree + component wiring is
// owned code — add a component by hand-editing here (or via `forge scaffold`), never a
// re-derivation. Deleting it sticks; `forge project rescaffold <path>` re-creates it from template.
// Source: internal/templates/project/cmd-main.go.tmpl.
//
// The COMPOSITION ROOT: all command logic lives under cmd/ranger/cmd
// (package cmd — root.go assembles the tree), and cmd.Execute builds it.
// What a process RUNS is a root of the composition graph
// (internal/app/graph_gen.go): `ranger server` runs the server root — every
// service, worker and operator in one process. Splitting a process is a new
// root (a `//forge:root` struct in internal/app), and each root's command is
// generated (cmd/ranger/cmd/roots_gen.go).
package main

import (
	"github.com/reliant-labs/ranger/cmd/ranger/cmd"

	// The built-in balancers register themselves by name (JobSpec.balancer)
	// from init; a third-party balancer is one more blank import here.
	_ "github.com/reliant-labs/ranger/pkg/balancer/uniform"
	_ "github.com/reliant-labs/ranger/pkg/balancer/weightedmove"
)

func main() {
	cmd.Execute()
}
