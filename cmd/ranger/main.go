// Command ranger is the Ranger control plane and its tools. All command
// logic lives under cmd/ranger/cmd; `ranger server` runs the server root of
// the composition graph (internal/app), every service in one process.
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
