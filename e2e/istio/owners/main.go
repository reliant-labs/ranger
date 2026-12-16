//go:build e2e

// Command owners prints the owner of each key of a Ranger job, as the job's
// current assignment routes it: the reference that scripts/test-istio-k3d.sh
// checks Istio's routing against. One line per key, "<key> <task id>", after
// a first line "generation <n>"; on Kubernetes membership a task id is the
// pod name.
//
//	RANGER_API_KEY=<key> go run -tags e2e ./e2e/istio/owners \
//	  --ranger http://127.0.0.1:8080 --job default/cart user-0 user-1 ...
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/routing"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "owners:", err)
		os.Exit(1)
	}
}

func run() error {
	target := flag.String("ranger", "http://127.0.0.1:8080", "Ranger's base URL")
	job := flag.String("job", "", "the job, <namespace>/<name>")
	wait := flag.Duration("wait", 30*time.Second, "how long to wait for an assignment")
	flag.Parse()
	ns, name, ok := strings.Cut(*job, "/")
	if !ok || flag.NArg() == 0 {
		return errors.New("usage: owners --job <namespace>/<name> <key> [<key> ...]")
	}
	r, err := routing.New(routing.Config{Config: rangerclient.Config{
		Target: *target, APIKey: os.Getenv("RANGER_API_KEY"),
		Job: rangerclient.Job{Namespace: ns, Name: name},
	}})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *wait)
	defer cancel()
	if err := r.Start(ctx); err != nil {
		return err
	}
	defer r.Close()
	for r.Assignment() == nil {
		select {
		case <-ctx.Done():
			return fmt.Errorf("no assignment for %s within %v", *job, *wait)
		case <-time.After(50 * time.Millisecond):
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "generation %d\n", r.Assignment().Generation)
	for _, k := range flag.Args() {
		rt, ok := r.RouteString(k)
		if !ok {
			return fmt.Errorf("key %q has no owner", k)
		}
		fmt.Fprintf(&b, "%s %s\n", k, rt.TaskID)
	}
	_, err = os.Stdout.WriteString(b.String())
	return err
}
