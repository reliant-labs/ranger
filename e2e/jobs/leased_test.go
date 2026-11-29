//go:build e2e
// +build e2e

package jobs_test

import (
	"bufio"
	"context"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/gen/services/jobs/v1/jobsv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/lease"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

// The LEASED-consistency e2e (docs/design/leased-consistency.md, acceptance
// criterion 3): a real control plane and real task processes (e2e/leaseprobe)
// on one host. Every probe reports the spans during which it definitely
// served each probe key; the test kills one owner with SIGKILL, stalls
// another with SIGSTOP for longer than a lease, and rolls every task, then
// checks that no two processes' spans of one key overlap, and that ownership
// came back within lease_duration + δ (plus propagation slack) each time.

const (
	leasedTTL      = 3 * time.Second
	leasedDuration = 2 * time.Second
	probeKeys      = 48
	// recoverySlack covers what follows the lease gap: the leader's expiry
	// timer, one publish, watch propagation and the new owner's heartbeat.
	recoverySlack = 2500 * time.Millisecond
)

// probeSpan is one reported span of one process: it served key throughout
// [start, end] (Unix nanoseconds).
type probeSpan struct {
	proc       int
	key        int
	start, end int64
}

// probes runs and observes leaseprobe processes.
type probes struct {
	t      *testing.T
	bin    string
	env    []string
	mu     sync.Mutex
	nextID int
	procs  map[int]*probeProc
	spans  map[[2]int64]*probeSpan // (proc, key<<40|start) -> span
}

type probeProc struct {
	id     int
	task   string
	cmd    *exec.Cmd
	exited chan struct{}
	alive  bool
}

func newProbes(t *testing.T, bin string, env []string) *probes {
	return &probes{t: t, bin: bin, env: env, procs: map[int]*probeProc{}, spans: map[[2]int64]*probeSpan{}}
}

// start launches a probe process for task and returns its process number.
func (p *probes) start(task string) int {
	p.t.Helper()
	p.mu.Lock()
	id := p.nextID
	p.nextID++
	p.mu.Unlock()
	// The process lives until the test or its cleanup kills it.
	cmd := exec.CommandContext(context.Background(), p.bin)
	cmd.Env = append(append(os.Environ(), p.env...), "TASK_ID="+task, "PROBE_KEYS="+strconv.Itoa(probeKeys)) //nolint:forbidigo // child-process env
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		p.t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
	pr := &probeProc{id: id, task: task, cmd: cmd, exited: make(chan struct{}), alive: true}
	p.mu.Lock()
	p.procs[id] = pr
	p.mu.Unlock()
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			p.line(id, sc.Text())
		}
		_ = cmd.Wait()
		p.mu.Lock()
		pr.alive = false
		p.mu.Unlock()
		close(pr.exited)
	}()
	p.t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGCONT)
		_ = cmd.Process.Kill()
		<-pr.exited
	})
	return id
}

func (p *probes) line(proc int, s string) {
	f := strings.Fields(s)
	if len(f) != 4 || f[0] != "span" {
		return
	}
	key, _ := strconv.Atoi(f[1])
	start, _ := strconv.ParseInt(f[2], 10, 64)
	end, _ := strconv.ParseInt(f[3], 10, 64)
	p.mu.Lock()
	defer p.mu.Unlock()
	id := [2]int64{int64(proc), int64(key)<<40 ^ start}
	if sp := p.spans[id]; sp != nil {
		sp.end = max(sp.end, end)
		return
	}
	p.spans[id] = &probeSpan{proc: proc, key: key, start: start, end: end}
}

// signal sends sig to process id.
func (p *probes) signal(id int, sig syscall.Signal) {
	p.mu.Lock()
	pr := p.procs[id]
	p.mu.Unlock()
	if err := pr.cmd.Process.Signal(sig); err != nil {
		p.t.Fatalf("signal %v to probe %d: %v", sig, id, err)
	}
}

func (p *probes) wait(id int) {
	p.mu.Lock()
	pr := p.procs[id]
	p.mu.Unlock()
	select {
	case <-pr.exited:
	case <-time.After(15 * time.Second):
		p.t.Fatalf("probe %d (%s) did not exit", id, pr.task)
	}
}

// owner returns a live process whose span of key was updated within fresh,
// or -1.
func (p *probes) owner(key int, fresh time.Duration, exclude map[int]bool) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	cut := time.Now().Add(-fresh).UnixNano()
	for _, sp := range p.spans {
		if sp.key == key && sp.end >= cut && p.procs[sp.proc].alive && !exclude[sp.proc] {
			return sp.proc
		}
	}
	return -1
}

// waitCovered waits until every probe key is served by a live process not
// in exclude, returning how long it took.
func (p *probes) waitCovered(what string, limit time.Duration, exclude map[int]bool) time.Duration {
	p.t.Helper()
	start := time.Now()
	for {
		missing := -1
		for k := 0; k < probeKeys; k++ {
			if p.owner(k, 150*time.Millisecond, exclude) < 0 {
				missing = k
				break
			}
		}
		if missing < 0 {
			return time.Since(start)
		}
		if time.Since(start) > limit {
			p.t.Fatalf("%s: key %d still unowned after %v", what, missing, limit)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// checkExclusive fails on any two processes' overlapping spans of one key.
func (p *probes) checkExclusive() {
	p.t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	byKey := map[int][]*probeSpan{}
	for _, sp := range p.spans {
		byKey[sp.key] = append(byKey[sp.key], sp)
	}
	total := 0
	for key, sps := range byKey {
		sort.Slice(sps, func(i, j int) bool { return sps[i].start < sps[j].start })
		total += len(sps)
		for i := 1; i < len(sps); i++ {
			for j := 0; j < i; j++ {
				a, b := sps[j], sps[i]
				if a.proc != b.proc && b.start < a.end {
					p.t.Errorf("key %d served by two processes at once: probe %d (%s) %v..%v and probe %d (%s) %v..%v (overlap %v)",
						key, a.proc, p.procs[a.proc].task, time.Unix(0, a.start).Format(time.StampMicro), time.Unix(0, a.end).Format(time.StampMicro),
						b.proc, p.procs[b.proc].task, time.Unix(0, b.start).Format(time.StampMicro), time.Unix(0, b.end).Format(time.StampMicro),
						time.Duration(a.end-b.start))
				}
			}
		}
	}
	p.t.Logf("checked %d ownership spans over %d keys: no double ownership", total, len(byKey))
}

func TestLeasedConsistency(t *testing.T) {
	root := findProjectRoot()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// An admin key, minted against the server's database.
	mint := exec.CommandContext(ctx, "./bin/ranger", "apikey", "create", "--name", "e2e-leased", "--role", "admin")
	mint.Dir = root
	mint.Env = append(os.Environ(), "DATABASE_URL="+e2eDatabaseURL) //nolint:forbidigo // child-process env
	out, err := mint.Output()
	if err != nil {
		t.Fatalf("mint admin key: %v", err)
	}
	key := strings.TrimSpace(string(out))

	// The probe binary.
	bin := filepath.Join(t.TempDir(), "leaseprobe")
	build := exec.CommandContext(ctx, "go", "build", "-tags", "e2e", "-o", bin, "./e2e/leaseprobe")
	build.Dir = root
	build.Stdout, build.Stderr = os.Stdout, os.Stderr
	if err := build.Run(); err != nil {
		t.Fatalf("build leaseprobe: %v", err)
	}

	// The LEASED job.
	c := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, baseURL), apiKey(key))
	jobs := jobsv1connect.NewJobsServiceClient(c)
	if _, err := jobs.CreateJob(ctx, &pb.CreateJobRequest{Namespace: "e2e", Name: "leased", Spec: &pb.JobSpec{
		Consistency:   sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED,
		TaskTtl:       durationpb.New(leasedTTL),
		LeaseDuration: durationpb.New(leasedDuration),
		Balancer:      "weighted-move",
	}}); err != nil {
		t.Fatalf("create leased job: %v", err)
	}

	p := newProbes(t, bin, []string{"RANGER_TARGET=" + baseURL, "RANGER_API_KEY=" + key, "RANGER_JOB=e2e/leased"})
	tasks := []string{"task-0", "task-1", "task-2"}
	procOf := map[string]int{}
	for _, task := range tasks {
		procOf[task] = p.start(task)
	}
	gap := lease.Gap(leasedDuration)
	// A new job is published all-PENDING until its leader's quarantine ends.
	took := p.waitCovered("bootstrap", lease.Quarantine(leasedDuration)+gap+10*time.Second, nil)
	t.Logf("bootstrap: every key served after %v", took)
	bound := gap + recoverySlack

	// 1. kill -9 the owner of key 0.
	victim := p.owner(0, 150*time.Millisecond, nil)
	t.Logf("SIGKILL probe %d (%s)", victim, p.procs[victim].task)
	p.signal(victim, syscall.SIGKILL)
	p.wait(victim)
	took = p.waitCovered("after SIGKILL", bound+5*time.Second, map[int]bool{victim: true})
	t.Logf("after SIGKILL: every key served again after %v (bound %v)", took, bound)
	if took > bound {
		t.Errorf("recovery after SIGKILL took %v, want within lease_duration + δ + %v = %v", took, recoverySlack, bound)
	}
	// Restart it under the same task id (a new incarnation).
	procOf[p.procs[victim].task] = p.start(p.procs[victim].task)

	// 2. Stall an owner (SIGSTOP) past its lease: it must not serve when it
	// resumes until it holds a new lease and assignment.
	// forge:lint-disable-next-line forge-test-fixed-sleep: let the restarted task's predecessor clear and the job settle before the next fault; nothing to wait on
	time.Sleep(gap)
	stalled := p.owner(1, 150*time.Millisecond, nil)
	t.Logf("SIGSTOP probe %d (%s)", stalled, p.procs[stalled].task)
	p.signal(stalled, syscall.SIGSTOP)
	took = p.waitCovered("during SIGSTOP", bound+5*time.Second, map[int]bool{stalled: true})
	t.Logf("during SIGSTOP: every key served by the others after %v (bound %v)", took, bound)
	if took > bound {
		t.Errorf("recovery from a stalled owner took %v, want within %v", took, bound)
	}
	// forge:lint-disable-next-line forge-test-fixed-sleep: keep the owner stalled a while past the takeover, so it resumes holding a stale assignment
	time.Sleep(500 * time.Millisecond)
	p.signal(stalled, syscall.SIGCONT)
	// forge:lint-disable-next-line forge-test-fixed-sleep: let the resumed process run (and report any span it wrongly holds) before the next fault
	time.Sleep(2 * gap)

	// 3. Rolling restart: SIGTERM (graceful close) and restart each task.
	for _, task := range tasks {
		id := procOf[task]
		p.signal(id, syscall.SIGTERM)
		p.wait(id)
		procOf[task] = p.start(task)
		took = p.waitCovered("rolling restart of "+task, bound+5*time.Second, nil)
		t.Logf("rolling restart of %s: every key served after %v", task, took)
	}
	// forge:lint-disable-next-line forge-test-fixed-sleep: collect the probes' last span reports (flushed every 20ms) before checking
	time.Sleep(time.Second)
	p.checkExclusive()
}

func apiKey(key string) connect.ClientInterceptor {
	return func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			if info, ok := connect.CallInfoForClientContext(ctx); ok {
				info.RequestHeader().Set(rangerclient.APIKeyHeader, key)
			}
			return next(ctx, spec)
		}
	}
}
