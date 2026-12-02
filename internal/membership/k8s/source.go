// Package k8s is the kubernetes membership source: it watches the
// EndpointSlices of the Services kubernetes jobs name and derives each job's
// members from them (docs/design/kubernetes-membership.md).
//
// It is the only package that imports client-go, and only rest, tools/cache
// and tools/clientcmd at that, with a scheme of discovery/v1 alone
// (client.go): not the typed clients, whose shared scheme links every
// built-in API group, nor the Clientset or the generated informers. Nothing
// under pkg/ may import it; deps_test.go enforces both.
package k8s

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"

	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/membership"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
)

// DefaultMaxMembers bounds the members one Service may yield. A larger
// Service is an error (the job's last membership stands): an assignment over
// that many tasks is far past what Ranger is sized for, and a selector that
// matched a whole cluster is more likely.
const DefaultMaxMembers = 10_000

// errorLogEvery spaces repeated warnings about one failing watch.
const errorLogEvery = time.Minute

// terminatingMemory is how long a pod seen terminating in a slice update is
// still reported terminating (membership.Status.Terminating): longer than
// any sync interval and any task_ttl the guard judges over.
const terminatingMemory = 5 * time.Minute

// klogOnce routes client-go's logging (klog, a process global) into the
// first Source's logger. It runs before the first informer starts, so no
// client-go goroutine can be reading klog's logger while it is replaced.
var klogOnce sync.Once

// ErrNotAllowed is returned by Subscribe for a namespace the server's
// allowlist (ranger.kubernetes_namespaces) does not name.
var ErrNotAllowed = errors.New("namespace is not in ranger.kubernetes_namespaces")

// Deps holds dependencies for the kubernetes membership source.
type Deps struct {
	Logger *slog.Logger
	// Config is the server-wide control-plane config: the allowlist
	// (kubernetes_namespaces) and kubeconfig.
	Config *config.RangerConfig
}

// New creates the source from the server's configuration. It is nil, and
// the process never talks to a Kubernetes API, unless
// ranger.kubernetes_namespaces is set; set, with no API configuration found
// (in-cluster ServiceAccount, or ranger.kubeconfig), it is an
// error, so a misconfigured server fails at startup rather than at its first
// kubernetes job. Informers start only when a led job subscribes.
//
// forge:constructor
func New(deps Deps) (Service, error) {
	allow, err := membership.ParseAllowlist(deps.Config.GetKubernetesNamespaces())
	if err != nil {
		return nil, err
	}
	if !allow.Enabled() {
		return nil, nil
	}
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	rc, err := RESTConfig(deps.Config.GetKubeconfig())
	if err != nil {
		return nil, err
	}
	client, err := NewSliceClient(rc)
	if err != nil {
		return nil, err
	}
	deps.Logger.Info("kubernetes membership enabled", "host", rc.Host, "namespaces", deps.Config.GetKubernetesNamespaces())
	return NewForClient(client, allow, deps.Logger, 0), nil
}

// Source keeps one informer per watched (namespace, service), shared by
// every subscription to it on this replica and stopped with the last one.
type Source struct {
	client     SliceClient
	allow      membership.Allowlist
	log        *slog.Logger
	maxMembers int
	now        func() time.Time

	mu      sync.Mutex
	watches map[string]*sharedWatch
}

// NewForClient creates a Source over client (NewSliceClient, or a fake in
// tests) that may watch the namespaces allow names. maxMembers <= 0 means
// DefaultMaxMembers. It watches nothing until Subscribe.
func NewForClient(client SliceClient, allow membership.Allowlist, logger *slog.Logger, maxMembers int) *Source {
	if logger == nil {
		logger = slog.Default()
	}
	if maxMembers <= 0 {
		maxMembers = DefaultMaxMembers
	}
	return &Source{client: client, allow: allow, log: logger, maxMembers: maxMembers, now: time.Now, watches: map[string]*sharedWatch{}}
}

// RESTConfig is how the server reaches the Kubernetes API: the kubeconfig
// file when one is named (ranger.kubeconfig, for development), else the
// in-cluster ServiceAccount. Neither available is an error, so a server
// configured for the kubernetes source fails at startup rather than at its
// first job. $KUBECONFIG is deliberately not consulted: a server picking up
// whatever cluster its shell points at is a surprise, not a convenience.
func RESTConfig(kubeconfig string) (*rest.Config, error) {
	var (
		cfg *rest.Config
		err error
	)
	switch {
	case kubeconfig != "":
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	default:
		cfg, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, fmt.Errorf("kubernetes membership: no Kubernetes API configuration (in-cluster ServiceAccount, or ranger.kubeconfig / RANGER_KUBECONFIG): %w", err)
	}
	cfg.UserAgent = "ranger-membership"
	return cfg, nil
}

// Subscription is one runner's interest in a Service's members: a
// membership.Subscription.
type Subscription struct {
	src    *Source
	w      *sharedWatch
	params membership.KubernetesParams
	once   sync.Once
}

// Subscribe starts (or joins) the watch of p's Service.
//
// onChange is level-triggered: a call means "the members may have changed
// since you last read them", never what changed, so the subscriber reads
// Members after it. It is called once from Subscribe itself (the subscriber
// has not read yet), then from the informer's goroutines whenever the
// Service's slices change and when the watch first syncs. It must not block.
//
// The subscriber is registered before a new watch's informer starts, so no
// event of the watch can be delivered before the subscriber is there to be
// told; one joining a running watch is told by the call from Subscribe,
// whatever the watch delivered before it.
func (s *Source) Subscribe(p membership.KubernetesParams, onChange func()) (membership.Subscription, error) {
	if !s.allow.Allows(p.Namespace) {
		return nil, fmt.Errorf("kubernetes membership: %q: %w", p.Namespace, ErrNotAllowed)
	}
	s.mu.Lock()
	w := s.watches[p.Key()]
	fresh := w == nil
	if fresh {
		w = s.newWatch(p)
		s.watches[p.Key()] = w
	}
	sub := &Subscription{src: s, w: w, params: p}
	w.mu.Lock()
	w.subs[sub] = onChange
	w.mu.Unlock()
	if fresh {
		w.run()
	}
	s.mu.Unlock()
	onChange()
	return sub, nil
}

// Params are the parameters the subscription was made with.
func (sub *Subscription) Params() membership.KubernetesParams { return sub.params }

// Members derives the members of the subscription's Service from the
// informer's cache (membership.Subscription). A Service with more than
// MaxMembers members is an error.
func (sub *Subscription) Members() ([]store.Member, membership.Status, error) {
	st := sub.w.status()
	if !st.Synced {
		return nil, st, nil
	}
	objs := sub.w.informer.GetStore().List()
	slices := make([]*discoveryv1.EndpointSlice, 0, len(objs))
	for _, o := range objs {
		// The label checks repeat the server-side selector: cheap, and
		// they keep out a slice of another Service, or another manager's,
		// whatever the client did.
		if es, ok := o.(*discoveryv1.EndpointSlice); ok && sub.params.Selects(es.Labels) {
			slices = append(slices, es)
		}
	}
	members, skipped := Derive(slices, sub.params)
	st.Skipped = skipped
	st.Terminating = sub.w.terminating(Terminating(slices))
	if len(members) > sub.src.maxMembers {
		return nil, st, fmt.Errorf("kubernetes membership: service %s has %d members, more than the %d allowed", sub.params.Key(), len(members), sub.src.maxMembers)
	}
	return members, st, nil
}

// Close ends the subscription; the last one of a Service stops its watch.
// Idempotent.
func (sub *Subscription) Close() {
	sub.once.Do(func() {
		s := sub.src
		s.mu.Lock()
		defer s.mu.Unlock()
		w := sub.w
		w.mu.Lock()
		delete(w.subs, sub)
		last := len(w.subs) == 0
		w.mu.Unlock()
		if last {
			w.cancel()
			delete(s.watches, w.key)
		}
	})
}

// Allows reports whether namespace is in the allowlist.
func (s *Source) Allows(namespace string) bool { return s.allow.Allows(namespace) }

// Watching returns how many Services this replica watches (for tests and
// diagnostics).
func (s *Source) Watching() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.watches)
}

// sharedWatch is one Service's informer and what it has heard.
type sharedWatch struct {
	key      string
	log      *slog.Logger
	now      func() time.Time
	informer cache.SharedIndexInformer
	ctx      context.Context // the informer's; canceled with the last subscription
	cancel   context.CancelFunc

	mu   sync.Mutex
	subs map[*Subscription]func()

	heardAt atomic.Int64 // unix nanoseconds; 0: never

	errMu     sync.Mutex
	err       error
	errLogged time.Time

	// termMu guards seenTerminating: pod name -> when a slice update last
	// showed it terminating (see membership.Status.Terminating).
	termMu          sync.Mutex
	seenTerminating map[string]time.Time
	maxTerminating  int
}

// newWatch builds the watch of p's Service; run starts it.
func (s *Source) newWatch(p membership.KubernetesParams) *sharedWatch {
	klogOnce.Do(func() { klog.SetSlogLogger(s.log.With("component", "client-go")) })
	ctx, cancel := context.WithCancel(context.Background())
	w := &sharedWatch{
		ctx:    ctx,
		key:    p.Key(),
		log:    s.log.With("namespace", p.Namespace, "service", p.Service),
		now:    s.now,
		cancel: cancel,
		subs:   map[*Subscription]func(){},

		seenTerminating: map[string]time.Time{},
		maxTerminating:  2 * s.maxMembers,
	}
	client, ns := s.client, p.Namespace
	selector := discoveryv1.LabelServiceName + "=" + p.Service
	if p.ManagedBy != membership.AnyManager {
		selector += "," + discoveryv1.LabelManagedBy + "=" + p.ManagedBy
	}
	lw := &listWatch{ListWatch: cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			opts.LabelSelector = selector
			l, err := client.List(ctx, ns, opts)
			if err == nil {
				w.heard()
			}
			return l, err
		},
		WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			opts.LabelSelector = selector
			wi, err := client.Watch(ctx, ns, opts)
			if err != nil {
				return nil, err
			}
			w.heard()
			return stamped(wi, w.heard), nil
		},
	}}
	w.informer = cache.NewSharedIndexInformerWithOptions(lw, &discoveryv1.EndpointSlice{}, cache.SharedIndexInformerOptions{})
	_ = w.informer.SetTransform(stripManagedFields)
	_ = w.informer.SetWatchErrorHandlerWithContext(func(_ context.Context, _ *cache.Reflector, err error) { w.failed(err) })
	_, _ = w.informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { w.sawTerminating(obj); w.notify() },
		UpdateFunc: func(_, obj any) { w.sawTerminating(obj); w.notify() },
		DeleteFunc: func(any) { w.notify() },
	})
	return w
}

// run starts the informer. Call it once, after registering the subscriber
// that created the watch.
func (w *sharedWatch) run() {
	go w.informer.RunWithContext(w.ctx)
	go func() {
		// An empty Service yields no events: tell the subscribers when
		// the first list is in, so they need not wait for a poll.
		if cache.WaitForCacheSync(w.ctx.Done(), w.informer.HasSynced) {
			w.log.Info("kubernetes membership: watching endpointslices")
			w.notify()
		}
	}()
}

// sawTerminating remembers the terminating pods of a slice the informer
// delivered, so a state that lasted less than a sync is not missed.
func (w *sharedWatch) sawTerminating(obj any) {
	es, ok := obj.(*discoveryv1.EndpointSlice)
	if !ok {
		return
	}
	ids := Terminating([]*discoveryv1.EndpointSlice{es})
	if len(ids) == 0 {
		return
	}
	now := w.now()
	w.termMu.Lock()
	defer w.termMu.Unlock()
	for id, at := range w.seenTerminating {
		if now.Sub(at) >= terminatingMemory {
			delete(w.seenTerminating, id)
		}
	}
	for _, id := range ids {
		if _, known := w.seenTerminating[id]; !known && len(w.seenTerminating) >= w.maxTerminating {
			continue // bounded; the current slices still report it
		}
		w.seenTerminating[id] = now
	}
}

// terminating is the pods seen terminating within terminatingMemory, plus
// those terminating in current.
func (w *sharedWatch) terminating(current []string) map[string]bool {
	out := make(map[string]bool, len(current))
	for _, id := range current {
		out[id] = true
	}
	now := w.now()
	w.termMu.Lock()
	for id, at := range w.seenTerminating {
		if now.Sub(at) < terminatingMemory {
			out[id] = true
		}
	}
	w.termMu.Unlock()
	return out
}

func (w *sharedWatch) notify() {
	w.mu.Lock()
	fns := make([]func(), 0, len(w.subs))
	for _, fn := range w.subs {
		fns = append(fns, fn)
	}
	w.mu.Unlock()
	for _, fn := range fns {
		fn()
	}
}

// heard records that the API server answered; a pending error is over.
func (w *sharedWatch) heard() {
	w.heardAt.Store(w.now().UnixNano())
	w.errMu.Lock()
	recovered := w.err != nil
	w.err = nil
	w.errMu.Unlock()
	if recovered {
		w.log.Info("kubernetes membership: watch recovered")
	}
}

// failed records a list or watch failure. The informer retries with
// backoff and keeps its cache.
func (w *sharedWatch) failed(err error) {
	metrics.RecordMembershipSourceError(context.Background(), membership.Kubernetes)
	w.errMu.Lock()
	first := w.err == nil
	w.err = err
	logIt := first || w.now().Sub(w.errLogged) >= errorLogEvery
	if logIt {
		w.errLogged = w.now()
	}
	w.errMu.Unlock()
	if logIt {
		w.log.Warn("kubernetes membership: list/watch of endpointslices failed; keeping the last known members and retrying", "error", err)
	}
}

func (w *sharedWatch) status() membership.Status {
	st := membership.Status{Synced: w.informer.HasSynced()}
	if n := w.heardAt.Load(); n != 0 {
		st.LastHeard = time.Unix(0, n)
	}
	w.errMu.Lock()
	st.Err = w.err
	w.errMu.Unlock()
	return st
}

// listWatch is a ListWatch that always uses classic LIST then WATCH. One
// Service's slices are a handful of small objects, so a streaming watch-list
// buys nothing, and the fake client the tests use does not implement it.
type listWatch struct{ cache.ListWatch }

// IsWatchListSemanticsUnSupported tells the reflector to LIST then WATCH.
func (*listWatch) IsWatchListSemanticsUnSupported() bool { return true }

// stripManagedFields drops managedFields from cached slices: they are the
// bulk of each object, and nothing here reads them.
func stripManagedFields(obj any) (any, error) {
	if a, ok := obj.(metav1.ObjectMetaAccessor); ok {
		a.GetObjectMeta().SetManagedFields(nil)
	}
	return obj, nil
}

// stamped forwards a watch's events, calling heard for each (bookmarks
// included), so a quiet but healthy watch still reads as recently heard.
func stamped(in watch.Interface, heard func()) watch.Interface {
	s := &stampedWatch{in: in, out: make(chan watch.Event), done: make(chan struct{})}
	go func() {
		defer close(s.out)
		for ev := range in.ResultChan() {
			if ev.Type != watch.Error {
				heard()
			}
			select {
			case s.out <- ev:
			case <-s.done:
				return
			}
		}
	}()
	return s
}

type stampedWatch struct {
	in   watch.Interface
	out  chan watch.Event
	done chan struct{}
	once sync.Once
}

func (s *stampedWatch) Stop() {
	s.once.Do(func() {
		close(s.done)
		s.in.Stop()
	})
}

func (s *stampedWatch) ResultChan() <-chan watch.Event { return s.out }
