package operator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
)

// Work-queue and loop tuning (design Decision 6): per RangerJob, retries back
// off exponentially from 1 s to 5 min; overall, a token bucket of 10 per
// second (burst 100) bounds how fast a mass failure (Ranger down, every
// RangerJob failing at once) can hit Ranger and the API server when it
// recovers. Retries never stop: a level-based controller that gave up would
// leave the RangerJob wrong forever.
const (
	retryBaseDelay = time.Second
	retryMaxDelay  = 5 * time.Minute
	retryRate      = 10
	retryBurst     = 100

	// requeueJitter spreads the periodic resync of RangerJobs created
	// together, ±10% of the interval, so they do not all call Ranger on the
	// same tick forever.
	requeueJitter = 0.1

	// conflictRetryDelay is how soon a write conflict (stale resourceVersion)
	// is retried: long enough for the informer cache to catch up with the
	// write that won, short enough to feel immediate, and not counted as a
	// failure for backoff.
	conflictRetryDelay = 250 * time.Millisecond

	// depthReportInterval is how often the queue-depth gauge is refreshed.
	depthReportInterval = time.Second

	// MinWorkers and MaxWorkers bound ControllerConfig.Workers.
	MinWorkers = 1
	MaxWorkers = 64
)

// secretInformerGVR is core/v1 Secrets for the controller's informers (the
// reconciler keeps its own handle on the same resource for writes).
var secretInformerGVR = schema.GroupVersionResource{Version: "v1", Resource: "secrets"}

// ReconcileFunc reconciles one RangerJob; (*Reconciler).Reconcile fits it.
type ReconcileFunc func(ctx context.Context, namespace, name string) (Result, error)

// ControllerConfig configures a Controller.
type ControllerConfig struct {
	Client dynamic.Interface
	// Namespaces are the namespaces to watch; a single metav1.NamespaceAll
	// ("") entry watches every namespace.
	Namespaces []string
	// Workers is the number of concurrent reconciles, 1 to 64.
	Workers int
	// Instance is this operator's instance name (a DNS label of at most 40
	// characters; empty means "default"). The Secret informer selects only
	// Secrets labelled with it, so one instance never sees, and never
	// reconciles because of, another instance's credentials (design M4).
	Instance string
	Logger   *slog.Logger
}

// Controller feeds RangerJob reconciles from informers and a rate-limited work
// queue. It is the shared half of every operator replica: it knows nothing of
// Ranger or of what a reconcile does, only when to run one.
//
// Informers are client-go's cache.SharedIndexInformer over cache.ListWatch on
// the dynamic client (not dynamicinformer, whose factory imports the typed
// informers package and with it the built-in scheme; design Decision 8): one
// for RangerJobs and one for operator-labelled Secrets per watched namespace.
// Both only enqueue the key of the RangerJob an event concerns; the reconcile
// re-reads everything, so a lost or coalesced event cannot make it act on
// stale information.
type Controller struct {
	cfg ControllerConfig
	log *slog.Logger

	jobs    map[string]cache.SharedIndexInformer // by watched namespace
	secrets map[string]cache.SharedIndexInformer
	queue   workqueue.TypedRateLimitingInterface[types.NamespacedName]

	synced atomic.Bool
	// jitter returns a value in [-1, 1); a field so tests are deterministic.
	jitter func() float64
}

// NewController builds the informers and the queue; nothing runs until Run.
func NewController(cfg ControllerConfig) (*Controller, error) {
	if cfg.Client == nil {
		return nil, errors.New("operator: controller needs a Kubernetes client")
	}
	if cfg.Workers < MinWorkers || cfg.Workers > MaxWorkers {
		return nil, fmt.Errorf("operator: workers %d must be between %d and %d", cfg.Workers, MinWorkers, MaxWorkers)
	}
	if len(cfg.Namespaces) == 0 {
		return nil, errors.New("operator: controller needs at least one namespace to watch")
	}
	if cfg.Instance == "" {
		cfg.Instance = DefaultInstance
	}
	if err := ValidateInstance(cfg.Instance); err != nil {
		return nil, err
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	c := &Controller{
		cfg:     cfg,
		log:     log,
		jobs:    make(map[string]cache.SharedIndexInformer, len(cfg.Namespaces)),
		secrets: make(map[string]cache.SharedIndexInformer, len(cfg.Namespaces)),
		jitter:  func() float64 { return rand.Float64()*2 - 1 },
		queue: workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedMaxOfRateLimiter(
			workqueue.NewTypedItemExponentialFailureRateLimiter[types.NamespacedName](retryBaseDelay, retryMaxDelay),
			&workqueue.TypedBucketRateLimiter[types.NamespacedName]{Limiter: rate.NewLimiter(rate.Limit(retryRate), retryBurst)},
		)),
	}
	managed := fmt.Sprintf("%s=%s,%s=%s", v1alpha1.LabelManagedBy, v1alpha1.ManagedBy, v1alpha1.LabelOperatorInstance, cfg.Instance)
	for _, ns := range cfg.Namespaces {
		if _, dup := c.jobs[ns]; dup {
			continue
		}
		ji := c.newInformer(v1alpha1.GroupVersionResource, ns, "")
		si := c.newInformer(secretInformerGVR, ns, managed)
		if _, err := ji.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    c.enqueueJob,
			UpdateFunc: func(_, obj any) { c.enqueueJob(obj) },
			DeleteFunc: c.enqueueJob,
		}); err != nil {
			return nil, fmt.Errorf("operator: watch RangerJobs: %w", err)
		}
		if _, err := si.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    c.enqueueSecretOwner,
			UpdateFunc: func(_, obj any) { c.enqueueSecretOwner(obj) },
			DeleteFunc: c.enqueueSecretOwner,
		}); err != nil {
			return nil, fmt.Errorf("operator: watch Secrets: %w", err)
		}
		c.jobs[ns], c.secrets[ns] = ji, si
	}
	return c, nil
}

// newInformer lists and watches gvr in namespace ("" is all), restricted to
// objects matching selector. Resync is off: the reconciler requeues itself, and
// a resync would only replay cached state.
func (c *Controller) newInformer(gvr schema.GroupVersionResource, namespace, selector string) cache.SharedIndexInformer {
	res := c.cfg.Client.Resource(gvr).Namespace(namespace)
	var match labels.Selector
	if selector != "" {
		var err error
		if match, err = labels.Parse(selector); err != nil {
			panic(fmt.Sprintf("operator: invalid built-in label selector %q: %v", selector, err))
		}
	}
	lw := &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, o metav1.ListOptions) (runtime.Object, error) {
			o.LabelSelector = selector
			return res.List(ctx, o)
		},
		WatchFuncWithContext: func(ctx context.Context, o metav1.ListOptions) (watch.Interface, error) {
			o.LabelSelector = selector
			w, err := res.Watch(ctx, o)
			if err != nil || match == nil {
				return w, err
			}
			// The API server applies the selector to a watch, so this never
			// drops anything there. It keeps the instance boundary (M4) a
			// property of this code rather than of the server honouring a
			// query parameter, and holds for a client that does not.
			return watch.Filter(w, selectorFilter(match)), nil
		},
	}
	// The wrapper tells the reflector whether this client can stream the
	// initial list (WatchList); the fake client used in tests cannot, and
	// dynamicinformer does the same for the same reason.
	inf := cache.NewSharedIndexInformerWithOptions(cache.ToListWatcherWithWatchListSemantics(lw, c.cfg.Client), &unstructured.Unstructured{}, cache.SharedIndexInformerOptions{
		ObjectDescription: gvr.String(),
	})
	// A watch that cannot be established (missing CRD, RBAC) retries with
	// backoff forever and the caches never sync; say so in the operator's own
	// log, where an operator will look, instead of only in klog's.
	_ = inf.SetWatchErrorHandlerWithContext(func(ctx context.Context, _ *cache.Reflector, err error) {
		c.log.WarnContext(ctx, "watch failed; retrying", "resource", gvr.String(), "namespace", namespace, "error", err)
	})
	return inf
}

// Ready reports whether every informer has synced its cache.
func (c *Controller) Ready() bool { return c.synced.Load() }

// RangerJobs is the ObjectGetter over the RangerJob caches.
func (c *Controller) RangerJobs(namespace, name string) (*unstructured.Unstructured, error) {
	return getFromCache(c.jobs, v1alpha1.GroupVersionResource.GroupResource(), namespace, name)
}

// Secrets is the ObjectGetter over the operator-labelled Secret caches. A
// Secret the operator did not label is, by design, not found.
func (c *Controller) Secrets(namespace, name string) (*unstructured.Unstructured, error) {
	return getFromCache(c.secrets, secretInformerGVR.GroupResource(), namespace, name)
}

// getFromCache returns a copy of the cached object, so a caller may modify it
// to build an update without corrupting the shared cache.
func getFromCache(informers map[string]cache.SharedIndexInformer, gr schema.GroupResource, namespace, name string) (*unstructured.Unstructured, error) {
	inf, ok := informers[namespace]
	if !ok {
		inf, ok = informers[metav1.NamespaceAll]
	}
	if !ok {
		return nil, apierrors.NewNotFound(gr, name)
	}
	obj, exists, err := inf.GetIndexer().GetByKey(namespace + "/" + name)
	if err != nil {
		return nil, err
	}
	u, isU := obj.(*unstructured.Unstructured)
	if !exists || !isU {
		return nil, apierrors.NewNotFound(gr, name)
	}
	return u.DeepCopy(), nil
}

// watchedNamespaces renders a namespace list for logs: "" is every namespace.
func watchedNamespaces(ns []string) string {
	if len(ns) == 1 && ns[0] == metav1.NamespaceAll {
		return "*"
	}
	return strings.Join(ns, ",")
}

// objectOf unwraps a delete tombstone.
func objectOf(obj any) (*unstructured.Unstructured, bool) {
	if t, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = t.Obj
	}
	u, ok := obj.(*unstructured.Unstructured)
	return u, ok
}

func (c *Controller) enqueueJob(obj any) {
	if u, ok := objectOf(obj); ok {
		c.queue.Add(types.NamespacedName{Namespace: u.GetNamespace(), Name: u.GetName()})
	}
}

// selectorFilter keeps the watch events of objects match selects. Only object
// events are filtered: a BOOKMARK carries no labels, and the one that ends a
// streaming initial list (annotation k8s.io/initial-events-end) is what
// completes the informer's sync; dropping it would leave the cache unsynced,
// and the operator unready, forever.
func selectorFilter(match labels.Selector) func(watch.Event) (watch.Event, bool) {
	return func(e watch.Event) (watch.Event, bool) {
		switch e.Type {
		case watch.Added, watch.Modified, watch.Deleted:
		default:
			return e, true
		}
		u, ok := e.Object.(*unstructured.Unstructured)
		return e, !ok || match.Matches(labels.Set(u.GetLabels()))
	}
}

// enqueueSecretOwner enqueues the RangerJob a credential Secret belongs to,
// through its controller owner reference: the authoritative link, the one the
// garbage collector uses. A Secret carries the owner's UID in a label, not its
// name (a name can be 253 characters, a label value holds 63; design H2), so
// a Secret with no such reference has no owner to find.
func (c *Controller) enqueueSecretOwner(obj any) {
	u, ok := objectOf(obj)
	if !ok {
		return
	}
	if owner, ok := ownerName(u); ok {
		c.queue.Add(types.NamespacedName{Namespace: u.GetNamespace(), Name: owner})
	}
}

func ownerName(u *unstructured.Unstructured) (string, bool) {
	for _, ref := range u.GetOwnerReferences() {
		if ref.Controller != nil && *ref.Controller && ref.Kind == v1alpha1.Kind {
			if gv, err := schema.ParseGroupVersion(ref.APIVersion); err == nil && gv.Group == v1alpha1.Group {
				return ref.Name, true
			}
		}
	}
	return "", false
}

// Run syncs the caches, then reconciles RangerJobs with Workers goroutines
// until ctx ends. A RangerJob is never reconciled by two workers at once (the
// queue hands a key to one worker until it is Done, re-queueing it if it was
// added meanwhile). It returns once the workers and informers have stopped:
// nil when ctx ended.
func (c *Controller) Run(ctx context.Context, reconcile ReconcileFunc) error {
	if reconcile == nil {
		return errors.New("operator: controller needs a reconcile function")
	}
	var informers sync.WaitGroup
	var syncs []cache.InformerSynced
	for _, m := range []map[string]cache.SharedIndexInformer{c.jobs, c.secrets} {
		for _, inf := range m {
			informers.Add(1)
			go func() { defer informers.Done(); inf.RunWithContext(ctx) }()
			syncs = append(syncs, inf.HasSynced)
		}
	}
	defer informers.Wait()
	defer c.queue.ShutDown()

	if !cache.WaitForNamedCacheSyncWithContext(ctx, syncs...) {
		return nil // ctx ended before the caches synced
	}
	c.synced.Store(true)
	defer c.synced.Store(false)
	c.log.InfoContext(ctx, "caches synced; reconciling", "workers", c.cfg.Workers, "namespaces", watchedNamespaces(c.cfg.Namespaces))

	var workers sync.WaitGroup
	for range c.cfg.Workers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for c.processNext(ctx, reconcile) {
			}
		}()
	}
	workers.Add(1)
	go func() { defer workers.Done(); c.reportDepth(ctx) }()

	<-ctx.Done()
	c.queue.ShutDown()
	workers.Wait()
	return nil
}

// processNext reconciles one key; false means the queue is shut down.
func (c *Controller) processNext(ctx context.Context, reconcile ReconcileFunc) bool {
	key, shutdown := c.queue.Get()
	if shutdown {
		return false
	}
	defer c.queue.Done(key)

	res, err := c.safeReconcile(ctx, reconcile, key)
	switch {
	case err == nil:
		c.queue.Forget(key)
		if res.RequeueAfter > 0 {
			c.queue.AddAfter(key, c.withJitter(res.RequeueAfter))
		}
	case apierrors.IsConflict(err):
		c.queue.AddAfter(key, conflictRetryDelay)
	default:
		if ctx.Err() == nil {
			c.log.WarnContext(ctx, "reconcile failed; retrying with backoff",
				"rangerjob", key.String(), "retries", c.queue.NumRequeues(key)+1, "error", err)
		}
		c.queue.AddRateLimited(key)
	}
	return true
}

// safeReconcile turns a panic in the reconciler into an error: one RangerJob
// that trips a bug must not take the operator (and every other RangerJob's
// reconcile) down with it. The panic is counted and logged with its stack.
func (c *Controller) safeReconcile(ctx context.Context, reconcile ReconcileFunc, key types.NamespacedName) (res Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			metrics.RecordPanic(ctx, "operator")
			c.log.ErrorContext(ctx, "reconcile panicked", "rangerjob", key.String(), "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
			res, err = Result{}, fmt.Errorf("operator: reconcile panicked: %v", r)
		}
	}()
	return reconcile(ctx, key.Namespace, key.Name)
}

func (c *Controller) withJitter(d time.Duration) time.Duration {
	return d + time.Duration(float64(d)*requeueJitter*c.jitter())
}

// reportDepth keeps the queue-depth gauge (an up/down counter) equal to the
// queue's length, sampled once a second, and takes its share back on exit.
func (c *Controller) reportDepth(ctx context.Context) {
	var reported int64
	defer func() { metrics.AddOperatorQueueDepth(context.WithoutCancel(ctx), -reported) }()
	t := time.NewTicker(depthReportInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n := int64(c.queue.Len()); n != reported {
				metrics.AddOperatorQueueDepth(ctx, n-reported)
				reported = n
			}
		}
	}
}
