// Package operator is `ranger operator`: the Kubernetes operator that
// reconciles RangerJob custom resources (ranger.reliantlabs.io/v1alpha1) into
// Ranger jobs and job-scoped API keys delivered as Secrets.
// docs/design/operator.md is the design; docs/kubernetes.md the user guide.
//
// It is a client of Ranger's public API (an admin key, never the database)
// and of the Kubernetes API through client-go's dynamic client, informers and
// work queue. It links nothing that registers client-go's built-in scheme —
// no typed Clientset, no controller-runtime, no client-go leader election —
// which deps_test.go enforces (Decision 8).
//
//forge:not-a-component: built only by the `ranger operator` command, never by the server root
package operator
