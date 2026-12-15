package operator

import (
	"errors"
	"fmt"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// The operator talks to the API server at a modest, bounded rate: a handful
// of reads and writes per RangerJob per resync, shared by every worker.
// client-go's defaults (5 QPS, burst 10) would starve 64 workers; these allow
// a few hundred RangerJobs at the default resync without ever letting a bug
// hammer the API server.
const (
	apiQPS   = 20
	apiBurst = 40

	userAgent = "ranger-operator"
)

// RESTConfig is how the operator reaches the Kubernetes API: the kubeconfig
// file when one is named (--kubeconfig / RANGER_KUBECONFIG, for development),
// else the in-cluster ServiceAccount. Neither available is an error, so an
// operator started outside a cluster fails at startup rather than at its first
// watch. $KUBECONFIG is deliberately not consulted: an operator that picks up
// whatever cluster its shell points at would write credentials Secrets into the
// wrong one (the same rule as the server's Kubernetes membership source).
func RESTConfig(kubeconfig string) (*rest.Config, error) {
	var (
		cfg *rest.Config
		err error
	)
	if kubeconfig != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		cfg, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, fmt.Errorf("operator: no Kubernetes API configuration (in-cluster ServiceAccount, or --kubeconfig / RANGER_KUBECONFIG): %w", err)
	}
	cfg.UserAgent = userAgent
	cfg.QPS, cfg.Burst = apiQPS, apiBurst
	return cfg, nil
}

// NewDynamicClient builds the one Kubernetes client the operator uses. The
// dynamic client reads and writes unstructured objects, so no scheme (and none
// of client-go's typed clientset) is linked into the binary (design Decision 8).
func NewDynamicClient(cfg *rest.Config) (dynamic.Interface, error) {
	if cfg == nil {
		return nil, errors.New("operator: nil Kubernetes REST config")
	}
	c, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("operator: kubernetes client: %w", err)
	}
	return c, nil
}
