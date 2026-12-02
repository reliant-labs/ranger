package k8s

import (
	"context"
	"fmt"

	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
)

// SliceClient lists and watches EndpointSlices: all the API the source uses.
type SliceClient interface {
	List(ctx context.Context, namespace string, opts metav1.ListOptions) (*discoveryv1.EndpointSliceList, error)
	Watch(ctx context.Context, namespace string, opts metav1.ListOptions) (watch.Interface, error)
}

// codecs decode discovery.k8s.io/v1 and nothing else. client-go's typed
// clients register every built-in API group in one scheme
// (k8s.io/client-go/kubernetes/scheme), which links all of k8s.io/api into
// the binary — about 30 MB for the one group read here (design Decision 7).
var codecs = func() serializer.CodecFactory {
	s := runtime.NewScheme()
	if err := discoveryv1.AddToScheme(s); err != nil {
		panic(fmt.Sprintf("kubernetes membership: register discovery/v1: %v", err))
	}
	return serializer.NewCodecFactory(s)
}()

// restSlices is a SliceClient over the API server's REST interface, with a
// scheme that knows discovery/v1 alone.
type restSlices struct{ rc rest.Interface }

// NewSliceClient creates a SliceClient for the API server cfg names.
func NewSliceClient(cfg *rest.Config) (SliceClient, error) {
	c := rest.CopyConfig(cfg)
	c.APIPath = "/apis"
	c.GroupVersion = &discoveryv1.SchemeGroupVersion
	c.NegotiatedSerializer = codecs.WithoutConversion()
	if c.ContentType == "" {
		c.ContentType = runtime.ContentTypeJSON
	}
	rc, err := rest.RESTClientFor(c)
	if err != nil {
		return nil, fmt.Errorf("kubernetes membership: %w", err)
	}
	return &restSlices{rc: rc}, nil
}

func (c *restSlices) List(ctx context.Context, namespace string, opts metav1.ListOptions) (*discoveryv1.EndpointSliceList, error) {
	out := &discoveryv1.EndpointSliceList{}
	err := c.rc.Get().Namespace(namespace).Resource("endpointslices").
		VersionedParams(&opts, metav1.ParameterCodec).Do(ctx).Into(out)
	return out, err
}

func (c *restSlices) Watch(ctx context.Context, namespace string, opts metav1.ListOptions) (watch.Interface, error) {
	opts.Watch = true
	return c.rc.Get().Namespace(namespace).Resource("endpointslices").
		VersionedParams(&opts, metav1.ParameterCodec).Watch(ctx)
}
