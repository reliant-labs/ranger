package operator

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/record"
)

// eventComponent is the reporting component on every Event the operator
// emits (kubectl describe shows it as "From").
const eventComponent = "ranger-operator"

// eventWriteTimeout bounds one Event write. Events are best effort: the
// broadcaster retries a few times and then drops, so a slow API server never
// holds up a reconcile (the recorder is asynchronous) or the shutdown.
const eventWriteTimeout = 10 * time.Second

var eventsGVR = schema.GroupVersionResource{Version: "v1", Resource: "events"}

// dynamicEventSink stores Events through the dynamic client. It is
// record.EventSink for the same reason the rest of the operator avoids the
// typed clientset: client-go's own sink (tools/record's typed
// EventSinkImpl) takes a typed CoreV1 client, which links every built-in API
// group into the binary (design Decision 8).
type dynamicEventSink struct {
	client dynamic.Interface
}

var _ record.EventSink = dynamicEventSink{}

// toUnstructured converts a typed Event, setting the apiVersion and kind a
// typed object leaves empty.
func eventToUnstructured(e *corev1.Event) (*unstructured.Unstructured, error) {
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(e)
	if err != nil {
		return nil, fmt.Errorf("operator: encode event: %w", err)
	}
	u := &unstructured.Unstructured{Object: m}
	u.SetAPIVersion("v1")
	u.SetKind("Event")
	return u, nil
}

func eventFromUnstructured(u *unstructured.Unstructured) (*corev1.Event, error) {
	out := &corev1.Event{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, out); err != nil {
		return nil, fmt.Errorf("operator: decode event: %w", err)
	}
	return out, nil
}

func sinkContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), eventWriteTimeout)
}

// Create implements record.EventSink.
func (s dynamicEventSink) Create(e *corev1.Event) (*corev1.Event, error) {
	u, err := eventToUnstructured(e)
	if err != nil {
		return nil, err
	}
	ctx, cancel := sinkContext()
	defer cancel()
	got, err := s.client.Resource(eventsGVR).Namespace(e.Namespace).Create(ctx, u, metav1.CreateOptions{})
	if err != nil {
		return nil, err
	}
	return eventFromUnstructured(got)
}

// Update implements record.EventSink.
func (s dynamicEventSink) Update(e *corev1.Event) (*corev1.Event, error) {
	u, err := eventToUnstructured(e)
	if err != nil {
		return nil, err
	}
	ctx, cancel := sinkContext()
	defer cancel()
	got, err := s.client.Resource(eventsGVR).Namespace(e.Namespace).Update(ctx, u, metav1.UpdateOptions{})
	if err != nil {
		return nil, err
	}
	return eventFromUnstructured(got)
}

// Patch implements record.EventSink. The correlator sends a strategic merge
// patch (count and last timestamp of a repeated event), which core/v1 Events
// support.
func (s dynamicEventSink) Patch(old *corev1.Event, data []byte) (*corev1.Event, error) {
	ctx, cancel := sinkContext()
	defer cancel()
	got, err := s.client.Resource(eventsGVR).Namespace(old.Namespace).
		Patch(ctx, old.Name, types.StrategicMergePatchType, data, metav1.PatchOptions{})
	if err != nil {
		return nil, err
	}
	return eventFromUnstructured(got)
}

// NewEventRecorder returns a recorder that writes core/v1 Events about
// RangerJobs (or any unstructured object carrying apiVersion and kind, which
// is how the controller's informers hand them out) through client, and a
// shutdown function that flushes what is queued and stops the broadcaster.
//
// The scheme is empty on purpose: tools/reference.GetReference only consults it
// for an object whose own TypeMeta is empty, and unstructured objects always
// carry theirs. An object without a kind is an error the recorder logs and
// drops, never a panic.
func NewEventRecorder(client dynamic.Interface) (record.EventRecorder, func()) {
	b := record.NewBroadcaster()
	b.StartRecordingToSink(dynamicEventSink{client: client})
	r := b.NewRecorder(runtime.NewScheme(), corev1.EventSource{Component: eventComponent})
	return r, b.Shutdown
}
