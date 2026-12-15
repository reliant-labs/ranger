package operator

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// TestEventRecorderWritesEventsAboutUnstructuredRangerJobs proves the empty
// scheme is enough: the recorder builds the involved-object reference from the
// object's own apiVersion and kind, and the dynamic sink stores a core/v1
// Event in the RangerJob's namespace.
func TestEventRecorderWritesEventsAboutUnstructuredRangerJobs(t *testing.T) {
	fake := newFakeDynamic()
	rec, shutdown := NewEventRecorder(fake)
	defer shutdown()

	job := rangerJob("shop", "cart")
	rec.Event(job, corev1.EventTypeWarning, "DriftReverted", "the job was changed outside its RangerJob")

	var got *corev1.Event
	deadline := time.Now().Add(10 * time.Second)
	for got == nil {
		list, err := fake.Resource(eventsGVR).Namespace("shop").List(t.Context(), metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(list.Items) > 0 {
			got = &corev1.Event{}
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(list.Items[0].Object, got); err != nil {
				t.Fatal(err)
			}
		}
		if got == nil {
			if time.Now().After(deadline) {
				t.Fatal("no Event was written")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if got.Reason != "DriftReverted" || got.Type != corev1.EventTypeWarning || got.Source.Component != "ranger-operator" {
		t.Errorf("event = reason %q type %q component %q", got.Reason, got.Type, got.Source.Component)
	}
	if o := got.InvolvedObject; o.Kind != "RangerJob" || o.APIVersion != "ranger.reliantlabs.io/v1alpha1" || o.Name != "cart" || o.Namespace != "shop" || o.UID != "uid-cart" {
		t.Errorf("involved object = %+v", o)
	}
	if got.Namespace != "shop" {
		t.Errorf("event namespace = %q, want the RangerJob's", got.Namespace)
	}
}

func TestEventRecorderDropsObjectsWithoutAKindInsteadOfPanicking(t *testing.T) {
	fake := newFakeDynamic()
	rec, shutdown := NewEventRecorder(fake)
	defer shutdown()
	job := rangerJob("shop", "cart")
	delete(job.Object, "kind")
	delete(job.Object, "apiVersion")
	rec.Event(job, corev1.EventTypeNormal, "Synced", "ok") // must not panic
}
