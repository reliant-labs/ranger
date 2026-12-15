package v1alpha1

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

func ptr[T any](v T) *T { return &v }

func base(edit func(*RangerJob)) *RangerJob {
	rj := &RangerJob{ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "cart", UID: "uid-1"}}
	if edit != nil {
		edit(rj)
	}
	return rj
}

func TestDesiredDefaultsAndIdentity(t *testing.T) {
	d, err := base(nil).Desired(Options{})
	if err != nil {
		t.Fatal(err)
	}
	if d.Namespace != "shop" || d.Name != "cart" {
		t.Errorf("identity = %s/%s", d.Namespace, d.Name)
	}
	if d.Spec.GetConsistency() != sharedv1.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED || d.Spec.GetHash() != sharedv1.HashFunction_HASH_FUNCTION_UNSPECIFIED ||
		d.Spec.GetBalancer() != "" || d.Spec.GetMembershipSource() != "" || d.Spec.GetTaskTtl() != nil || d.Spec.GetMinReplicas() != 0 {
		t.Errorf("unset fields must stay unset: %v", d.Spec)
	}
	want := map[string]string{
		JobLabelManagedBy: ManagedBy, JobLabelOwnerUID: "uid-1", JobLabelOwnerNamespace: "shop", JobLabelOwnerName: "cart",
	}
	if len(d.Labels) != 4 {
		t.Errorf("labels = %v", d.Labels)
	}
	for k, v := range want {
		if d.Labels[k] != v {
			t.Errorf("label %s = %q", k, d.Labels[k])
		}
	}
}

func TestDesiredMapsEveryField(t *testing.T) {
	rj := base(func(rj *RangerJob) {
		s := &rj.Spec
		s.Description = "the cart"
		s.Balancer = "weighted-move"
		s.BalancerParams = map[string]any{"move_churn": 0.09, "nested": map[string]any{"a": []any{"x", 1.0}}}
		s.Hash = HashPrehashed
		s.MinReplicas, s.MaxReplicas = ptr(int32(2)), ptr(int32(3))
		s.RebalanceInterval, s.TaskTTL = "45s", "20s"
		s.MembershipSource = MembershipKubernetes
		s.MembershipSourceParams = &MembershipSourceParams{Service: "cart-svc", Port: "grpc", AddressType: "IPv6", ManagedBy: "*"}
		s.LoadSource = "router"
		s.LoadSourceParams = map[string]any{"k": "v"}
		s.Consistency = ConsistencyLeased
		s.LeaseDuration = "10s"
		s.HistoryLimit = ptr(int32(5))
	})
	d, err := rj.Desired(Options{})
	if err != nil {
		t.Fatal(err)
	}
	s := d.Spec
	if d.Description != "the cart" || s.Balancer != "weighted-move" || s.Hash != sharedv1.HashFunction_HASH_FUNCTION_PREHASHED ||
		s.MinReplicas != 2 || s.MaxReplicas != 3 || s.RebalanceInterval.AsDuration() != 45*time.Second || s.TaskTtl.AsDuration() != 20*time.Second ||
		s.MembershipSource != "kubernetes" || s.LoadSource != "router" || s.Consistency != sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED ||
		s.LeaseDuration.AsDuration() != 10*time.Second || s.HistoryLimit != 5 {
		t.Errorf("spec = %v", s)
	}
	if got := s.BalancerParams.AsMap(); got["move_churn"] != 0.09 || got["nested"].(map[string]any)["a"].([]any)[0] != "x" {
		t.Errorf("balancer params = %v", got)
	}
	if got := s.LoadSourceParams.AsMap(); got["k"] != "v" {
		t.Errorf("load params = %v", got)
	}
	// Snake-case keys on the wire, the CR's namespace, only what is set.
	want := map[string]any{"namespace": "shop", "service": "cart-svc", "port": "grpc", "address_type": "IPv6", "managed_by": "*"}
	got := s.MembershipSourceParams.AsMap()
	if len(got) != len(want) {
		t.Errorf("membership params = %v", got)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("membership %s = %v, want %v", k, got[k], v)
		}
	}
}

func TestDesiredHashAndConsistencyEnums(t *testing.T) {
	for _, tc := range []struct {
		hash string
		want sharedv1.HashFunction
	}{{HashXXH64, sharedv1.HashFunction_HASH_FUNCTION_XXH64_63}, {HashPrehashed, sharedv1.HashFunction_HASH_FUNCTION_PREHASHED}} {
		d, err := base(func(rj *RangerJob) { rj.Spec.Hash = tc.hash }).Desired(Options{})
		if err != nil || d.Spec.Hash != tc.want {
			t.Errorf("hash %s = %v, %v", tc.hash, d.Spec.GetHash(), err)
		}
	}
	d, err := base(func(rj *RangerJob) { rj.Spec.Consistency = ConsistencyEventual }).Desired(Options{})
	if err != nil || d.Spec.Consistency != sharedv1.ConsistencyMode_CONSISTENCY_MODE_EVENTUAL {
		t.Errorf("EVENTUAL = %v, %v", d.Spec.GetConsistency(), err)
	}
}

func TestDesiredKubernetesMembershipDefaults(t *testing.T) {
	d, err := base(func(rj *RangerJob) { rj.Spec.MembershipSource = MembershipKubernetes }).Desired(Options{})
	if err != nil {
		t.Fatal(err)
	}
	got := d.Spec.MembershipSourceParams.AsMap()
	if len(got) != 2 || got["namespace"] != "shop" || got["service"] != "cart" {
		t.Errorf("membership params = %v, want the CR's namespace and name only", got)
	}
	// The Service defaults to metadata.name even when jobName differs, and the
	// namespace never follows jobNamespace.
	d, err = base(func(rj *RangerJob) {
		rj.Spec.MembershipSource = MembershipKubernetes
		rj.Spec.JobName, rj.Spec.JobNamespace = "cart-v2", "prod"
	}).Desired(Options{AllowJobNamespaceOverride: true})
	if err != nil {
		t.Fatal(err)
	}
	got = d.Spec.MembershipSourceParams.AsMap()
	if got["namespace"] != "shop" || got["service"] != "cart" || d.Namespace != "prod" || d.Name != "cart-v2" {
		t.Errorf("job %s/%s membership = %v", d.Namespace, d.Name, got)
	}
	// Heartbeat jobs have no membership params at all.
	d, _ = base(func(rj *RangerJob) { rj.Spec.MembershipSource = MembershipHeartbeat }).Desired(Options{})
	if d.Spec.MembershipSourceParams != nil {
		t.Errorf("heartbeat params = %v", d.Spec.MembershipSourceParams)
	}
}

func TestDesiredJobIdentityOverrides(t *testing.T) {
	d, err := base(func(rj *RangerJob) { rj.Spec.JobName = "cart-ranger" }).Desired(Options{})
	if err != nil || d.Name != "cart-ranger" || d.Namespace != "shop" {
		t.Errorf("jobName: %+v, %v", d, err)
	}
	// A namespace equal to the CR's own needs no override.
	d, err = base(func(rj *RangerJob) { rj.Spec.JobNamespace = "shop" }).Desired(Options{})
	if err != nil || d.Namespace != "shop" {
		t.Errorf("same jobNamespace: %+v, %v", d, err)
	}
	d, err = base(func(rj *RangerJob) { rj.Spec.JobNamespace = "prod" }).Desired(Options{AllowJobNamespaceOverride: true})
	if err != nil || d.Namespace != "prod" {
		t.Errorf("override allowed: %+v, %v", d, err)
	}
	// A CR whose metadata.name is not a Ranger name needs jobName.
	if _, err := base(func(rj *RangerJob) { rj.Name = "cart.v2" }).Desired(Options{}); err == nil {
		t.Error("a dotted metadata.name was accepted without jobName")
	}
	d, err = base(func(rj *RangerJob) { rj.Name = "cart.v2"; rj.Spec.JobName = "cart-v2" }).Desired(Options{})
	if err != nil || d.Name != "cart-v2" || d.Labels[JobLabelOwnerName] != "cart.v2" {
		t.Errorf("jobName rescue: %+v, %v", d, err)
	}
}

func TestDesiredValidation(t *testing.T) {
	long := strings.Repeat("a", 64)
	for _, tc := range []struct {
		name string
		edit func(*RangerJob)
		opts Options
		want string
	}{
		{"jobNamespace refused", func(rj *RangerJob) { rj.Spec.JobNamespace = "prod" }, Options{}, "allow-job-namespace-override"},
		{"jobNamespace shape", func(rj *RangerJob) { rj.Spec.JobNamespace = "Prod" }, Options{AllowJobNamespaceOverride: true}, "spec.jobNamespace"},
		{"jobName shape", func(rj *RangerJob) { rj.Spec.JobName = "-x" }, Options{}, "spec.jobName"},
		{"metadata.name too long", func(rj *RangerJob) { rj.Name = long }, Options{}, "metadata.name"},
		{"metadata.name uppercase", func(rj *RangerJob) { rj.Name = "Cart" }, Options{}, "metadata.name"},
		{"hash enum", func(rj *RangerJob) { rj.Spec.Hash = "SHA1" }, Options{}, "spec.hash"},
		{"consistency enum", func(rj *RangerJob) { rj.Spec.Consistency = "STRONG" }, Options{}, "spec.consistency"},
		{"membershipSource enum", func(rj *RangerJob) { rj.Spec.MembershipSource = "zookeeper" }, Options{}, "spec.membershipSource"},
		{"minReplicas zero", func(rj *RangerJob) { rj.Spec.MinReplicas = ptr(int32(0)) }, Options{}, "spec.minReplicas"},
		{"maxReplicas 256", func(rj *RangerJob) { rj.Spec.MaxReplicas = ptr(int32(256)) }, Options{}, "spec.maxReplicas"},
		{"min above max", func(rj *RangerJob) { rj.Spec.MinReplicas, rj.Spec.MaxReplicas = ptr(int32(5)), ptr(int32(4)) }, Options{}, "must not exceed"},
		{"duration unparsable", func(rj *RangerJob) { rj.Spec.RebalanceInterval = "often" }, Options{}, "spec.rebalanceInterval"},
		{"duration zero", func(rj *RangerJob) { rj.Spec.TaskTTL = "0s" }, Options{}, "spec.taskTTL"},
		{"duration negative", func(rj *RangerJob) { rj.Spec.TaskTTL = "-5s" }, Options{}, "spec.taskTTL"},
		{"grace negative", func(rj *RangerJob) { rj.Spec.CredentialRotationGrace = "-1s" }, Options{}, "credentialRotationGrace"},
		{"grace unparsable", func(rj *RangerJob) { rj.Spec.CredentialRotationGrace = "x" }, Options{}, "credentialRotationGrace"},
		{"leaseDuration without LEASED", func(rj *RangerJob) { rj.Spec.LeaseDuration = "10s" }, Options{}, "needs spec.consistency"},
		{"leaseDuration with EVENTUAL", func(rj *RangerJob) { rj.Spec.Consistency, rj.Spec.LeaseDuration = ConsistencyEventual, "10s" }, Options{}, "needs spec.consistency"},
		{"membership params without kubernetes", func(rj *RangerJob) { rj.Spec.MembershipSourceParams = &MembershipSourceParams{Port: "x"} }, Options{}, "membershipSourceParams needs"},
		{"membership params with heartbeat", func(rj *RangerJob) {
			rj.Spec.MembershipSource, rj.Spec.MembershipSourceParams = MembershipHeartbeat, &MembershipSourceParams{}
		}, Options{}, "membershipSourceParams needs"},
		{"service shape", func(rj *RangerJob) {
			rj.Spec.MembershipSource, rj.Spec.MembershipSourceParams = MembershipKubernetes, &MembershipSourceParams{Service: "1svc"}
		}, Options{}, "membershipSourceParams.service"},
		{"addressType enum", func(rj *RangerJob) {
			rj.Spec.MembershipSource, rj.Spec.MembershipSourceParams = MembershipKubernetes, &MembershipSourceParams{AddressType: "IPv5"}
		}, Options{}, "addressType"},
		{"historyLimit", func(rj *RangerJob) { rj.Spec.HistoryLimit = ptr(int32(0)) }, Options{}, "historyLimit"},
		{"deletionPolicy enum", func(rj *RangerJob) { rj.Spec.DeletionPolicy = "Orphan" }, Options{}, "deletionPolicy"},
		{"role enum", func(rj *RangerJob) { rj.Spec.Credentials = []Credential{{Role: "admin", SecretName: "s"}} }, Options{}, "role"},
		{"secretName shape", func(rj *RangerJob) { rj.Spec.Credentials = []Credential{{Role: "proxy", SecretName: "Bad_Name"}} }, Options{}, "secretName"},
		{"secretName empty", func(rj *RangerJob) { rj.Spec.Credentials = []Credential{{Role: "proxy"}} }, Options{}, "secretName"},
		{"duplicate secretName", func(rj *RangerJob) {
			rj.Spec.Credentials = []Credential{{Role: "proxy", SecretName: "s"}, {Role: "routing", SecretName: "s"}}
		}, Options{}, "used twice"},
		{"nine credentials", func(rj *RangerJob) {
			for i := 0; i < 9; i++ {
				rj.Spec.Credentials = append(rj.Spec.Credentials, Credential{Role: "proxy", SecretName: "s" + string(rune('a'+i))})
			}
		}, Options{}, "at most 8"},
		{"key name too long", func(rj *RangerJob) {
			rj.Spec.Credentials = []Credential{{Role: "proxy", SecretName: strings.Repeat("a", 240)}}
		}, Options{}, "too long"},
		{"description too long", func(rj *RangerJob) { rj.Spec.Description = strings.Repeat("x", 1025) }, Options{}, "description"},
		{"param value structpb cannot hold", func(rj *RangerJob) { rj.Spec.BalancerParams = map[string]any{"x": math.Inf(1)} }, Options{}, "balancerParams"},
		{"param value of an unsupported type", func(rj *RangerJob) { rj.Spec.LoadSourceParams = map[string]any{"x": make(chan int)} }, Options{}, "loadSourceParams"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := base(tc.edit).Desired(tc.opts)
			var inv *InvalidSpecError
			if !errors.As(err, &inv) {
				t.Fatalf("err = %v, want *InvalidSpecError", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %q, want it to mention %q", err, tc.want)
			}
		})
	}
}

func TestDesiredReportsEveryProblem(t *testing.T) {
	_, err := base(func(rj *RangerJob) {
		rj.Spec.Hash = "x"
		rj.Spec.TaskTTL = "y"
		rj.Spec.Credentials = []Credential{{Role: "z", SecretName: "s"}}
	}).Desired(Options{})
	var inv *InvalidSpecError
	if !errors.As(err, &inv) || len(inv.Problems) != 3 {
		t.Fatalf("problems = %v", err)
	}
}

func TestDesiredAcceptsBoundaryValues(t *testing.T) {
	_, err := base(func(rj *RangerJob) {
		rj.Name = strings.Repeat("a", 63)
		rj.Spec.MinReplicas, rj.Spec.MaxReplicas = ptr(int32(1)), ptr(int32(255))
		rj.Spec.CredentialRotationGrace = "0s"
		rj.Spec.HistoryLimit = ptr(int32(1))
		for i := 0; i < MaxCredentials; i++ {
			rj.Spec.Credentials = append(rj.Spec.Credentials, Credential{Role: "dataplane", SecretName: "s" + string(rune('a'+i))})
		}
	}).Desired(Options{})
	if err != nil {
		t.Fatal(err)
	}
}

func TestHelpers(t *testing.T) {
	s := &RangerJobSpec{}
	if s.GracePeriod() != 0 || s.EffectiveDeletionPolicy() != DeletionDelete {
		t.Error("defaults")
	}
	s.CredentialRotationGrace, s.DeletionPolicy = "90s", DeletionRetain
	if s.GracePeriod() != 90*time.Second || s.EffectiveDeletionPolicy() != DeletionRetain {
		t.Error("explicit values")
	}
	if KeyName("u", "s") != "rangerjob/u/s" || KeyNamePrefix("u") != "rangerjob/u/" {
		t.Error("key names")
	}
}

func TestUnstructuredRoundTrip(t *testing.T) {
	rj := base(func(rj *RangerJob) {
		rj.Spec.BalancerParams = map[string]any{"a": "b"}
		rj.Spec.MinReplicas = ptr(int32(2))
		rj.Spec.Credentials = []Credential{{Role: "proxy", SecretName: "s"}}
		rj.Status.ObservedGeneration = 3
		rj.Status.Imbalance = ptr(1.5)
		rj.Status.Conditions = []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Live", LastTransitionTime: metav1.NewTime(time.Unix(1700000000, 0))}}
	})
	u, err := ToUnstructured(rj)
	if err != nil {
		t.Fatal(err)
	}
	if u.GetAPIVersion() != APIVersion || u.GetKind() != Kind || u.GetName() != "cart" {
		t.Errorf("object = %v", u.Object)
	}
	back, err := FromUnstructured(u)
	if err != nil {
		t.Fatal(err)
	}
	if back.Name != "cart" || back.UID != "uid-1" || *back.Spec.MinReplicas != 2 || back.Spec.Credentials[0].SecretName != "s" ||
		back.Status.ObservedGeneration != 3 || *back.Status.Imbalance != 1.5 || back.Spec.BalancerParams["a"] != "b" ||
		!back.Status.Conditions[0].LastTransitionTime.Equal(&rj.Status.Conditions[0].LastTransitionTime) {
		t.Errorf("round trip = %+v", back)
	}
	if _, err := FromUnstructured(nil); err == nil {
		t.Error("nil decoded")
	}
	bad := u.DeepCopy()
	bad.Object["spec"] = map[string]any{"minReplicas": "two"}
	if _, err := FromUnstructured(bad); err == nil {
		t.Error("a mistyped field decoded")
	}
}
