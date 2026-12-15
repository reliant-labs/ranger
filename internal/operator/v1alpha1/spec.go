package v1alpha1

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

// Limits the validation enforces. They mirror the CRD schema
// (charts/ranger/crds/rangerjobs.ranger.reliantlabs.io.yaml) so a CRD
// installed without its validations, or an older CRD after an upgrade, cannot
// get a value through that the API server would have refused.
const (
	maxNameLen        = 63
	maxDescriptionLen = 1024
	maxBalancerLen    = 253
	maxLoadSourceLen  = 63
	maxManagedByLen   = 253
	maxSecretNameLen  = 253
	maxReplicas       = 255

	// MaxKeyNameLen is the longest name Ranger accepts for an API key
	// (CreateAPIKeyRequest.name).
	MaxKeyNameLen = 253
)

var (
	// rangerNameRE is the pattern of a Ranger job name and namespace.
	rangerNameRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)
	// serviceNameRE is a Kubernetes Service name (a DNS-1035 label).
	serviceNameRE = regexp.MustCompile(`^[a-z]([-a-z0-9]*[a-z0-9])?$`)
	// secretNameRE is a Kubernetes Secret name (a DNS-1123 subdomain).
	secretNameRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
)

// KeyNamePrefix is the name prefix of every API key minted for the RangerJob
// with the given UID. Ranger's key name is the operator's ledger of what it
// minted (docs/design/operator.md, Decision 5).
func KeyNamePrefix(uid string) string { return "rangerjob/" + uid + "/" }

// KeyName is the name of the key minted for the credential delivered in
// secretName.
func KeyName(uid, secretName string) string { return KeyNamePrefix(uid) + secretName }

// FromUnstructured decodes a RangerJob read through the dynamic client or an
// informer. It never registers a scheme (Decision 8).
func FromUnstructured(u *unstructured.Unstructured) (*RangerJob, error) {
	if u == nil {
		return nil, fmt.Errorf("decode RangerJob: nil object")
	}
	rj := &RangerJob{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, rj); err != nil {
		return nil, fmt.Errorf("decode RangerJob %s/%s: %w", u.GetNamespace(), u.GetName(), err)
	}
	return rj, nil
}

// ToUnstructured encodes a RangerJob for the dynamic client. TypeMeta is
// filled in when empty.
func ToUnstructured(rj *RangerJob) (*unstructured.Unstructured, error) {
	cp := *rj
	if cp.APIVersion == "" {
		cp.APIVersion = APIVersion
	}
	if cp.Kind == "" {
		cp.Kind = Kind
	}
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&cp)
	if err != nil {
		return nil, fmt.Errorf("encode RangerJob %s/%s: %w", rj.Namespace, rj.Name, err)
	}
	return &unstructured.Unstructured{Object: m}, nil
}

// StatusToUnstructured encodes a status for the dynamic client's UpdateStatus.
func StatusToUnstructured(st *RangerJobStatus) (map[string]any, error) {
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(st)
	if err != nil {
		return nil, fmt.Errorf("encode RangerJob status: %w", err)
	}
	return m, nil
}

// Options are the operator settings the mapping depends on.
type Options struct {
	// AllowJobNamespaceOverride honors spec.jobNamespace (Decision 3).
	AllowJobNamespaceOverride bool
}

// InvalidSpecError lists everything wrong with a RangerJob, so one reconcile
// reports all of it rather than one problem per edit.
type InvalidSpecError struct{ Problems []string }

func (e *InvalidSpecError) Error() string {
	return "invalid spec: " + strings.Join(e.Problems, "; ")
}

// Desired is the Ranger job a RangerJob declares.
type Desired struct {
	// Namespace and Name identify the Ranger job.
	Namespace string
	Name      string

	Description string
	Spec        *jobsv1.JobSpec
	// Labels are the four operator labels (Decision 3) that mark the job as
	// owned by this RangerJob. Labels others put on the job are preserved.
	Labels map[string]string
}

// JobIdentity is the namespace and name of the Ranger job: spec.jobName and
// spec.jobNamespace over the RangerJob's own, the namespace override only when
// the operator allows it (Decision 3). It does not validate; Desired does.
func (rj *RangerJob) JobIdentity(opts Options) (namespace, name string) {
	namespace, name = rj.Namespace, rj.Name
	if rj.Spec.JobName != "" {
		name = rj.Spec.JobName
	}
	if rj.Spec.JobNamespace != "" && opts.AllowJobNamespaceOverride {
		namespace = rj.Spec.JobNamespace
	}
	return namespace, name
}

// GracePeriod is the parsed credentialRotationGrace (default 0).
func (s *RangerJobSpec) GracePeriod() time.Duration {
	if s.CredentialRotationGrace == "" {
		return 0
	}
	d, err := time.ParseDuration(s.CredentialRotationGrace)
	if err != nil || d < 0 {
		return 0
	}
	return d
}

// EffectiveDeletionPolicy is the policy with its default (Delete) applied.
func (s *RangerJobSpec) EffectiveDeletionPolicy() DeletionPolicy {
	if s.DeletionPolicy == DeletionRetain {
		return DeletionRetain
	}
	return DeletionDelete
}

// OwnerLabels are the labels that mark a Ranger job as managed by this
// RangerJob.
func OwnerLabels(rj *RangerJob) map[string]string {
	return map[string]string{
		JobLabelManagedBy:      ManagedBy,
		JobLabelOwnerUID:       string(rj.UID),
		JobLabelOwnerNamespace: rj.Namespace,
		JobLabelOwnerName:      rj.Name,
	}
}

// Desired validates the RangerJob and maps it to the Ranger job it declares:
// identity and defaults per Decision 3, one JobSpec field per spec field with
// unset fields left unset so the server's defaults apply. An *InvalidSpecError
// lists every problem found.
func (rj *RangerJob) Desired(opts Options) (*Desired, error) {
	v := &validator{}
	s := &rj.Spec

	namespace, name := rj.JobIdentity(opts)
	if s.JobName != "" {
		v.pattern("spec.jobName", name, maxNameLen, rangerNameRE, "a-z, 0-9 and '-'")
	} else if len(name) > maxNameLen || !rangerNameRE.MatchString(name) {
		v.addf("metadata.name %q is not a valid Ranger job name (at most %d characters of a-z, 0-9 and '-'); set spec.jobName", name, maxNameLen)
	}
	if s.JobNamespace != "" {
		v.pattern("spec.jobNamespace", s.JobNamespace, maxNameLen, rangerNameRE, "a-z, 0-9 and '-'")
		if s.JobNamespace != rj.Namespace && !opts.AllowJobNamespaceOverride {
			v.addf("spec.jobNamespace %q differs from the RangerJob's namespace %q, and the operator does not run with --allow-job-namespace-override", s.JobNamespace, rj.Namespace)
		}
	}
	if namespace == "" {
		v.addf("metadata.namespace is empty")
	}

	if len(s.Description) > maxDescriptionLen {
		v.addf("spec.description is longer than %d characters", maxDescriptionLen)
	}

	spec := &jobsv1.JobSpec{}
	if len(s.Balancer) > maxBalancerLen {
		v.addf("spec.balancer is longer than %d characters", maxBalancerLen)
	}
	spec.Balancer = s.Balancer
	spec.BalancerParams = v.params("spec.balancerParams", s.BalancerParams)

	switch s.Hash {
	case "":
	case HashXXH64:
		spec.Hash = sharedv1.HashFunction_HASH_FUNCTION_XXH64_63
	case HashPrehashed:
		spec.Hash = sharedv1.HashFunction_HASH_FUNCTION_PREHASHED
	default:
		v.addf("spec.hash %q must be %s or %s", s.Hash, HashXXH64, HashPrehashed)
	}

	minR := v.replicas("spec.minReplicas", s.MinReplicas)
	maxR := v.replicas("spec.maxReplicas", s.MaxReplicas)
	if s.MinReplicas != nil && s.MaxReplicas != nil && *s.MinReplicas > *s.MaxReplicas {
		v.addf("spec.minReplicas (%d) must not exceed spec.maxReplicas (%d)", *s.MinReplicas, *s.MaxReplicas)
	}
	spec.MinReplicas, spec.MaxReplicas = minR, maxR

	spec.RebalanceInterval = v.duration("spec.rebalanceInterval", s.RebalanceInterval, false)
	spec.TaskTtl = v.duration("spec.taskTTL", s.TaskTTL, false)

	switch s.MembershipSource {
	case "", MembershipHeartbeat:
	case MembershipKubernetes:
	default:
		v.addf("spec.membershipSource %q must be %s or %s", s.MembershipSource, MembershipHeartbeat, MembershipKubernetes)
	}
	spec.MembershipSource = s.MembershipSource
	if s.MembershipSourceParams != nil && s.MembershipSource != MembershipKubernetes {
		v.addf("spec.membershipSourceParams needs spec.membershipSource %s", MembershipKubernetes)
	}
	if s.MembershipSource == MembershipKubernetes {
		spec.MembershipSourceParams = v.kubernetesMembership(rj)
	}

	if len(s.LoadSource) > maxLoadSourceLen {
		v.addf("spec.loadSource is longer than %d characters", maxLoadSourceLen)
	}
	spec.LoadSource = s.LoadSource
	spec.LoadSourceParams = v.params("spec.loadSourceParams", s.LoadSourceParams)

	switch s.Consistency {
	case "":
		// Unset stays unset: the server applies its default.
	case ConsistencyEventual:
		spec.Consistency = sharedv1.ConsistencyMode_CONSISTENCY_MODE_EVENTUAL
	case ConsistencyLeased:
		spec.Consistency = sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED
	default:
		v.addf("spec.consistency %q must be %s or %s", s.Consistency, ConsistencyEventual, ConsistencyLeased)
	}
	spec.LeaseDuration = v.duration("spec.leaseDuration", s.LeaseDuration, false)
	if s.LeaseDuration != "" && s.Consistency != ConsistencyLeased {
		v.addf("spec.leaseDuration needs spec.consistency %s", ConsistencyLeased)
	}
	if s.HistoryLimit != nil {
		if *s.HistoryLimit < 1 {
			v.addf("spec.historyLimit must be at least 1")
		} else {
			spec.HistoryLimit = uint32(*s.HistoryLimit)
		}
	}

	switch s.DeletionPolicy {
	case "", DeletionDelete, DeletionRetain:
	default:
		v.addf("spec.deletionPolicy %q must be %s or %s", s.DeletionPolicy, DeletionDelete, DeletionRetain)
	}
	v.duration("spec.credentialRotationGrace", s.CredentialRotationGrace, true)
	v.credentials(rj)

	if len(v.problems) > 0 {
		return nil, &InvalidSpecError{Problems: v.problems}
	}
	return &Desired{
		Namespace:   namespace,
		Name:        name,
		Description: s.Description,
		Spec:        spec,
		Labels:      OwnerLabels(rj),
	}, nil
}

// validator collects problems so a spec is reported whole.
type validator struct{ problems []string }

func (v *validator) addf(format string, args ...any) {
	v.problems = append(v.problems, fmt.Sprintf(format, args...))
}

func (v *validator) pattern(field, value string, maxLen int, re *regexp.Regexp, what string) {
	if len(value) > maxLen || !re.MatchString(value) {
		v.addf("%s %q must be at most %d characters of %s", field, value, maxLen, what)
	}
}

// replicas maps an optional 1–255 replica count.
func (v *validator) replicas(field string, n *int32) uint32 {
	if n == nil {
		return 0
	}
	if *n < 1 || *n > maxReplicas {
		v.addf("%s %d must be between 1 and %d", field, *n, maxReplicas)
		return 0
	}
	return uint32(*n)
}

// duration parses an optional duration; it must be positive unless allowZero.
func (v *validator) duration(field, value string, allowZero bool) *durationpb.Duration {
	if value == "" {
		return nil
	}
	d, err := time.ParseDuration(value)
	switch {
	case err != nil:
		v.addf("%s %q is not a duration such as 30s", field, value)
		return nil
	case d < 0 || (d == 0 && !allowZero):
		if allowZero {
			v.addf("%s %q must not be negative", field, value)
		} else {
			v.addf("%s %q must be positive", field, value)
		}
		return nil
	}
	return durationpb.New(d)
}

// params converts a free-form parameter object to a Struct, refusing values a
// Struct cannot hold (they would otherwise be dropped or fail deep inside a
// reconcile).
func (v *validator) params(field string, m map[string]any) *structpb.Struct {
	if len(m) == 0 {
		return nil
	}
	st, err := structpb.NewStruct(m)
	if err == nil {
		// NewStruct accepts NaN and ±Inf, which JSON cannot carry: the call
		// would fail on the wire, inside a reconcile. Marshaling here fails
		// them at validation instead.
		_, err = protojson.Marshal(st)
	}
	if err != nil {
		v.addf("%s cannot be stored as JSON: %v", field, err)
		return nil
	}
	return st
}

// kubernetesMembership builds membership_source_params for the kubernetes
// source. The namespace is always the RangerJob's own: a RangerJob can only
// make Ranger watch a Service next to it (Decision 3). The keys are the
// snake_case ones the server reads (docs/design/kubernetes-membership.md).
func (v *validator) kubernetesMembership(rj *RangerJob) *structpb.Struct {
	p := rj.Spec.MembershipSourceParams
	if p == nil {
		p = &MembershipSourceParams{}
	}
	service := p.Service
	field := "spec.membershipSourceParams.service"
	if service == "" {
		service = rj.Name
		field = "metadata.name (the default Service)"
	}
	v.pattern(field, service, maxNameLen, serviceNameRE, "a-z, 0-9 and '-', starting with a letter")
	if len(p.Port) > maxNameLen {
		v.addf("spec.membershipSourceParams.port is longer than %d characters", maxNameLen)
	}
	switch p.AddressType {
	case "", "IPv4", "IPv6":
	default:
		v.addf("spec.membershipSourceParams.addressType %q must be IPv4 or IPv6", p.AddressType)
	}
	if len(p.ManagedBy) > maxManagedByLen {
		v.addf("spec.membershipSourceParams.managedBy is longer than %d characters", maxManagedByLen)
	}
	m := map[string]any{"namespace": rj.Namespace, "service": service}
	for k, val := range map[string]string{"port": p.Port, "address_type": p.AddressType, "managed_by": p.ManagedBy} {
		if val != "" {
			m[k] = val
		}
	}
	st, err := structpb.NewStruct(m)
	if err != nil {
		v.addf("spec.membershipSourceParams: %v", err)
		return nil
	}
	return st
}

func (v *validator) credentials(rj *RangerJob) {
	creds := rj.Spec.Credentials
	if len(creds) > MaxCredentials {
		v.addf("spec.credentials has %d entries; at most %d", len(creds), MaxCredentials)
	}
	seen := make(map[string]bool, len(creds))
	for i, c := range creds {
		field := fmt.Sprintf("spec.credentials[%d]", i)
		switch c.Role {
		case RoleDataplane, RoleRouting, RoleProxy:
		default:
			v.addf("%s.role %q must be %s, %s or %s", field, c.Role, RoleDataplane, RoleRouting, RoleProxy)
		}
		v.pattern(field+".secretName", c.SecretName, maxSecretNameLen, secretNameRE, "a DNS-1123 subdomain")
		if seen[c.SecretName] {
			v.addf("%s.secretName %q is used twice", field, c.SecretName)
		}
		seen[c.SecretName] = true
		// The key's name embeds the UID and the Secret's name, and Ranger caps
		// key names.
		if rj.UID != "" && len(KeyName(string(rj.UID), c.SecretName)) > MaxKeyNameLen {
			v.addf("%s.secretName %q is too long: the key name %q would exceed %d characters", field, c.SecretName, KeyNamePrefix(string(rj.UID))+"…", MaxKeyNameLen)
		}
	}
}
