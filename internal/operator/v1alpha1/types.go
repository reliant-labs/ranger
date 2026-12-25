// Package v1alpha1 is the RangerJob custom resource (ranger.reliantlabs.io/v1alpha1)
// as the operator reads and writes it (docs/design/operator.md, Decision 2).
//
// The types are plain structs decoded from unstructured objects with
// runtime.DefaultUnstructuredConverter: they implement no runtime.Object and
// need no generated DeepCopy, because the operator never registers them in a
// scheme (Decision 8). The CRD schema is hand-written in
// charts/ranger/crds/rangerjobs.ranger.reliantlabs.io.yaml; crd_test.go keeps
// the two in agreement.
//
//forge:exclude-contract: API types and pure RangerJob-to-JobSpec mapping and validation; no I/O, no state, nothing to mock
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// API coordinates.
const (
	Group    = "ranger.reliantlabs.io"
	Version  = "v1alpha1"
	Kind     = "RangerJob"
	Resource = "rangerjobs"
)

// GroupVersionResource is the RangerJob resource, for the dynamic client.
var GroupVersionResource = schema.GroupVersionResource{Group: Group, Version: Version, Resource: Resource}

// APIVersion is the apiVersion field of a RangerJob.
const APIVersion = Group + "/" + Version

// Annotations, labels and the finalizer the operator reads and writes.
const (
	// FinalizerPrefix + an operator instance name is the finalizer that holds
	// a RangerJob until its Ranger job and keys are cleaned up, and marks
	// which instance claimed it (docs/design/operator.md, M4). Use Finalizer.
	FinalizerPrefix = Group + "/finalizer."
	// AnnotationOperatorInstance records the instance that claimed a
	// RangerJob (informational; the finalizer is the claim).
	AnnotationOperatorInstance = Group + "/operator-instance"
	// AnnotationAdopt "true" lets a RangerJob take over an existing Ranger job
	// that no RangerJob owns (Decision 3).
	AnnotationAdopt = Group + "/adopt"
	// AnnotationRotate: any change re-mints every credential (Decision 5).
	AnnotationRotate = Group + "/rotate"
	// AnnotationSecretRotation on a credential Secret: the value of the
	// RangerJob's rotate annotation its key was minted for, so a rotation is
	// done once per Secret even when the status that reports it is lost.
	AnnotationSecretRotation = Group + "/rotation"
	// AnnotationKeyPrefix on a credential Secret: the lookup prefix of the key
	// it holds.
	AnnotationKeyPrefix = Group + "/key-prefix"
	// LabelRangerJobUID on a credential Secret: the RangerJob's UID (a name
	// may be 253 characters, longer than a label value; M2b lists by it).
	LabelRangerJobUID = Group + "/rangerjob-uid"
	// LabelOperatorInstance on a credential Secret and a Ranger job: the
	// operator instance that manages it (M4).
	LabelOperatorInstance = Group + "/operator-instance"
	// LabelManagedBy / ManagedBy mark credential Secrets (the operator's Secret
	// informer selects on it) and, in Ranger, the jobs the operator manages.
	LabelManagedBy = "app.kubernetes.io/managed-by"
	ManagedBy      = "ranger-operator"
)

// Finalizer is the finalizer of the operator instance named instance.
func Finalizer(instance string) string { return FinalizerPrefix + instance }

// Labels the operator writes on the Ranger jobs it manages (Job.labels).
const (
	JobLabelManagedBy      = Group + "/managed-by"
	JobLabelOwnerUID       = Group + "/owner-uid"
	JobLabelOwnerNamespace = Group + "/owner-namespace"
	// JobLabelAdoptableBy is set by a Ranger admin on an existing job to let
	// the RangerJob with that UID adopt it (M1).
	JobLabelAdoptableBy = Group + "/adoptable-by"
)

// Secret data keys: the environment variables ranger sidecar, ranger extproc
// and the SDK examples read, so a container can envFrom the Secret.
const (
	SecretKeyAPIKey    = "RANGER_API_KEY"
	SecretKeyURL       = "RANGER_URL"
	SecretKeyNamespace = "RANGER_NAMESPACE"
	SecretKeyJob       = "RANGER_JOB"
)

// RangerJob declares one Ranger job and the credentials its workloads use.
type RangerJob struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   RangerJobSpec   `json:"spec"`
	Status RangerJobStatus `json:"status,omitempty"`
}

// Hash functions (JobSpec.hash).
const (
	HashXXH64     = "XXH64_63"
	HashPrehashed = "PREHASHED"
)

// Consistency modes (JobSpec.consistency).
const (
	ConsistencyEventual = "EVENTUAL"
	ConsistencyLeased   = "LEASED"
)

// Membership sources (JobSpec.membership_source).
const (
	MembershipHeartbeat  = "heartbeat"
	MembershipKubernetes = "kubernetes"
)

// DeletionPolicy is what happens to the Ranger job when its RangerJob is
// deleted (Decision 4).
type DeletionPolicy string

// Deletion policies.
const (
	DeletionDelete DeletionPolicy = "Delete"
	DeletionRetain DeletionPolicy = "Retain"
)

// Credential roles: the API key roles the operator may mint (never admin).
const (
	RoleDataplane = "dataplane"
	RoleRouting   = "routing"
	RoleProxy     = "proxy"
)

// MaxCredentials bounds spec.credentials.
const MaxCredentials = 8

// RangerJobSpec mirrors JobSpec (proto/services/jobs/v1/jobs.proto) with
// Kubernetes conventions. Unset fields stay unset, so the server's defaults
// apply.
type RangerJobSpec struct {
	// JobName is the Ranger job's name; default metadata.name. Immutable.
	JobName string `json:"jobName,omitempty"`
	// OperatorInstance names the operator instance that reconciles this
	// RangerJob; empty lets an instance with --claim-unassigned claim it.
	// Immutable.
	OperatorInstance string `json:"operatorInstance,omitempty"`
	// JobNamespace is the Ranger job's namespace; default metadata.namespace.
	// Immutable. Honored only with --allow-job-namespace-override.
	JobNamespace string `json:"jobNamespace,omitempty"`
	Description  string `json:"description,omitempty"`

	Balancer       string         `json:"balancer,omitempty"`
	BalancerParams map[string]any `json:"balancerParams,omitempty"`
	// Hash is XXH64_63 or PREHASHED. Immutable.
	Hash              string `json:"hash,omitempty"`
	MinReplicas       *int32 `json:"minReplicas,omitempty"`
	MaxReplicas       *int32 `json:"maxReplicas,omitempty"`
	RebalanceInterval string `json:"rebalanceInterval,omitempty"`
	TaskTTL           string `json:"taskTTL,omitempty"`

	MembershipSource       string                  `json:"membershipSource,omitempty"`
	MembershipSourceParams *MembershipSourceParams `json:"membershipSourceParams,omitempty"`

	LoadSource       string         `json:"loadSource,omitempty"`
	LoadSourceParams map[string]any `json:"loadSourceParams,omitempty"`

	// Consistency is EVENTUAL or LEASED. Immutable.
	Consistency string `json:"consistency,omitempty"`
	// LeaseDuration is LEASED only. Immutable.
	LeaseDuration string `json:"leaseDuration,omitempty"`
	HistoryLimit  *int32 `json:"historyLimit,omitempty"`

	// MinTasks holds the job's first assignment until this many tasks are
	// eligible, for at most MinTasksTimeout (default 30s, at most 10m). Unset
	// or 0 publishes as soon as there is one; a job that already has an
	// assignment is never held. With membershipSource kubernetes, Pods that
	// only turn Ready once they own ranges never reach the count, so the
	// first assignment waits out the whole timeout.
	MinTasks        *int32 `json:"minTasks,omitempty"`
	MinTasksTimeout string `json:"minTasksTimeout,omitempty"`

	// DeletionPolicy is Delete (default) or Retain.
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`
	// Credentials are the keys to mint and the Secrets to write them to.
	Credentials []Credential `json:"credentials,omitempty"`
	// CredentialRotationGrace is how long a replaced key stays valid; default 0s.
	CredentialRotationGrace string `json:"credentialRotationGrace,omitempty"`
}

// MembershipSourceParams are the kubernetes membership source's parameters.
// The namespace is always the RangerJob's own (Decision 3).
type MembershipSourceParams struct {
	// Service defaults to the RangerJob's name.
	Service     string `json:"service,omitempty"`
	Port        string `json:"port,omitempty"`
	AddressType string `json:"addressType,omitempty"`
	ManagedBy   string `json:"managedBy,omitempty"`
}

// Credential asks for one job-scoped key with Role, delivered in SecretName.
type Credential struct {
	Role       string `json:"role"`
	SecretName string `json:"secretName"`
}

// RangerJobStatus reports the Ranger job and the credentials.
type RangerJobStatus struct {
	ObservedGeneration int64              `json:"observedGeneration,omitempty"`
	Conditions         []metav1.Condition `json:"conditions,omitempty"`
	Job                *JobReference      `json:"job,omitempty"`
	// Generation is the job's current assignment generation.
	Generation int64 `json:"generation,omitempty"`
	// Leader is the control-plane replica holding the job's lease.
	Leader      string             `json:"leader,omitempty"`
	Tasks       int32              `json:"tasks,omitempty"`
	LiveTasks   int32              `json:"liveTasks,omitempty"`
	Imbalance   *float64           `json:"imbalance,omitempty"`
	Credentials []CredentialStatus `json:"credentials,omitempty"`
	// RetiringKeys were replaced and are revoked at RevokeAfter.
	RetiringKeys     []RetiringKey `json:"retiringKeys,omitempty"`
	ObservedRotation string        `json:"observedRotation,omitempty"`
	LastError        string        `json:"lastError,omitempty"`
}

// JobReference names the Ranger job.
type JobReference struct {
	ID        string `json:"id"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

// CredentialStatus is one minted key (never its secret).
type CredentialStatus struct {
	Role       string      `json:"role"`
	SecretName string      `json:"secretName"`
	KeyPrefix  string      `json:"keyPrefix"`
	MintedAt   metav1.Time `json:"mintedAt"`
}

// RetiringKey is a replaced key still valid until RevokeAfter.
type RetiringKey struct {
	KeyPrefix   string      `json:"keyPrefix"`
	SecretName  string      `json:"secretName"`
	RevokeAfter metav1.Time `json:"revokeAfter"`
}

// Condition types.
const (
	ConditionReady  = "Ready"
	ConditionSynced = "Synced"
)

// Condition reasons.
const (
	ReasonSynced            = "Synced"
	ReasonRangerUnavailable = "RangerUnavailable"
	// ReasonUnauthorized: Ranger refused the operator's own key (Unauthenticated
	// or PermissionDenied): a configuration error, retried with backoff.
	ReasonUnauthorized       = "Unauthorized"
	ReasonInvalidSpec        = "InvalidSpec"
	ReasonRejected           = "Rejected"
	ReasonFixedFieldConflict = "FixedFieldConflict"
	ReasonAdoptionRefused    = "AdoptionRefused"
	ReasonOwnedElsewhere     = "OwnedElsewhere"
	ReasonCredentialConflict = "CredentialConflict"
	ReasonCredentialError    = "CredentialError"
	// ReasonPolicyViolation: the spec is valid but outside what this
	// operator's policy allows (L9).
	ReasonPolicyViolation = "PolicyViolation"

	ReasonLive         = "Live"
	ReasonNotSynced    = "NotSynced"
	ReasonNoAssignment = "NoAssignment"
	ReasonNoLiveTasks  = "NoLiveTasks"
)
