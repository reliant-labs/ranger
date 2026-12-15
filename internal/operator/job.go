package operator

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"
	corev1 "k8s.io/api/core/v1"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
)

// ownerLabelKeys are the labels the operator writes on a job it manages.
var ownerLabelKeys = []string{
	v1alpha1.JobLabelManagedBy,
	v1alpha1.JobLabelOwnerUID,
	v1alpha1.JobLabelOwnerNamespace,
	v1alpha1.JobLabelOwnerName,
}

// jobRef names the Ranger job. The namespace is sent as the RangerJob mapped
// it; Ranger normalizes "" to "default" itself.
func (run *run) jobRef() *sharedv1.JobRef {
	return &sharedv1.JobRef{Namespace: run.desired.Namespace, Name: run.desired.Name}
}

// getJobStatus reads the job and its live state in one call. A missing job is
// (nil, nil).
func (run *run) getJobStatus(ctx context.Context) (*jobsv1.GetJobStatusResponse, error) {
	ctx, cancel := rangerCtx(ctx)
	defer cancel()
	resp, err := run.r.d.Jobs.GetJobStatus(ctx, &jobsv1.GetJobStatusRequest{Job: run.jobRef()})
	switch {
	case isCode(err, connect.CodeNotFound):
		return nil, nil
	case err != nil:
		return nil, rangerFailure("read the Ranger job", err)
	}
	return resp, nil
}

// syncJob resolves the Ranger job (create, own, adopt or refuse; Decision 3)
// and moves it toward the spec (Decision 6, step 4).
func (run *run) syncJob(ctx context.Context) error {
	resp, err := run.getJobStatus(ctx)
	if err != nil {
		return err
	}
	created := false
	if resp == nil {
		if resp, created, err = run.createJob(ctx); err != nil {
			return err
		}
	}

	adopting := false
	if !created {
		owner, hasOwner := resp.GetJob().GetLabels()[v1alpha1.JobLabelOwnerUID]
		switch {
		case hasOwner && owner == string(run.rj.UID):
		case hasOwner && owner != "":
			return &refusal{reason: v1alpha1.ReasonOwnedElsewhere, message: fmt.Sprintf(
				"Ranger job %s/%s is owned by another RangerJob (%s/%s, uid %s); it must release the job first",
				run.desired.Namespace, run.desired.Name,
				resp.GetJob().GetLabels()[v1alpha1.JobLabelOwnerNamespace], resp.GetJob().GetLabels()[v1alpha1.JobLabelOwnerName], owner)}
		case run.rj.Annotations[v1alpha1.AnnotationAdopt] == "true":
			adopting = true
		default:
			return &refusal{reason: v1alpha1.ReasonAdoptionRefused, message: fmt.Sprintf(
				"Ranger job %s/%s already exists and no RangerJob owns it; annotate this RangerJob with %s=\"true\" to take it over (it is then rewritten to this spec)",
				run.desired.Namespace, run.desired.Name, v1alpha1.AnnotationAdopt)}
		}
	}

	if !created {
		want, drift, err := run.drift(resp.GetJob())
		if err != nil {
			return err
		}
		if len(drift) > 0 {
			if err := run.updateJob(ctx, resp.GetJob(), want); err != nil {
				return err
			}
			switch {
			case adopting:
				run.event(corev1.EventTypeNormal, "JobAdopted", "Adopted Ranger job %s/%s; rewrote %s", run.desired.Namespace, run.desired.Name, strings.Join(drift, ", "))
			case run.rj.Generation == run.rj.Status.ObservedGeneration:
				// The spec did not change since the last sync, so someone
				// changed the job through the API. The CR wins.
				metrics.RecordOperatorDriftReverted(ctx)
				run.event(corev1.EventTypeWarning, "DriftReverted", "Ranger job %s/%s was changed outside this RangerJob (%s); reverted to the spec", run.desired.Namespace, run.desired.Name, strings.Join(drift, ", "))
			}
			// Re-read so status reports what is stored now.
			if resp, err = run.getJobStatus(ctx); err != nil {
				return err
			} else if resp == nil {
				return &transientError{reason: reasonReconcileError, op: "read the Ranger job", err: fmt.Errorf("the job disappeared after an update")}
			}
		}
	}
	run.observeJob(resp)
	return nil
}

// createJob creates the job, labelled as owned by this RangerJob, then reads
// it back with its live state. When someone created it between our read and
// our write (AlreadyExists) it returns the job that is there, created=false,
// and the ownership rules decide what to do with it: never overwrite blindly.
func (run *run) createJob(ctx context.Context) (resp *jobsv1.GetJobStatusResponse, created bool, err error) {
	d := run.desired
	cctx, cancel := rangerCtx(ctx)
	_, err = run.r.d.Jobs.CreateJob(cctx, &jobsv1.CreateJobRequest{
		Namespace:   d.Namespace,
		Name:        d.Name,
		Description: d.Description,
		Spec:        proto.Clone(d.Spec).(*jobsv1.JobSpec),
		Labels:      maps.Clone(d.Labels),
	})
	cancel()
	switch {
	case isCode(err, connect.CodeAlreadyExists):
	case err != nil:
		return nil, false, rangerFailure("creating the Ranger job", err)
	default:
		created = true
		run.event(corev1.EventTypeNormal, "JobCreated", "Created Ranger job %s/%s", d.Namespace, d.Name)
	}
	resp, err = run.getJobStatus(ctx)
	if err != nil {
		return nil, false, err
	}
	if resp == nil {
		return nil, false, &transientError{reason: reasonReconcileError, op: "read the Ranger job", err: errors.New("the job is not visible after creating it"), conflict: true}
	}
	return resp, created, nil
}

// updateJob writes the spec, description and labels back (update mask
// spec, description, labels). Only those: the job's identity is never
// changed.
func (run *run) updateJob(ctx context.Context, stored *jobsv1.Job, want *wantedJob) error {
	ctx, cancel := rangerCtx(ctx)
	defer cancel()
	_, err := run.r.d.Jobs.UpdateJob(ctx, &jobsv1.UpdateJobRequest{
		Job: &jobsv1.Job{
			Id:          stored.GetId(),
			Namespace:   stored.GetNamespace(),
			Name:        stored.GetName(),
			Description: want.description,
			Spec:        want.spec,
			Labels:      want.labels,
		},
		UpdateMask: fieldMask("spec", "description", "labels"),
	})
	if err != nil {
		return rangerFailure("updating the Ranger job", err)
	}
	return nil
}

// wantedJob is what the stored job should become.
type wantedJob struct {
	spec        *jobsv1.JobSpec
	description string
	// labels is the stored map with the operator's four labels set.
	labels map[string]string
}

// drift compares the stored job with the desired one and names what differs
// ("spec", "description", "labels"). It refuses (FixedFieldConflict) a
// difference in a field Ranger fixes at creation instead of attempting a
// write the server would refuse.
func (run *run) drift(stored *jobsv1.Job) (*wantedJob, []string, error) {
	d := run.desired
	want := proto.Clone(d.Spec).(*jobsv1.JobSpec)
	have := stored.GetSpec()

	leased := stored.GetSpec().GetConsistency() == sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED &&
		want.GetConsistency() == sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED
	if leased {
		// CreateJob stores the resolved defaults of a LEASED job, and UpdateJob
		// keeps the stored value when a spec omits them, so an unset value in
		// the CR is not a difference.
		if want.GetLeaseDuration() == nil {
			want.LeaseDuration = cloneDuration(have.GetLeaseDuration())
		}
		if want.GetTaskTtl() == nil {
			want.TaskTtl = cloneDuration(have.GetTaskTtl())
		}
	}

	if field := fixedFieldConflict(have, want); field != "" {
		return nil, nil, &refusal{reason: v1alpha1.ReasonFixedFieldConflict, message: fmt.Sprintf(
			"Ranger job %s/%s has a different %s than the spec, and Ranger fixes it when a job is created; delete the job, or change the spec back to match",
			d.Namespace, d.Name, field)}
	}

	labels := maps.Clone(stored.GetLabels())
	if labels == nil {
		labels = map[string]string{}
	}
	maps.Copy(labels, d.Labels)

	var drift []string
	if !specsEqual(have, want) {
		drift = append(drift, "spec")
	}
	if stored.GetDescription() != d.Description {
		drift = append(drift, "description")
	}
	for _, k := range ownerLabelKeys {
		if stored.GetLabels()[k] != d.Labels[k] {
			drift = append(drift, "labels")
			break
		}
	}
	return &wantedJob{spec: want, description: d.Description, labels: labels}, drift, nil
}

// fixedFieldConflict names the first field Ranger fixes at creation that
// differs between the stored and the wanted spec ("" when none does):
// consistency, hash and, for a LEASED job, lease_duration.
func fixedFieldConflict(have, want *jobsv1.JobSpec) string {
	switch {
	case consistencyOf(have) != consistencyOf(want):
		return "consistency"
	case hashOf(have) != hashOf(want):
		return "hash"
	case consistencyOf(want) == sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED &&
		want.GetLeaseDuration() != nil &&
		!proto.Equal(have.GetLeaseDuration(), want.GetLeaseDuration()):
		return "leaseDuration"
	}
	return ""
}

// consistencyOf resolves the unset default: a job created without a
// consistency is EVENTUAL.
func consistencyOf(s *jobsv1.JobSpec) sharedv1.ConsistencyMode {
	if c := s.GetConsistency(); c != sharedv1.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED {
		return c
	}
	return sharedv1.ConsistencyMode_CONSISTENCY_MODE_EVENTUAL
}

// hashOf resolves the unset default (XXH64_63).
func hashOf(s *jobsv1.JobSpec) sharedv1.HashFunction {
	if h := s.GetHash(); h != sharedv1.HashFunction_HASH_FUNCTION_UNSPECIFIED {
		return h
	}
	return sharedv1.HashFunction_HASH_FUNCTION_XXH64_63
}

// specsEqual compares two specs the way the server would read them: unset
// consistency and hash are their defaults, and a nil parameter object equals
// an empty one (a JSON round trip does not keep the difference).
func specsEqual(a, b *jobsv1.JobSpec) bool {
	norm := func(s *jobsv1.JobSpec) *jobsv1.JobSpec {
		c := proto.Clone(s).(*jobsv1.JobSpec)
		if c == nil {
			c = &jobsv1.JobSpec{}
		}
		c.Consistency = consistencyOf(c)
		c.Hash = hashOf(c)
		c.BalancerParams = nilIfEmpty(c.BalancerParams)
		c.MembershipSourceParams = nilIfEmpty(c.MembershipSourceParams)
		c.LoadSourceParams = nilIfEmpty(c.LoadSourceParams)
		return c
	}
	return proto.Equal(norm(a), norm(b))
}

func nilIfEmpty(s *structpb.Struct) *structpb.Struct {
	if len(s.GetFields()) == 0 {
		return nil
	}
	return s
}

func cloneDuration(d *durationpb.Duration) *durationpb.Duration {
	if d == nil {
		return nil
	}
	return durationpb.New(d.AsDuration())
}

// ownsJob reports whether the job carries this RangerJob's UID.
func (run *run) ownsJob(job *jobsv1.Job) bool {
	owner := job.GetLabels()[v1alpha1.JobLabelOwnerUID]
	return owner != "" && owner == string(run.rj.UID)
}

func fieldMask(paths ...string) *fieldmaskpb.FieldMask { return &fieldmaskpb.FieldMask{Paths: paths} }
