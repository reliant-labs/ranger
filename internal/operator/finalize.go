package operator

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"

	apikeysv1 "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
)

// finalize cleans up after a deleted RangerJob (Decision 4): the Ranger job
// (only if it carries this RangerJob's UID), then every key minted for it,
// then the finalizer. Anything that fails keeps the finalizer, so the
// RangerJob waits in Terminating and is retried with backoff rather than
// leaking a job or a valid key. Secrets are garbage-collected through their
// owner reference.
func (run *run) finalize(ctx context.Context) error {
	if !slices.Contains(run.cur.GetFinalizers(), v1alpha1.Finalizer(run.instance())) {
		return nil
	}
	// The job is the one status recorded when it was created or last synced
	// (L1), not an identity recomputed from the operator's current flags: a
	// restart without --allow-job-namespace-override must not leak a job that
	// was created under it. A RangerJob deleted before it ever synced has no
	// status.job and falls back to the identity its spec names (immutable, and
	// valid or not, what it would have created).
	ns, name := run.rj.JobIdentity(run.r.options())
	if j := run.rj.Status.Job; j != nil && j.Name != "" {
		ns, name = j.Namespace, j.Name
	}
	run.desired = &v1alpha1.Desired{Namespace: ns, Name: name}

	resp, err := run.getJobStatus(ctx)
	if err != nil {
		return err
	}
	if resp != nil && run.ownsJob(resp.GetJob()) {
		if err := run.releaseJob(ctx, resp.GetJob()); err != nil {
			return err
		}
	}

	// Page by page, so no number of keys can block finalization (H1): each
	// page is revoked before the next is read, and the keyset order means that
	// skips none.
	err = run.listKeyPages(ctx, func(page []*apikeysv1.APIKey) error {
		for _, k := range page {
			if err := run.revoke(ctx, nil, k.GetPrefix(), metrics.RevokeDeleted); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	return run.removeFinalizer(ctx)
}

// releaseJob applies the deletion policy to a job this RangerJob owns.
func (run *run) releaseJob(ctx context.Context, job *jobsv1.Job) error {
	if run.rj.Spec.EffectiveDeletionPolicy() == v1alpha1.DeletionRetain {
		labels := maps.Clone(job.GetLabels())
		for _, k := range ownerLabelKeys {
			delete(labels, k)
		}
		uctx, cancel := rangerCtx(ctx)
		defer cancel()
		expected := run.writePrecondition(false)
		_, err := run.r.d.Jobs.UpdateJob(uctx, &jobsv1.UpdateJobRequest{
			Job:            &jobsv1.Job{Id: job.GetId(), Namespace: job.GetNamespace(), Name: job.GetName(), Labels: labels},
			UpdateMask:     fieldMask("labels"),
			ExpectedLabels: expected,
		})
		if err != nil && !isNotFound(err) {
			return run.releaseFailure(ctx, "releasing the Ranger job", err, expected)
		}
		run.event(corev1.EventTypeNormal, "JobRetained", "Left Ranger job %s/%s running and no longer managed", job.GetNamespace(), job.GetName())
		return nil
	}
	dctx, cancel := rangerCtx(ctx)
	defer cancel()
	expected := run.writePrecondition(false)
	_, err := run.r.d.Jobs.DeleteJob(dctx, &jobsv1.DeleteJobRequest{Id: job.GetId(), ExpectedLabels: expected})
	if err != nil && !isNotFound(err) {
		return run.releaseFailure(ctx, "deleting the Ranger job", err, expected)
	}
	run.log.InfoContext(ctx, "Ranger job deleted", "job", fmt.Sprintf("%s/%s", job.GetNamespace(), job.GetName()))
	return nil
}

// releaseFailure classifies a failed release of the job. When the precondition
// was lost (the job is someone else's now) there is nothing left to release:
// the job is not ours, so the keys and the finalizer are all that remain.
func (run *run) releaseFailure(ctx context.Context, op string, err error, expected map[string]string) error {
	if jerr := run.jobWriteFailure(ctx, op, err, expected); !errors.Is(jerr, errOwnershipLost) {
		return jerr
	}
	return nil
}
