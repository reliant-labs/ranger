package operator

import (
	"context"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"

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
	if !slices.Contains(run.cur.GetFinalizers(), v1alpha1.Finalizer) {
		return nil
	}
	// The identity does not depend on a valid spec: it is immutable, and a
	// RangerJob deleted while invalid still owns whatever it created.
	ns, name := run.rj.JobIdentity(run.r.options())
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

	keys, err := run.listKeys(ctx)
	if err != nil {
		return err
	}
	for _, k := range keys {
		if err := run.revoke(ctx, nil, k.GetPrefix(), metrics.RevokeDeleted); err != nil {
			return err
		}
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
		_, err := run.r.d.Jobs.UpdateJob(uctx, &jobsv1.UpdateJobRequest{
			Job:        &jobsv1.Job{Id: job.GetId(), Namespace: job.GetNamespace(), Name: job.GetName(), Labels: labels},
			UpdateMask: fieldMask("labels"),
		})
		if err != nil && !isNotFound(err) {
			return rangerFailure("releasing the Ranger job", err)
		}
		run.event(corev1.EventTypeNormal, "JobRetained", "Left Ranger job %s/%s running and no longer managed", job.GetNamespace(), job.GetName())
		return nil
	}
	dctx, cancel := rangerCtx(ctx)
	defer cancel()
	_, err := run.r.d.Jobs.DeleteJob(dctx, &jobsv1.DeleteJobRequest{Id: job.GetId()})
	if err != nil && !isNotFound(err) {
		return rangerFailure("deleting the Ranger job", err)
	}
	run.log.InfoContext(ctx, "Ranger job deleted", "job", fmt.Sprintf("%s/%s", job.GetNamespace(), job.GetName()))
	return nil
}
