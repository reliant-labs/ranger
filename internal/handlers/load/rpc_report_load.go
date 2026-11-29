package load

import (
	"context"
	"errors"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/load/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
	"github.com/reliant-labs/ranger/internal/jobspec"
	"github.com/reliant-labs/ranger/internal/loadreport"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
)

// routerLoadSource names the load source that consumes router reports
// (internal/loadsource/router.go).
const routerLoadSource = "router"

// Limits on how a router names itself, matching a task's.
const (
	maxReporterIDLen  = 253
	maxIncarnationLen = 128
)

// ReportLoad records one window of load a router sent to the job's key
// ranges. Only an admin or a proxy key valid for the job may report: a
// reporter is not a task, owns no ranges and touches no membership, and a
// routing key stays read-only. A job whose load source is not "router" does
// not read router reports, so one for it is validated and acknowledged but
// not stored (counted as source "ignored"). The report is validated exactly like the load
// of a heartbeat (loadreport.Validate), and a reporter incarnation beyond
// ranger.max_load_reporters for the job is refused with ResourceExhausted.
//
// The response tells the router when to report next: the job's effective
// heartbeat interval, so one knob paces both kinds of reporter.
func (s *Service) ReportLoad(
	ctx context.Context,
	req *pb.ReportLoadRequest,
) (*pb.ReportLoadResponse, error) {
	job, _, err := access.ReportJob(ctx, s.deps.Store, req.GetJob())
	if err != nil {
		return nil, err
	}
	if err := validateReporter(req.GetReporterId(), req.GetIncarnation()); err != nil {
		return nil, svcerr.Wrap(err)
	}
	if req.GetLoad() == nil {
		return nil, svcerr.Wrap(svcerr.InvalidArgument("load is required"))
	}
	settings, err := jobspec.Resolve(job.Spec, s.deps.Config.GetRanger())
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	meta, err := s.deps.Store.LatestAssignmentMeta(ctx, job.ID)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, svcerr.Wrap(err)
	}
	if err := loadreport.Validate(req.GetLoad(), meta.RangeCount, time.Now()); err != nil {
		return nil, svcerr.Wrap(err)
	}
	// Only a job whose load source is the router one reads these reports;
	// for any other, storing them would only fill router_load_reports. The
	// router still gets its interval and the latest generation, so its
	// assignment watch and cadence are unaffected.
	if settings.LoadSource != routerLoadSource {
		metrics.RecordLoadReport(ctx, "ignored")
		return &pb.ReportLoadResponse{
			ReportInterval:   durationpb.New(settings.HeartbeatInterval),
			LatestGeneration: meta.Generation,
		}, nil
	}
	if err := s.deps.Store.ReportRouterLoad(ctx, job.ID, store.RouterLoadInput{
		ReporterID:  req.GetReporterId(),
		Incarnation: req.GetIncarnation(),
	}, req.GetLoad()); err != nil {
		if errors.Is(err, store.ErrResourceExhausted) {
			s.deps.Logger.WarnContext(ctx, "router load report refused: too many reporters",
				"job_id", job.ID, "reporter_id", req.GetReporterId(), "incarnation", req.GetIncarnation(), "error", err)
		}
		return nil, svcerr.Wrap(err)
	}
	metrics.RecordLoadReport(ctx, "router")
	return &pb.ReportLoadResponse{
		ReportInterval:   durationpb.New(settings.HeartbeatInterval),
		LatestGeneration: meta.Generation,
	}, nil
}

// validateReporter checks the (reporter_id, incarnation) pair that names one
// router process.
func validateReporter(reporterID, incarnation string) error {
	switch {
	case reporterID == "":
		return svcerr.InvalidArgument("reporter_id is required")
	case len(reporterID) > maxReporterIDLen:
		return svcerr.InvalidArgument("reporter_id is too long")
	case incarnation == "":
		return svcerr.InvalidArgument("incarnation is required")
	case len(incarnation) > maxIncarnationLen:
		return svcerr.InvalidArgument("incarnation is too long")
	}
	return nil
}
