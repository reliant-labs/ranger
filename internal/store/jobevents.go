package store

import (
	"context"
	"fmt"
	"strings"
)

// JobEventChannel is the Postgres channel NotifyJob notifies on; the payload
// is "<job_id>:<event>".
const JobEventChannel = "ranger_job_events"

// JobEvent is something that happened to a job which its leader (on whichever
// control-plane replica holds the job's lease) should react to now rather
// than at its next scheduled check.
type JobEvent string

// Job events.
const (
	// JobEventMembership means the job's task set may have changed: a task
	// joined, restarted, changed address/capacity/zone/state, came back from
	// past its TTL, or deregistered.
	JobEventMembership JobEvent = "membership"
	// JobEventRebalance asks for a full, load-driven rebalance now.
	JobEventRebalance JobEvent = "rebalance"
	// JobEventHandoff means a task of a LEASED job acknowledged its lease
	// fence (it installed a generation at or past a revocation), so a
	// handoff waiting on it may complete now.
	JobEventHandoff JobEvent = "handoff"
)

func (e JobEvent) valid() bool {
	return e == JobEventMembership || e == JobEventRebalance || e == JobEventHandoff
}

// NotifyJob tells every control-plane replica, through Postgres NOTIFY on
// JobEventChannel, that event happened to job jobID. It is a wake-up hint,
// not a queue: a notification is lost if no replica is listening, so the
// listener must also poll. An unknown event is ErrInvalid.
func (s *service) NotifyJob(ctx context.Context, jobID string, event JobEvent) error {
	if jobID == "" || strings.ContainsRune(jobID, ':') {
		return invalidf("job id %q cannot be notified", jobID)
	}
	if !event.valid() {
		return invalidf("unknown job event %q", event)
	}
	payload := jobID + ":" + string(event)
	if len(payload) > maxNotifyPayload {
		return invalidf("job id too long to notify")
	}
	if _, err := s.deps.DB.Exec(ctx, `SELECT pg_notify($1, $2)`, JobEventChannel, payload); err != nil {
		return fmt.Errorf("store: notify job %s: %w", jobID, err)
	}
	return nil
}

// ListenJobEvents calls fn for every NotifyJob by any control-plane replica
// until ctx is done, holding one dedicated LISTEN connection and reconnecting
// with exponential backoff, exactly as ListenAssignments does.
//
// After every (re)connect fn is called with the synthetic signal ("", ""):
// events sent while disconnected are lost, so the caller must re-check every
// job it leads. fn runs on the listener's goroutine and must not block. It
// returns ctx.Err() once ctx is done.
func (s *service) ListenJobEvents(ctx context.Context, fn func(jobID string, event JobEvent)) error {
	return s.listen(ctx, JobEventChannel, func() { fn("", "") }, func(payload string) {
		jobID, ev, ok := strings.Cut(payload, ":")
		if !ok || jobID == "" || !JobEvent(ev).valid() {
			s.log().Warn("ignoring malformed job event", "payload", payload)
			return
		}
		fn(jobID, JobEvent(ev))
	})
}
