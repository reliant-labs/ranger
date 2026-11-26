package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

const (
	listenBackoffMin = 100 * time.Millisecond
	listenBackoffMax = 10 * time.Second
	// listenPingEvery bounds how long a silently dead TCP connection can go
	// unnoticed: an idle LISTEN connection is probed this often.
	listenPingEvery = 30 * time.Second
)

// ListenAssignments calls fn for every assignment published by any control
// plane replica, with the job id and the new generation, until ctx is done.
// It holds one dedicated connection (LISTEN on NotifyChannel) and, when that
// connection fails, reconnects with exponential backoff.
//
// NOTIFY is lossy across a disconnect, so after every (re)connect — once
// LISTEN is established, so nothing published from then on is missed — fn is
// also called with the synthetic signal ("", 0): the caller must resync every
// job from LatestGeneration. Callers should keep a periodic poll as well.
//
// fn runs on the listener's goroutine and must not block: a slow fn delays
// every later notification. It returns ctx.Err() once ctx is done. The
// database must be reached through the pgx driver.
func (s *service) ListenAssignments(ctx context.Context, fn func(jobID string, generation uint64)) error {
	return s.listen(ctx, NotifyChannel, func() { fn("", 0) }, func(payload string) {
		if jobID, gen, ok := parseNotify(payload); ok {
			fn(jobID, gen)
		} else {
			s.log().Warn("ignoring malformed assignment notification", "payload", payload)
		}
	})
}

// listen holds a LISTEN on channel until ctx is done, reconnecting with
// exponential backoff. onConnect runs once LISTEN is (re)established, before
// any payload of that connection; onPayload runs for every notification.
// Both run on the listener's goroutine.
func (s *service) listen(ctx context.Context, channel string, onConnect func(), onPayload func(string)) error {
	backoff := listenBackoffMin
	for {
		connected, err := s.listenOnce(ctx, channel, onConnect, onPayload)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if connected {
			backoff = listenBackoffMin
		}
		s.log().Warn("notification listener disconnected; reconnecting", "channel", channel, "error", err, "retry_in", backoff)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, listenBackoffMax)
	}
}

// listenOnce holds one connection until it fails or ctx is done. connected
// reports whether LISTEN was established.
func (s *service) listenOnce(ctx context.Context, channel string, onConnect func(), onPayload func(string)) (connected bool, err error) {
	conn, err := s.deps.DB.DB().Conn(ctx)
	if err != nil {
		return false, fmt.Errorf("store: listen: acquire connection: %w", err)
	}
	defer func() { _ = conn.Close() }()

	err = conn.Raw(func(driverConn any) error {
		pc, err := pgxConn(driverConn)
		if err != nil {
			return err
		}
		if _, err := pc.Exec(ctx, "LISTEN "+channel); err != nil {
			return fmt.Errorf("store: listen: %w", err)
		}
		connected = true
		onConnect()
		for {
			waitCtx, cancel := context.WithTimeout(ctx, listenPingEvery)
			n, err := pc.WaitForNotification(waitCtx)
			cancel()
			switch {
			case err == nil:
				onPayload(n.Payload)
			case ctx.Err() != nil:
				return ctx.Err()
			case errors.Is(err, context.DeadlineExceeded):
				// Idle: probe the connection so a dead one is noticed.
				pingCtx, cancelPing := context.WithTimeout(ctx, listenPingEvery)
				_, perr := pc.Exec(pingCtx, "SELECT 1")
				cancelPing()
				if perr != nil {
					return fmt.Errorf("store: listen: connection check: %w", perr)
				}
			default:
				return fmt.Errorf("store: listen: %w", err)
			}
		}
	})
	return connected, err
}

// pgxConn unwraps a database/sql driver connection (possibly wrapped by the
// OpenTelemetry driver) to the pgx connection.
func pgxConn(driverConn any) (*pgx.Conn, error) {
	for range 4 {
		switch c := driverConn.(type) {
		case *stdlib.Conn:
			return c.Conn(), nil
		case interface{ Raw() driver.Conn }:
			driverConn = c.Raw()
		default:
			return nil, fmt.Errorf("store: listen needs the pgx driver, got %T", driverConn)
		}
	}
	return nil, fmt.Errorf("store: listen: cannot reach the pgx connection")
}

// parseNotify parses "<job_id>:<generation>".
func parseNotify(payload string) (jobID string, generation uint64, ok bool) {
	i := strings.LastIndexByte(payload, ':')
	if i <= 0 {
		return "", 0, false
	}
	gen, err := strconv.ParseUint(payload[i+1:], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return payload[:i], gen, true
}
