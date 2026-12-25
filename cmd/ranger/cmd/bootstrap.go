package cmd

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/reliant-labs/forge/pkg/serverkit"

	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
)

const (
	// bootstrapKeyEnv holds an admin key for the server to register at start.
	bootstrapKeyEnv = "RANGER_BOOTSTRAP_ADMIN_KEY"
	// bootstrapSourceEnv says where that value came from, for messages: the
	// chart sets it to the Secret and key.
	bootstrapSourceEnv = "RANGER_BOOTSTRAP_ADMIN_KEY_SOURCE"
)

// bootstrapAdminKey is the admin key the server is asked to register. Only an
// unset variable means none: one that is set and empty, or not a key, is an
// error, so a mistake does not look like a working install.
//
// It is read straight from the environment because the typed config cannot
// tell empty from unset.
func bootstrapAdminKey() (key, source string, err error) {
	key, set := os.LookupEnv(bootstrapKeyEnv) //nolint:forbidigo // see above
	if !set {
		return "", "", nil
	}
	source = bootstrapKeyEnv
	if from := os.Getenv(bootstrapSourceEnv); from != "" { //nolint:forbidigo // see above
		source = bootstrapKeyEnv + " (from " + from + ")"
	}
	if key == "" {
		return "", "", fmt.Errorf("%s is set but empty: put a key from `ranger apikey generate` there, or remove the setting", source)
	}
	if err := store.CheckBootstrapAdminKey(key); err != nil {
		return "", "", fmt.Errorf("%s: %w", source, err)
	}
	return key, source, nil
}

// registerBootstrapAdminKey stores key, waiting up to DB_CONNECT_TIMEOUT for
// the database and its schema (a migration may still be running). The process
// is not ready until it returns.
func registerBootstrapAdminKey(ctx context.Context, cfg serverkit.Config, logger *slog.Logger, key, source string) error {
	ctx, cancel := context.WithTimeout(ctx, cfg.DBConnectTimeout)
	defer cancel()
	db, err := serverkit.OpenDB(ctx, "pgx", cfg.DatabaseURL, cfg.DBPoolTuning, cfg.ConnectPolicy(logger))
	if err != nil {
		return fmt.Errorf("register the bootstrap admin key: open database: %w", err)
	}
	defer func() { _ = db.Close() }()

	wait := 250 * time.Millisecond
	for {
		prefix, state, err := store.RegisterBootstrapAdminKey(ctx, db, key)
		switch {
		case err == nil:
			if state == store.BootstrapKeyUnusable {
				metrics.RecordBootstrapKeyUnusable(ctx)
				logger.WarnContext(ctx, "the bootstrap admin key is revoked or expired and stays so; anything still using it is refused",
					"prefix", prefix, "source", source)
				return nil
			}
			logger.InfoContext(ctx, "bootstrap admin key "+string(state), "prefix", prefix, "source", source)
			return nil
		case store.IsBootstrapKeyError(err):
			return fmt.Errorf("%s: %w", source, err)
		}
		logger.WarnContext(ctx, "could not register the bootstrap admin key; retrying", "error", err, "retry_in", wait)
		select {
		case <-ctx.Done():
			return fmt.Errorf("register the bootstrap admin key: %w", err)
		case <-time.After(wait):
		}
		wait = min(2*wait, 5*time.Second)
	}
}
