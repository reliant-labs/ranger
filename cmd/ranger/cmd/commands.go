// Ranger's commands besides the server roots: apikey, job, sim, extproc,
// sidecar, operator and adapter. root.go registers what userCommands returns.
package cmd

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" sql driver for DATABASE_URL
	"github.com/spf13/cobra"

	"github.com/reliant-labs/forge/pkg/apikey"
	"github.com/reliant-labs/forge/pkg/cmdkit"
	"github.com/reliant-labs/forge/pkg/orm"

	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/store"
)

// userCommands returns the top-level subcommands besides the server roots
// (roots_gen.go); cmd/ranger/cmd/root.go registers them.
func userCommands(deps Deps) []*cobra.Command {
	return []*cobra.Command{newAPIKeyCmd(deps), newJobCmd(deps), newSimCmd(deps), newExtprocCmd(deps), newSidecarCmd(deps), newOperatorCmd(deps), newAdapterCmd(deps)}
}

// newAPIKeyCmd builds `ranger apikey`: the bootstrap path for credentials.
// It talks to Postgres directly (DATABASE_URL, the same typed config the
// server reads), so the first admin key can be minted before any server runs.
func newAPIKeyCmd(_ Deps) *cobra.Command {
	root := &cobra.Command{
		Use:          "apikey",
		Short:        "Create, list and revoke Ranger API keys",
		Long:         "Manage API keys directly in the database named by the DATABASE_URL environment variable (sensitive config has no flag). Run `ranger db migrate up` first.",
		SilenceUsage: true,
	}
	var (
		name    string
		role    string
		job     string
		expires string
	)
	create := &cobra.Command{
		Use:   "create",
		Short: "Create an API key and print it once",
		Example: `  ranger apikey create --name bootstrap --role admin
  ranger apikey create --name kvcache-rangelet --role dataplane --job prod/kvcache --expires 720h
  ranger apikey create --name kvcache-routing --role routing --job prod/kvcache`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ttl, err := parseExpiry(expires)
			if err != nil {
				return err
			}
			return withStore(cmd, func(ctx context.Context, st store.Service) error {
				in := store.CreateAPIKeyInput{Name: name, Role: store.Role(role), CreatedBy: "cli"}
				if job != "" {
					ns, nm, err := store.ParseJobRef(job)
					if err != nil {
						return err
					}
					j, err := st.ResolveJob(ctx, ns, nm)
					if err != nil {
						return fmt.Errorf("--job %s: %w", job, err)
					}
					in.JobID = j.ID
				}
				if ttl > 0 {
					in.ExpiresAt = time.Now().Add(ttl)
				}
				created, err := st.CreateAPIKey(ctx, in)
				if err != nil {
					return err
				}
				out := cmd.OutOrStdout()
				_, _ = fmt.Fprintln(cmd.ErrOrStderr(), "Store this key now: it cannot be shown again.")
				_, _ = fmt.Fprintln(out, created.Key)
				return nil
			})
		},
	}
	create.Flags().StringVar(&name, "name", "", "label for the key (required)")
	create.Flags().StringVar(&role, "role", "", "one of "+joinRoles()+" (required): admin manages everything; dataplane may also register and heartbeat tasks; routing is read-only (assignments and job status); proxy is routing plus reporting the load a router sent (ranger extproc, an SDK client)")
	create.Flags().StringVar(&job, "job", "", "scope a dataplane, routing or proxy key to one job, as name or namespace/name (default: every job)")
	create.Flags().StringVar(&expires, "expires", "", "lifetime, e.g. 720h or 30d (default: never expires)")
	_ = create.MarkFlagRequired("name")
	_ = create.MarkFlagRequired("role")

	list := &cobra.Command{
		Use:   "list",
		Short: "List every API key, revoked ones included (never their secrets)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return withStore(cmd, func(ctx context.Context, st store.Service) error {
				keys, err := listEveryAPIKey(ctx, st)
				if err != nil {
					return err
				}
				return renderAPIKeys(cmd.OutOrStdout(), keys, time.Now())
			})
		},
	}

	revoke := &cobra.Command{
		Use:   "revoke <prefix>",
		Short: "Revoke an API key by its prefix (shown by `apikey list`)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return withStore(cmd, func(ctx context.Context, st store.Service) error {
				if err := st.RevokeAPIKey(ctx, args[0], time.Time{}); err != nil {
					return err
				}
				_, _ = fmt.Fprintf(cmd.OutOrStdout(), "revoked %s\n", args[0])
				return nil
			})
		},
	}

	generate := &cobra.Command{
		Use:   "generate",
		Short: "Print a new key without storing it, for the server's bootstrap admin key",
		Long: "Print a new, random API key. Nothing is stored and no database is needed. Give it to the server as " +
			bootstrapKeyEnv + " (the Helm chart's bootstrapAdminKey) and it registers it as an admin key at start.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			key, err := apikey.Generate()
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), key)
			return err
		},
	}

	// config.RegisterFlags registers local flags, so each leaf takes the typed
	// config's flags (--config, --environment, ...) itself.
	for _, c := range []*cobra.Command{create, list, revoke} {
		config.RegisterFlags(c)
	}
	root.AddCommand(create, list, revoke, generate)
	return root
}

// listEveryAPIKey walks every page of ListAPIKeys, revoked keys included:
// `ranger apikey list` shows the whole table.
func listEveryAPIKey(ctx context.Context, st store.Service) ([]store.APIKey, error) {
	var out []store.APIKey
	f := store.ListAPIKeysFilter{IncludeRevoked: true, PageSize: store.MaxAPIKeyPageSize}
	for {
		page, err := st.ListAPIKeys(ctx, f)
		if err != nil {
			return nil, err
		}
		out = append(out, page.Keys...)
		if page.NextPageToken == "" {
			return out, nil
		}
		f.PageToken = page.NextPageToken
	}
}

// joinRoles lists every role for flag help.
func joinRoles() string {
	names := make([]string, len(store.Roles))
	for i, r := range store.Roles {
		names[i] = string(r)
	}
	return strings.Join(names, ", ")
}

// renderAPIKeys writes the `apikey list` table. A key scoped to a job that has
// since been deleted shows the job id with "(deleted)": it authorizes nothing,
// but is still live until revoked.
func renderAPIKeys(out io.Writer, keys []store.APIKey, now time.Time) error {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "PREFIX\tNAME\tROLE\tJOB\tCREATED\tCREATED BY\tEXPIRES\tLAST USED\tSTATUS")
	for _, k := range keys {
		scope, exp, lastUsed, status := "*", "never", "never", "active"
		switch {
		case k.JobID == "":
		case k.JobName == "":
			scope = k.JobID + " (deleted)"
		default:
			scope = k.JobNamespace + "/" + k.JobName
		}
		if !k.ExpiresAt.IsZero() {
			exp = k.ExpiresAt.Format(time.RFC3339)
			if !k.ExpiresAt.After(now) {
				status = "expired"
			}
		}
		if !k.LastUsedAt.IsZero() {
			lastUsed = k.LastUsedAt.Format(time.RFC3339)
		}
		if !k.RevokedAt.IsZero() {
			status = "revoked"
		}
		createdBy := k.CreatedBy
		if createdBy == "" {
			createdBy = "-"
		}
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", k.Prefix, k.Name, k.Role, scope,
			k.CreatedAt.Format(time.RFC3339), createdBy, exp, lastUsed, status)
	}
	return w.Flush()
}

// withStore loads the typed config, opens the database it names and runs fn
// against a store over it. The pool is closed on every path.
func withStore(cmd *cobra.Command, fn func(ctx context.Context, st store.Service) error) error {
	cfg, err := config.Load(cmd)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	ctx, cancel := cmdkit.ContextWithTimeout(cmd.Context(), time.Minute, time.Minute)
	defer cancel()
	db, err := cmdkit.OpenDB(ctx, cmdkit.DBOptions{DSN: cfg.DatabaseUrl, MaxOpenConns: 2})
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	client, err := orm.NewClientWithDBContext(ctx, db, "postgres")
	if err != nil {
		return err
	}
	st, err := store.NewInstrumented(store.Deps{DB: client})
	if err != nil {
		return err
	}
	return fn(ctx, st)
}

// parseExpiry parses a lifetime: a Go duration, or whole days as "<n>d".
func parseExpiry(s string) (time.Duration, error) {
	if s == "" {
		return 0, nil
	}
	var (
		d   time.Duration
		err error
	)
	if days, ok := strings.CutSuffix(s, "d"); ok {
		var n int
		if n, err = strconv.Atoi(days); err == nil {
			d = time.Duration(n) * 24 * time.Hour
		}
	} else {
		d, err = time.ParseDuration(s)
	}
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("--expires %q: want a positive duration like 720h or 30d", s)
	}
	return d, nil
}
