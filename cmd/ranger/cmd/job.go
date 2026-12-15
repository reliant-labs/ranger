package cmd

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/store"
)

// newJobCmd builds `ranger job`: administration of jobs that needs no API
// round trip. Like `ranger apikey` it talks to Postgres directly
// (DATABASE_URL), because what it records is a Ranger administrator's
// decision, made with the same standing as database access.
func newJobCmd(_ Deps) *cobra.Command {
	root := &cobra.Command{
		Use:          "job",
		Short:        "Administer Ranger jobs directly in the database",
		Long:         "Administer jobs directly in the database named by the DATABASE_URL environment variable (sensitive config has no flag).",
		SilenceUsage: true,
	}
	var uid string
	allow := &cobra.Command{
		Use:   "allow-adoption <namespace>/<name> --rangerjob-uid <uid>",
		Short: "Let one Kubernetes RangerJob adopt an existing job",
		Long: `Let one Kubernetes RangerJob adopt an existing Ranger job.

The operator adopts a job only when both sides agree: the RangerJob carries the
annotation ranger.reliantlabs.io/adopt: "true" (Kubernetes asks), and the job
carries the label ranger.reliantlabs.io/adoptable-by=<the RangerJob's UID>
(Ranger consents). This command sets that label. The UID names one resource
that exists, so a RangerJob created later under the same name inherits nothing.

Find the UID with: kubectl get rangerjob <name> -n <namespace> -o jsonpath='{.metadata.uid}'`,
		Example: `  ranger job allow-adoption prod/kvcache --rangerjob-uid 0b1f2d1e-6c3a-4f0e-9a51-7d2f3c4b5a60`,
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ns, name, err := store.ParseJobRef(args[0])
			if err != nil {
				return err
			}
			return withStore(cmd, func(ctx context.Context, st store.Service) error {
				j, err := st.AllowJobAdoption(ctx, ns, name, uid)
				if err != nil {
					return fmt.Errorf("%s/%s: %w", ns, name, err)
				}
				_, _ = fmt.Fprintf(cmd.OutOrStdout(), "job %s/%s may now be adopted by the RangerJob with UID %s\n", j.Namespace, j.Name, uid)
				return nil
			})
		},
	}
	allow.Flags().StringVar(&uid, "rangerjob-uid", "", "the RangerJob's metadata.uid (required)")
	_ = allow.MarkFlagRequired("rangerjob-uid")
	config.RegisterFlags(allow)
	root.AddCommand(allow)
	return root
}
