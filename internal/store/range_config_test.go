package store_test

import (
	"testing"

	"github.com/reliant-labs/forge/pkg/testkit"

	forgedb "github.com/reliant-labs/ranger/db"
)

func TestMigratePreRenameRangeConfig(t *testing.T) {
	testkit.Slow(t, "applies and exercises the migration in a real PostgreSQL instance")
	h := newHarness(t)
	camel := h.seedJob(t, "prod", "camel", `{
		"loadSource":"slicelet", "loadWindow":"45s",
		"balancerParams":{"bootstrap_slices_per_task":4,"merge_slices_per_task":5,
			"split_slices_per_task":10,"max_total_slices":200,"move_churn":0.1,"max_total_ranges":300}
	}`)
	snake := h.seedJob(t, "prod", "snake", `{
		"load_source":"slicelet","balancer":"uniform","balancer_params":{"slices_per_task":8}
	}`)
	unrelatedSpec := `{"loadSource":"none","balancerParams":{"move_churn":0.1}}`
	unrelated := h.seedJob(t, "prod", "unrelated", unrelatedSpec)

	migration, err := forgedb.MigrationsFS.ReadFile("migrations/20261129000000_ranger_range_config.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	// Running again is safe, and modified jobs remain readable via the store.
	h.exec(t, string(migration))
	h.exec(t, string(migration))

	for _, tt := range []struct{ id, spec string }{
		{camel, `{"loadSource":"rangelet","loadWindow":"45s","balancerParams":{
			"bootstrap_ranges_per_task":4,"merge_ranges_per_task":5,"split_ranges_per_task":10,"max_total_ranges":300,"move_churn":0.1}}`},
		{snake, `{"load_source":"rangelet","balancer":"uniform","balancer_params":{"ranges_per_task":8}}`},
		{unrelated, unrelatedSpec},
	} {
		var got string
		var equal bool
		if err := h.db.QueryRowContext(h.ctx, `SELECT spec::text, spec = $2::jsonb FROM jobs WHERE id = $1`, tt.id, tt.spec).Scan(&got, &equal); err != nil {
			t.Fatal(err)
		}
		if !equal {
			t.Errorf("job %s: stored spec %s, want %s", tt.id, got, tt.spec)
		}
		if _, err := h.st.GetJob(h.ctx, tt.id); err != nil {
			t.Errorf("job %s: %v", tt.id, err)
		}
	}
}
