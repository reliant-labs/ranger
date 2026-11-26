-- Keep existing jobs runnable after the pre-release public range rename.
-- Accept either spelling of the outer ProtoJSON fields in persisted specs.
UPDATE jobs SET spec = jsonb_set(spec, '{loadSource}', '"rangelet"')
WHERE spec->>'loadSource' = 'slicelet';

UPDATE jobs SET spec = jsonb_set(spec, '{load_source}', '"rangelet"')
WHERE spec->>'load_source' = 'slicelet';

WITH aliases(old_key, new_key) AS (
    VALUES ('slices_per_task', 'ranges_per_task'),
           ('bootstrap_slices_per_task', 'bootstrap_ranges_per_task'),
           ('merge_slices_per_task', 'merge_ranges_per_task'),
           ('split_slices_per_task', 'split_ranges_per_task'),
           ('max_total_slices', 'max_total_ranges')
), rewritten AS (
    SELECT j.id, fields.name,
           jsonb_object_agg(COALESCE(a.new_key, p.key), p.value ORDER BY a.old_key IS NULL) AS params
    FROM jobs j
    CROSS JOIN (VALUES ('balancerParams'), ('balancer_params')) AS fields(name)
    CROSS JOIN LATERAL jsonb_each(CASE
        WHEN jsonb_typeof(j.spec->fields.name) = 'object' THEN j.spec->fields.name
        ELSE '{}'::jsonb
    END) AS p
    LEFT JOIN aliases a ON a.old_key = p.key
    GROUP BY j.id, fields.name
    HAVING bool_or(a.old_key IS NOT NULL)
), patches AS (
    SELECT id, jsonb_object_agg(name, params) AS patch
    FROM rewritten
    GROUP BY id
)
UPDATE jobs j SET spec = j.spec || patches.patch
FROM patches WHERE patches.id = j.id;
