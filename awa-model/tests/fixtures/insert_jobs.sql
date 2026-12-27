SELECT id, state::text, run_at
FROM awa.insert_jobs_compat_batch(
    $1::text[],                 -- kind
    $2::text[],                 -- queue
    $3::jsonb[],                -- args
    $4::text[],                 -- state: 'available', or 'scheduled' with a run_at
    $5::smallint[],             -- priority
    $6::smallint[],             -- max_attempts
    $7::timestamptz[],          -- run_at, or NULL
    $8::jsonb[],                -- metadata
    $9::jsonb[],                -- tags: one JSON array of strings per job
    $10::bytea[],               -- unique_key, or NULL
    $11::text[],                -- unique_states, or NULL
    $12::text[],                -- hash of the ordering_key, or NULL
    $13::boolean                -- true leaves out jobs whose unique_key is taken
)
