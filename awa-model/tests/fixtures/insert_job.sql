SELECT id, state::text, run_at
FROM awa.insert_job_compat(
    $1::text,                   -- kind
    $2::text,                   -- queue
    $3::jsonb,                  -- args
    $4::text::awa.job_state,    -- state: 'available', or 'scheduled' with a run_at
    $5::smallint,               -- priority
    $6::smallint,               -- max_attempts
    $7::timestamptz,            -- run_at, or NULL
    $8::jsonb,                  -- metadata
    $9::text[],                 -- tags
    $10::bytea,                 -- unique_key, or NULL
    $11::text::bit(8),          -- unique_states, or NULL
    $12::bytea                  -- ordering_key, or NULL
)
