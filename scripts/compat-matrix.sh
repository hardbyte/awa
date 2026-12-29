#!/usr/bin/env bash
# Binary/schema compatibility matrix (#367), run nightly.
#
# Rolling deploys guarantee old binaries run against the newest schema and
# the newest binary meets not-yet-migrated schemas. This harness exercises
# those skews with PINNED RELEASE ARTIFACTS (awa-pg wheels from PyPI — the
# compiled runtime, not a source build of an old tag):
#
#   forward-0.6.23  latest released 0.6.x lifecycle (enqueue/claim/complete/
#                   cancel) against the newest schema in columns authority.
#                   Proves additive refresh migrations past the 0.6 migrator's
#                   recognized ceiling (v043, e.g. the #422 jobs_compat refresh)
#                   do not need a 0.6.x patch: workers carry no version gate,
#                   only the migrator does.
#   forward-0.6.20  the same lifecycle on the oldest release the 0.7 upgrade
#                   guide takes without a stop at a later 0.6.
#   forward-0.6.2   the same lifecycle on the oldest supported rolling-upgrade
#                   source (the required 0.6.2 stepping-stone).
#   post-flip       after the ring-authority flip, a 0.6.2 artifact, which
#                   reads the ring cursor columns directly, is fenced: its
#                   cancel fails loudly and the compat cursor stays poisoned.
#                   0.6.23 reads the cursor through enqueue_ring_cursor(),
#                   which follows the ledger after the flip, so it cannot
#                   exercise this fence.
#   forward-0.5.7   producers still route through the compat layer to the
#                   active engine; workers are inert (canonical hot table is
#                   empty on a finalized cluster). Asserted, not assumed.
#   backward-guard  the newest `awa migrate` against a 0.5.7-era schema with
#                   live canonical work refuses loudly (ADR-037 gate) —
#                   message content and exit code asserted.
#
#   backward-0.6    the newest `awa migrate` against an UNFINALIZED schema
#                   installed by the latest 0.6.x release, with canonical work,
#                   also refuses (v041 exists, so there are pending migrations
#                   to gate), while the same schema finalized upgrades cleanly.
#
# The support statement lives in docs/stability.md.
set -euo pipefail
# Preserve Python stacks if a pinned native wheel crashes during teardown.
export PYTHONFAULTHANDLER=1

PGHOST=${PGHOST:-localhost}
PGPORT=${PGPORT:-5432}
PGUSER=${PGUSER:-postgres}
PGPASSWORD=${PGPASSWORD:-postgres}
export PGPASSWORD
BASE_URL="postgres://${PGUSER}:${PGPASSWORD}@${PGHOST}:${PGPORT}"
FWD_DB=awa_compat_forward
BACK_DB=awa_compat_backward
SCRIPT_DIR=$(cd -- "$(dirname -- "$0")" && pwd)
AWA_BIN=${AWA_BIN:-target/debug/awa}

psql_admin() { psql "${BASE_URL}/postgres" -v ON_ERROR_STOP=1 -qAt -c "$1"; }

echo "── setup: fresh databases"
psql_admin "DROP DATABASE IF EXISTS ${FWD_DB} WITH (FORCE)"
psql_admin "DROP DATABASE IF EXISTS ${BACK_DB} WITH (FORCE)"
psql_admin "CREATE DATABASE ${FWD_DB}"
psql_admin "CREATE DATABASE ${BACK_DB}"

echo "── setup: newest schema on ${FWD_DB}, finalized to queue storage"
"$AWA_BIN" --database-url "${BASE_URL}/${FWD_DB}" migrate
# Fresh-install finalize, exactly what a first worker's
# awa.storage_auto_finalize_if_fresh would do (valid because the database
# has no jobs and no runtimes).
psql "${BASE_URL}/${FWD_DB}" -v ON_ERROR_STOP=1 -q <<'SQL'
UPDATE awa.storage_transition_state
SET state = 'active',
    current_engine = 'queue_storage',
    prepared_engine = NULL,
    details = jsonb_build_object('schema', 'awa', 'auto_finalized', true),
    transition_epoch = transition_epoch + 1,
    updated_at = now(),
    finalized_at = now()
WHERE singleton;
INSERT INTO awa.runtime_storage_backends (backend, schema_name, updated_at)
VALUES ('queue_storage', 'awa', now())
ON CONFLICT (backend) DO UPDATE
SET schema_name = EXCLUDED.schema_name, updated_at = EXCLUDED.updated_at;

-- Model an upgraded v043 schema: upgrades start in columns authority. A
-- fresh install starts in ledger authority, so restore the compat cursors
-- from the seeded ledgers before exercising the 0.6.x/0.7 compatibility window.
UPDATE awa.ring_cursor_authority
SET authority = 'columns', flipped_at = NULL
WHERE singleton;
UPDATE awa.queue_ring_state AS state
SET current_slot = cursor.slot, generation = cursor.generation
FROM (SELECT slot, generation FROM awa.queue_ring_rotations ORDER BY generation DESC LIMIT 1) AS cursor
WHERE state.singleton;
UPDATE awa.lease_ring_state AS state
SET current_slot = cursor.slot, generation = cursor.generation
FROM (SELECT slot, generation FROM awa.lease_ring_rotations ORDER BY generation DESC LIMIT 1) AS cursor
WHERE state.singleton;
UPDATE awa.claim_ring_state AS state
SET current_slot = cursor.slot, generation = cursor.generation
FROM (SELECT slot, generation FROM awa.claim_ring_rotations ORDER BY generation DESC LIMIT 1) AS cursor
WHERE state.singleton;
SQL

# Released wheels cannot acquire Awa's new native completion join. On older
# CPython, interpreter finalization can force-unwind their Rust callback thread
# (python/cpython#87135). Pin a fixed interpreter for binary/schema evidence;
# current-wheel shutdown is separately regressed on Python 3.12 in CI.
COMPAT_PYTHON=${COMPAT_PYTHON:-3.13.12}
echo "── setup: pinned release artifacts (PyPI wheels, Python ${COMPAT_PYTHON})"
uv venv --quiet --clear --python "$COMPAT_PYTHON" .compat-venv-0623
uv pip install --quiet --python .compat-venv-0623 "awa-pg==0.6.23"
uv venv --quiet --clear --python "$COMPAT_PYTHON" .compat-venv-0620
uv pip install --quiet --python .compat-venv-0620 "awa-pg==0.6.20"
uv venv --quiet --clear --python "$COMPAT_PYTHON" .compat-venv-062
uv pip install --quiet --python .compat-venv-062 "awa-pg==0.6.2"
uv venv --quiet --clear --python "$COMPAT_PYTHON" .compat-venv-057
uv pip install --quiet --python .compat-venv-057 "awa-pg==0.5.7"

# Repeat only on an explicitly requested diagnostic run. A failed process
# immediately fails the matrix; repetitions never turn a failure into a pass.
repetitions=${COMPAT_REPETITIONS:-1}
if ! [[ "$repetitions" =~ ^[1-9][0-9]*$ ]] || [ "$repetitions" -gt 1000 ]; then
  echo "COMPAT_REPETITIONS must be an integer from 1 to 1000" >&2
  exit 2
fi
for ((iteration=1; iteration<=repetitions; iteration++)); do
  for version in 0.6.23 0.6.20 0.6.2; do
    suffix=${version//./}
    echo "── leg: forward-${version}, repetition ${iteration}/${repetitions}"
    DATABASE_URL="${BASE_URL}/${FWD_DB}" COMPAT_VERSION="$version" COMPAT_QUEUE="compat_forward_${suffix}" \
      python3 "${SCRIPT_DIR}/compat/run_python.py" \
        ".compat-venv-${suffix}/bin/python" "${SCRIPT_DIR}/compat/forward_060.py"
  done
done

echo "── leg: post-flip 0.6.2 is fenced"
"$AWA_BIN" --database-url "${BASE_URL}/${FWD_DB}" storage flip-ring-authority --force
DATABASE_URL="${BASE_URL}/${FWD_DB}" COMPAT_VERSION=0.6.2 COMPAT_QUEUE=compat_post_flip_062 \
  .compat-venv-062/bin/python "${SCRIPT_DIR}/compat/post_flip_060.py"
fence_state=$(psql "${BASE_URL}/${FWD_DB}" -qAt -F '|' -c \
  "SELECT a.authority, q.current_slot, q.generation
   FROM awa.ring_cursor_authority AS a
   CROSS JOIN awa.queue_ring_state AS q
   WHERE a.singleton AND q.singleton")
if [ "$fence_state" != "ledger|-1|-1" ]; then
  echo "FAIL: pinned 0.6.2 maintenance crossed the ledger-authority fence ($fence_state)" >&2
  exit 1
fi
echo "0.6.2 was fenced; compat cursor remains poisoned ($fence_state)"

echo "── leg: forward-0.5.7 (producer routes, worker inert)"
DATABASE_URL="${BASE_URL}/${FWD_DB}" .compat-venv-057/bin/python "${SCRIPT_DIR}/compat/forward_057.py"
routed=$(psql "${BASE_URL}/${FWD_DB}" -qAt -c \
  "SELECT count(*) FROM awa.jobs WHERE queue = 'compat_legacy'")
hot=$(psql "${BASE_URL}/${FWD_DB}" -qAt -c \
  "SELECT count(*) FROM awa.jobs_hot WHERE queue = 'compat_legacy'")
if [ "$routed" != "1" ] || [ "$hot" != "0" ]; then
  echo "FAIL: 0.5.7 insert should route to the active engine (view=$routed, jobs_hot=$hot)" >&2
  exit 1
fi
echo "0.5.7 insert routed to queue storage (visible in view, absent from jobs_hot)"

echo "── leg: backward guard (newest migrate refuses old unfinalized schema)"
DATABASE_URL="${BASE_URL}/${BACK_DB}" .compat-venv-057/bin/python "${SCRIPT_DIR}/compat/backward_prepare_057.py"
set +e
gate_output=$("$AWA_BIN" --database-url "${BASE_URL}/${BACK_DB}" migrate 2>&1)
gate_rc=$?
set -e
if [ "$gate_rc" -eq 0 ]; then
  echo "FAIL: newest migrate must refuse a 0.5.7 schema with canonical work" >&2
  echo "$gate_output"
  exit 1
fi
case "$gate_output" in
  *"storage transition not finalized"*"awa storage prepare"*) ;;
  *)
    echo "FAIL: refusal must name the finalize steps; got:" >&2
    echo "$gate_output"
    exit 1
    ;;
esac
echo "newest migrate refused legibly (exit ${gate_rc}, names the finalize steps)"

BACK06_DB=awa_compat_backward_06
echo "── leg: backward guard (0.6-final unfinalized schema with work refuses; finalized upgrades)"
psql_admin "DROP DATABASE IF EXISTS ${BACK06_DB} WITH (FORCE)"
psql_admin "CREATE DATABASE ${BACK06_DB}"
DATABASE_URL="${BASE_URL}/${BACK06_DB}" .compat-venv-0623/bin/python - <<'PY'
import asyncio, os
from dataclasses import dataclass
import awa

@dataclass
class LegacyJob:
    marker: str

async def main():
    client = awa.AsyncClient(os.environ["DATABASE_URL"])
    await client.migrate()
    await client.insert(LegacyJob(marker="stranded"), queue="compat_backward")
    print("0.6.23 schema prepared with canonical job")

asyncio.run(main())
PY
set +e
gate06_output=$("$AWA_BIN" --database-url "${BASE_URL}/${BACK06_DB}" migrate 2>&1)
gate06_rc=$?
set -e
if [ "$gate06_rc" -eq 0 ]; then
  echo "FAIL: newest migrate must refuse an unfinalized 0.6 schema with canonical work" >&2
  echo "$gate06_output"
  exit 1
fi
case "$gate06_output" in
  *"storage transition not finalized"*"awa storage prepare"*) ;;
  *)
    echo "FAIL: 0.6 refusal must name the finalize steps; got:" >&2
    echo "$gate06_output"
    exit 1
    ;;
esac
echo "newest migrate refused the unfinalized 0.6 schema legibly (exit ${gate06_rc})"

UP06_DB=awa_compat_upgrade_06
echo "── leg: the supported upgrade — finalized 0.6 schema with work migrates cleanly"
psql_admin "DROP DATABASE IF EXISTS ${UP06_DB} WITH (FORCE)"
psql_admin "CREATE DATABASE ${UP06_DB}"
DATABASE_URL="${BASE_URL}/${UP06_DB}" .compat-venv-0623/bin/python -c "
import asyncio, os, awa
async def main():
    client = awa.AsyncClient(os.environ['DATABASE_URL'])
    await client.migrate()
asyncio.run(main())
"
psql "${BASE_URL}/${UP06_DB}" -v ON_ERROR_STOP=1 -q <<'SQL'
UPDATE awa.storage_transition_state
SET state = 'active', current_engine = 'queue_storage', prepared_engine = NULL,
    details = jsonb_build_object('schema', 'awa', 'auto_finalized', true),
    transition_epoch = transition_epoch + 1, updated_at = now(), finalized_at = now()
WHERE singleton;
INSERT INTO awa.runtime_storage_backends (backend, schema_name, updated_at)
VALUES ('queue_storage', 'awa', now())
ON CONFLICT (backend) DO UPDATE
SET schema_name = EXCLUDED.schema_name, updated_at = EXCLUDED.updated_at;
SQL
DATABASE_URL="${BASE_URL}/${UP06_DB}" .compat-venv-0623/bin/python -c "
import asyncio, os, awa
from dataclasses import dataclass
@dataclass
class LiveJob:
    marker: str
async def main():
    client = awa.AsyncClient(os.environ['DATABASE_URL'])
    await client.insert(LiveJob(marker='live'), queue='compat_upgrade')
asyncio.run(main())
"
"$AWA_BIN" --database-url "${BASE_URL}/${UP06_DB}" migrate
upgraded=$(psql "${BASE_URL}/${UP06_DB}" -qAt -c "SELECT MAX(version) FROM awa.schema_version")
if [ "$upgraded" -lt 40 ]; then
  echo "FAIL: finalized 0.6 schema should upgrade to the newest version (got ${upgraded})" >&2
  exit 1
fi
echo "finalized 0.6 schema with live work upgraded cleanly to v${upgraded}"

echo
echo "compat matrix: all legs behaved as documented"
