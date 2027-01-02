#!/usr/bin/env bash
# Runs the persona soak (awa/tests/persona_soak_test.rs) against a matrix of
# throwaway PostgreSQL containers, one engine after another.
#
#   scripts/persona-soak.sh [engine ...]
#
# Engines: pg17 (postgres:17), pg18 (postgres:18) and pg18-cassert (an
# assert-enabled, -O0 build of PostgreSQL 18; set SOAK_CASSERT_IMAGE). With no
# arguments all three run in that order.
#
# Environment:
#   AWA_SOAK_SECONDS          load phase length per engine (default 900)
#   AWA_SOAK_PERSONAS         comma list, default all of mia,tom,priya,sam,alex,chaos,
#                             watchers,support,uiops,impatient,python,fanout,shardops,abandon,txn,
#                             smallpool,deadletters
#   AWA_SOAK_SEED             fixes the workload mix and chaos schedule
#   AWA_SOAK_SCALE            multiplies rates and queue counts (default 1)
#   AWA_SOAK_SHARDOPS_SCALE   multiplies the shardops persona's rates on its own (default 1)
#   AWA_SOAK_SHARDOPS_SCHEMA_CREATE
#                             1 (default) lets the shardops application roles create objects in
#                             the schema, so lanes are created on the fly; 0 withholds schema
#                             CREATE and has the operator provision lanes before raising a count
#   AWA_SOAK_RING_PARKING, AWA_SOAK_CLAIM_ROUTES
#                             0 turns off parked slots or compact claim routing before the load
#                             starts (default 1, the library's default for a new database)
#   AWA_SOAK_UPGRADE_FROM_BIN an earlier release's awa binary creates the schema and this build
#                             migrates it; parked slots and claim routing then default to off
#   AWA_SOAK_RING_SWITCH_SECONDS
#                             how far into the load to move that database's rings to the ledger,
#                             under the 10 minutes after which the maintenance leader does it
#   AWA_SOAK_ABANDON_CLAIMS   claims held by each killed process of the abandon persona (default 4000;
#                             25000 or more reproduces a large abandoned-claim backlog)
#   AWA_SOAK_ABANDON_KILLS, AWA_SOAK_ABANDON_KILL_SECONDS
#                             how many processes are SIGKILLed (default 4) and the seconds between
#                             kills (default 180)
#   AWA_SOAK_ABANDON_BOUND_SECONDS
#                             seconds after a kill within which the rescue backlog must clear and the
#                             claim ring must be free to rotate (default 120)
#   AWA_SOAK_TXN_PRODUCERS, AWA_SOAK_TXN_SERIALIZABLE_PERCENT, AWA_SOAK_TXN_HOLD_MS
#                             the txn persona's concurrent producers (default 16), the share of its
#                             transactions that are SERIALIZABLE rather than REPEATABLE READ
#                             (default 50) and the longest pause between a transaction's first
#                             read and its enqueue (default 40)
#   AWA_SOAK_DEAD_LETTERS, AWA_SOAK_DEAD_LETTERS_EVERY_SECONDS
#                             jobs the deadletters persona sends to the DLQ each round and then
#                             retries or purges in one bulk operation (default 10000), and the
#                             seconds between rounds (default 300)
#   AWA_SOAK_RESCUE_INTERVAL_SECONDS
#                             heartbeat and deadline rescue interval of every runtime (default: the
#                             harness's 3 s and 2 s; the library default for heartbeat rescue is 30 s)
#   AWA_SOAK_HEARTBEAT_SECONDS, AWA_SOAK_STALENESS_SECONDS
#                             heartbeat interval and heartbeat staleness of every runtime (default 2 s
#                             and 12 s, so rescues happen often; the library's are 30 s and 90 s).
#                             At the library's, a live job that starts twice is a violation; at the
#                             default 12 s an exhausted pool can cause it, so it is only counted
#   AWA_SOAK_CHAOS_POOL_LEADER
#                             1 aims every pool exhaustion at the maintenance leader (default 0)
#   AWA_SOAK_MEMORY_SLOPE_MIB_PER_100K, AWA_SOAK_MEMORY_WARMUP_SECONDS,
#   AWA_SOAK_MEMORY_MIN_EXECUTIONS, AWA_SOAK_MEMORY_SAMPLE_SECONDS
#                             memory growth gate: largest accepted growth of the soak process's
#                             resident memory per 100k executions after the warm-up (default 64 MiB,
#                             120 s warm-up, evaluated from 20000 executions, sampled every 5 s)
#   AWA_SOAK_SERVER_MEMORY_MIB
#                             resident memory the awa serve process may reach (default 512)
#   AWA_SOAK_COMPLETION_STALL_SECONDS, AWA_SOAK_COMPLETION_STALL_MEMORY_MIB
#                             halfway through the load, hold back queue-storage completions for this
#                             many seconds while claims continue (default 0: off); resident memory
#                             may rise by at most the given MiB over the stall (default 128)
#   AWA_SOAK_IDLE_SECONDS     idle phase after the run quiesced, with the runtimes up and no load
#                             (default 90); the idle transaction and WAL ceilings apply to it, and
#                             the per-backend memory check keeps sampling through it
#   AWA_SOAK_PG_MEMORY_*, AWA_SOAK_ADMIN_*, AWA_SOAK_RING_*, AWA_SOAK_PIN*_SECONDS, ...
#                             thresholds of the resource, maintenance-progress, admin-latency and
#                             drain checks; see the persona soak section of docs/test-plan.md.
#                             Backend memory is read inside each run's container, which this
#                             script names in AWA_SOAK_PG_CONTAINER
#   SOAK_RESULTS_DIR          output directory (default ./soak-results/<timestamp>)
#   SOAK_BASE_PORT            first host port; engines use consecutive ports (default 15471)
#   SOAK_MAX_CONNECTIONS      server max_connections (default 480)
#   SOAK_PG_CPUS              CPU limit for each database container (default: none)
#   SOAK_PG_MEMORY            memory limit for each database container, as `docker run --memory`
#                             takes it (default: none)
#   SOAK_PG_ARGS              extra server arguments for pg17 and pg18, e.g.
#                             "-c log_lock_waits=on -c deadlock_timeout=5ms"
#   SOAK_KEEP_SERVER_LOG      set to 1 to write server.log for a run that passed too
#   SOAK_PG_STAT_STATEMENTS   set to 0 to run without pg_stat_statements; by default it is loaded and
#                             the soak database's top statements by total time are appended to
#                             <engine>/pg-stat-statements.tsv every 60 s (cumulative, with epoch_ms)
#   AWA_SOAK_QUEUE_ROTATE_MS, AWA_SOAK_CLAIM_ROTATE_MS, AWA_SOAK_PRUNE_LOCK_TIMEOUT_MS
#                             queue and claim ring rotation intervals and the prune lock timeout
#                             of every in-process runtime (default: the pressure base interval for
#                             the rings, 1000 ms or 4000 ms, and the library's 10 ms)
#   AWA_PRESSURE_ROTATE_MULTIPLIER
#                             1 (default) or 4: the base rotation interval of the queue, lease and
#                             claim rings of every runtime, including the python and
#                             claim-and-abandon processes, as 1000 ms or 4000 ms
#   AWA_SOAK_DIAG_STATEMENT_TIMEOUT_MS, AWA_SOAK_DIAG_LOCK_TIMEOUT_MS
#                             statement and lock timeouts of the txn persona's reads and the
#                             open-claims capture at claim-ring stalls (default 2000 and 100)
#   SOAK_CASSERT_IMAGE        image for pg18-cassert (default awa-pg18-cassert:18.6-O0, built by
#                             docker/pg18-cassert/Dockerfile; the
#                             -epqlog5 build, which logs every partition-pruning setup with its
#                             query text, is opt-in for diagnosing pruning crashes)
#   SOAK_SKIP_PREPARE         set to 1 to skip building the awa binary and the Python bindings
#                             (neither is needed without the UI and python personas)
#   AWA_SOAK_GATE_PROOF       1 adds the durable handler-return and completion witnesses; with the
#                             python persona, preparation also installs asyncpg into
#                             awa-python/.venv, and the run refuses to start when AWA_SOAK_PYTHON
#                             cannot import it
#   SOAK_TEST_BIN             a prebuilt harness binary to run instead of `cargo test`
#   CARGO_TARGET_DIR          cargo target directory, as for any cargo build
#
# The admin UI personas drive the real `awa serve` binary and the python persona runs
# the awa-python bindings in a separate process; both are built once, before the first
# engine, with `cargo build --release -p awa-cli` and `uv` + `maturin develop --release`
# into awa-python/.venv.
#
# Every container is private to the run (name awa-soak-<engine>-<pid>) and is
# removed on exit, including on failure or interruption. Containers that already
# exist are never touched.
set -uo pipefail

cd "$(dirname "$0")/.."

SECONDS_PER_ENGINE="${AWA_SOAK_SECONDS:-900}"
BASE_PORT="${SOAK_BASE_PORT:-15471}"
MAX_CONNECTIONS="${SOAK_MAX_CONNECTIONS:-480}"
STATEMENT_ARGS=()
[ "${SOAK_PG_STAT_STATEMENTS:-1}" = 1 ] &&
  STATEMENT_ARGS=(-c shared_preload_libraries=pg_stat_statements -c pg_stat_statements.track=top -c pg_stat_statements.max=2000)
CASSERT_IMAGE="${SOAK_CASSERT_IMAGE:-awa-pg18-cassert:18.6-O0}"
RESULTS_DIR="${SOAK_RESULTS_DIR:-$PWD/soak-results/$(date +%Y%m%d-%H%M%S)}"
ENGINES=("$@")
if [ ${#ENGINES[@]} -eq 0 ]; then
  ENGINES=(pg17 pg18 pg18-cassert)
fi

mkdir -p "$RESULTS_DIR"

# The python persona writes its gate-proof witnesses with asyncpg, which is only a dev
# dependency of awa-python.
GATE_PROOF_PYTHON_DEPS="asyncpg>=0.31.0"
python_gate_proof() {
  [ "${AWA_SOAK_GATE_PROOF:-0}" = 1 ] || return 1
  case ",${AWA_SOAK_PERSONAS:-python}," in
    *,python,*) return 0 ;;
    *) return 1 ;;
  esac
}

prepare() {
  echo "== building the awa binary and the Python bindings"
  cargo build --release -p awa-cli || return 1
  if [ ! -x awa-python/.venv/bin/python ]; then
    uv venv --quiet awa-python/.venv || return 1
    uv pip install --quiet --python awa-python/.venv maturin || return 1
  fi
  if python_gate_proof && [ -z "${AWA_SOAK_PYTHON:-}" ]; then
    uv pip install --quiet --python awa-python/.venv "$GATE_PROOF_PYTHON_DEPS" || return 1
  fi
  (cd awa-python && VIRTUAL_ENV="$PWD/.venv" PATH="$PWD/.venv/bin:$PATH" maturin develop --release) || return 1
}
if [ "${SOAK_SKIP_PREPARE:-0}" != 1 ]; then
  prepare >"$RESULTS_DIR/prepare.log" 2>&1 || { echo "prepare failed; see $RESULTS_DIR/prepare.log" >&2; exit 2; }
fi
export AWA_SOAK_PYTHON="${AWA_SOAK_PYTHON:-$PWD/awa-python/.venv/bin/python}"
if python_gate_proof && ! "$AWA_SOAK_PYTHON" -c 'import asyncpg' >/dev/null 2>&1; then
  echo "AWA_SOAK_GATE_PROOF=1 needs asyncpg in $AWA_SOAK_PYTHON for the python persona; install it with:" >&2
  echo "  uv pip install --python '$AWA_SOAK_PYTHON' '$GATE_PROOF_PYTHON_DEPS'" >&2
  exit 2
fi
export AWA_SOAK_AWA_BIN="${AWA_SOAK_AWA_BIN:-${CARGO_TARGET_DIR:-$PWD/target}/release/awa}"
CONTAINERS=()
SAMPLER_PIDS=()

stop_samplers() {
  for pid in "${SAMPLER_PIDS[@]:-}"; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null
  done
  SAMPLER_PIDS=()
}

cleanup() {
  stop_samplers
  for container in "${CONTAINERS[@]:-}"; do
    [ -n "$container" ] && docker rm -f -v "$container" >/dev/null 2>&1
  done
}
trap cleanup EXIT
trap 'exit 130' INT TERM

start_container() {
  local engine="$1" name="$2" port="$3"
  local cpu_args=()
  [ -n "${SOAK_PG_CPUS:-}" ] && cpu_args=(--cpus "$SOAK_PG_CPUS")
  [ -n "${SOAK_PG_MEMORY:-}" ] && cpu_args+=(--memory "$SOAK_PG_MEMORY")
  local common=(-c "max_connections=$MAX_CONNECTIONS" -c max_locks_per_transaction=256 -c shared_buffers=512MB -c "log_line_prefix=%m [%p] %u@%a " ${STATEMENT_ARGS[@]+"${STATEMENT_ARGS[@]}"})
  local extra=()
  read -r -a extra <<<"${SOAK_PG_ARGS:-}"
  common+=(${extra[@]+"${extra[@]}"})
  case "$engine" in
    pg17)
      docker run -d --name "$name" --shm-size=1g ${cpu_args[@]+"${cpu_args[@]}"} -e POSTGRES_PASSWORD=test -p "127.0.0.1:$port:5432" postgres:17 "${common[@]}" >/dev/null ;;
    pg18)
      docker run -d --name "$name" --shm-size=1g ${cpu_args[@]+"${cpu_args[@]}"} -e POSTGRES_PASSWORD=test -p "127.0.0.1:$port:5432" postgres:18 "${common[@]}" >/dev/null ;;
    pg18-cassert)
      # The image ships an initialised, trust-authenticated cluster in /data. Parallel query is
      # off: at -O0 a handful of admin reads would otherwise take every core.
      local pgargs='-c listen_addresses=0.0.0.0 -c max_connections='"$MAX_CONNECTIONS"' -c max_locks_per_transaction=256 -c shared_buffers=512MB -c track_activity_query_size=65536 -c max_parallel_workers_per_gather=0 -c logging_collector=on -c log_directory=/data/log -c log_filename=pg.log -c log_rotation_size=0 '"${STATEMENT_ARGS[*]}"
      case "$CASSERT_IMAGE" in
        *epqlog*)
          # The instrumented build logs an AWAEPQ line, with the full query text, for every
          # partition-pruning setup: tens of gigabytes per hour under this workload. The log
          # collector writes into a FIFO whose reader drops those messages and keeps the rest
          # (assertion failures, crash notices, errors) in /data/log/pg-filtered.log.
          SOAK_PG_LOG_FILE=/data/log/pg-filtered.log
          docker run -d --name "$name" --shm-size=1g ${cpu_args[@]+"${cpu_args[@]}"} -p "127.0.0.1:$port:5432" "$CASSERT_IMAGE" sh -c '
            mkdir -p /data/log
            rm -f /data/log/pg.log /data/log/pg-filtered.log
            mkfifo /data/log/pg.log
            awk -W interactive "
              /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] /{
                pid=\"\"; if (match(\$0,/\\[[0-9]+\\]/)) pid=substr(\$0,RSTART,RLENGTH)
                if (\$0 ~ /AWAEPQ/) {skip=1; epq[pid]=1}
                else if (\$0 ~ /STATEMENT:/ && (pid in epq)) {skip=1; delete epq[pid]}
                else {skip=0; delete epq[pid]}
              }
              !skip{print; fflush()}" \
              </data/log/pg.log >>/data/log/pg-filtered.log &
            exec postgres -D /data '"$pgargs"'' >/dev/null ;;
        *)
          SOAK_PG_LOG_FILE=/data/log/pg.log
          docker run -d --name "$name" --shm-size=1g ${cpu_args[@]+"${cpu_args[@]}"} -p "127.0.0.1:$port:5432" "$CASSERT_IMAGE" \
            sh -c 'mkdir -p /data/log && exec postgres -D /data '"$pgargs" >/dev/null ;;
      esac ;;
    *)
      echo "unknown engine: $engine (expected pg17, pg18 or pg18-cassert)" >&2
      return 1 ;;
  esac
}

wait_ready() {
  local name="$1" deadline=$((SECONDS + 120))
  until docker exec "$name" psql -U postgres -d postgres -Atc 'select 1' >/dev/null 2>&1; do
    if [ "$SECONDS" -ge "$deadline" ]; then
      echo "container $name did not become ready" >&2
      docker logs --tail 40 "$name" >&2
      return 1
    fi
    sleep 1
  done
  sleep 2
}

sample_stats() {
  local name="$1" out="$2"
  echo "time,cpu_percent,mem" >"$out"
  while true; do
    docker stats --no-stream --format '{{.CPUPerc}},{{.MemUsage}}' "$name" 2>/dev/null |
      sed "s/^/$(date +%H:%M:%S),/" >>"$out"
    sleep 15
  done
}

# The soak database's top statements by total execution time, cumulative since the server
# started, every 60 s: per-window costs are the differences between snapshots by queryid.
sample_statements() {
  local name="$1" database="$2" out="$3"
  printf 'epoch_ms\tqueryid\tcalls\ttotal_exec_ms\trows\tshared_blks_hit\tshared_blks_read\tquery\n' >"$out"
  while true; do
    docker exec "$name" psql -U postgres -d postgres -Atq -c "COPY (
      SELECT (extract(epoch FROM clock_timestamp()) * 1000)::bigint, s.queryid, s.calls,
             round(s.total_exec_time::numeric, 1), s.rows, s.shared_blks_hit, s.shared_blks_read,
             left(regexp_replace(s.query, '\s+', ' ', 'g'), 300)
      FROM pg_stat_statements AS s
      JOIN pg_database AS d ON d.oid = s.dbid
      WHERE d.datname = '$database'
      ORDER BY s.total_exec_time DESC
      LIMIT 100) TO STDOUT" >>"$out" 2>/dev/null
    sleep 60
  done
}

if [ -n "${SOAK_TEST_BIN:-}" ]; then
  harness_cmd=("$SOAK_TEST_BIN" persona_soak --ignored --nocapture --exact)
else
  harness_cmd=(cargo test --release -p awa --test persona_soak_test -- --ignored --nocapture)
fi

overall=0
for index in "${!ENGINES[@]}"; do
  engine="${ENGINES[$index]}"
  port=$((BASE_PORT + index))
  name="awa-soak-$engine-$$"
  out="$RESULTS_DIR/$engine"
  mkdir -p "$out"
  echo "== $engine on port $port (container $name)"
  start_container "$engine" "$name" "$port" || exit 2
  CONTAINERS+=("$name")
  wait_ready "$name" || exit 2

  log_env=(AWA_SOAK_PG_CONTAINER="$name")
  [ "$engine" = pg18-cassert ] && log_env+=(AWA_SOAK_PG_CONTAINER_LOG="$SOAK_PG_LOG_FILE")

  database="awa_soak_${engine//-/_}"
  sample_stats "$name" "$out/container-stats.csv" &
  SAMPLER_PIDS+=($!)
  if [ ${#STATEMENT_ARGS[@]} -gt 0 ]; then
    if docker exec "$name" psql -U postgres -d postgres -Atqc 'CREATE EXTENSION IF NOT EXISTS pg_stat_statements' >/dev/null 2>&1; then
      sample_statements "$name" "$database" "$out/pg-stat-statements.tsv" &
      SAMPLER_PIDS+=($!)
    else
      echo "   pg_stat_statements unavailable; continuing without it"
    fi
  fi

  env AWA_SOAK_DATABASE_URL="postgres://postgres:test@localhost:$port/$database" \
    AWA_SOAK_SECONDS="$SECONDS_PER_ENGINE" \
    AWA_SOAK_REPORT_DIR="$out" \
    "${log_env[@]}" \
    "${harness_cmd[@]}" >"$out/run.log" 2>&1
  status=$?

  stop_samplers
  if [ $status -ne 0 ]; then
    overall=1
    echo "   FAILED (exit $status); see $out/report.md and $out/reproducer.md"
    # Keep the server log with the reproducer when the run failed.
    docker logs "$name" >"$out/server.log" 2>&1 || true
    [ "$engine" = pg18-cassert ] && docker exec "$name" cat "$SOAK_PG_LOG_FILE" >"$out/server.log" 2>/dev/null
  else
    echo "   passed; report in $out/report.md"
    if [ "${SOAK_KEEP_SERVER_LOG:-0}" = 1 ]; then
      docker logs "$name" >"$out/server.log" 2>&1 || true
      [ "$engine" = pg18-cassert ] && docker exec "$name" cat "$SOAK_PG_LOG_FILE" >"$out/server.log" 2>/dev/null
    fi
  fi
  docker rm -f -v "$name" >/dev/null 2>&1
done

echo "results: $RESULTS_DIR"
exit $overall
