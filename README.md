# UGC ETL Scaler

One-shot application that reads Kafka consumer lag and scales the Docker Compose
`ugc-etl` service up or down. It is intended to be scheduled by host cron or
another batch scheduler against a long-running scaler container.

The scaler uses a capacity model calibrated from measured ETL throughput.
It estimates required ingest rate as incoming Kafka traffic plus a backlog
drain component, scales up directly to the smallest worker count that can meet
that demand, and scales down one worker at a time with a stricter utilization
threshold. A shared file lock and cooldown prevent overlapping runs and rapid
oscillation. Docker, Kafka, or configuration failures return a non-zero exit
code without changing the worker count.

Lag is computed per partition as `high_watermark - effective_offset`. The
effective offset uses the committed offset when available; when it is absent
(`OFFSET_INVALID`, `None`, or negative), the scaler falls back to the broker
low watermark. This matches the ETL consumer's `auto.offset.reset=earliest`
behavior and keeps demand-based scaling active even when some partitions have
not been committed yet. Kafka metadata/offset query errors are still treated as
hard failures. Workers below `MIN_WORKERS` are still restored before rate
estimation is attempted.

`ugc-etl-scaler` is production-only in this project and is not used with the
development stack.

## Build

From the portfolio repository root:

```bash
docker compose up -d --build ugc-etl-scaler
```

The image includes Python, Docker CLI, and the Docker Compose plugin. The
container stays running (`tail -f /dev/null`) so cron or operators can execute
one scaling decision at a time with `docker compose exec`.

## Run one decision

Keep the scaler container running as part of the production stack, then execute
one decision inside it:

```bash
# Keep the scaler container running in the background
docker compose up -d --build ugc-etl-scaler

# Execute one scaler decision inside that running container
docker compose exec -T ugc-etl-scaler python -m app.main
```

Compose injects `PROJECT_DIR=${PWD}` and bind-mounts that same host path so
relative Compose build contexts and volumes stay valid for the host Docker
daemon. The Docker socket lets the container drive the host daemon. The named
volume `ugc_etl_scaler_state` persists cooldown, watermark baseline, and lock
state across runs. The service joins `kafka_net` so broker hostnames such as
`kafka-1` resolve.

For a decision preview, override `DRY_RUN`:

```bash
docker compose exec -T -e DRY_RUN=true ugc-etl-scaler python -m app.main
```

Dry-run still queries Docker and Kafka, but does not change replicas or update
the cooldown timestamp / watermark baseline.

## Configuration

Settings are loaded exclusively from environment variables. In the integrated
stack they come from [`env-files/.env.ugc-etl-scaler`](../env-files/.env.ugc-etl-scaler)
(with `PROJECT_DIR` overridden by Compose to `${PWD}`). Local defaults and a
copyable template are in [`.env.example`](.env.example).

- `PROJECT_DIR` (default `/workspace`): absolute Compose project path on the
  host; mount the repo at this same path in the container.
- `COMPOSE_FILE` (default `docker-compose.yml`).
- `SERVICE` (default `ugc-etl`).
- `KAFKA_BOOTSTRAP_SERVERS` (default three production brokers).
- `KAFKA_TOPICS` (default `ugc-events,ugc-anonymous-events`).
- `GROUP_ID` (default `ugc-etl`).
- `MIN_WORKERS` (default `1`).
- `MAX_WORKERS` (default `4`): hardware safety cap before Kafka partition cap.
- `SINGLE_WORKER_THROUGHPUT` (default `150000` rows/s) and
  `ADDITIONAL_WORKER_THROUGHPUT` (default `15000` rows/s per extra worker):
  the only defaults inferred from the ClickHouse profiler `write_read`
  insert-throughput test (batch size `50000`, matching `ETL_BATCH_SIZE`;
  cluster totaling 8 CPUs and 8 GB RAM — 4 nodes × 2 CPUs / 2 GB).
- `TARGET_DRAIN_SECONDS` (default `600`): backlog drain target window.
- `TARGET_UTILIZATION` (default `0.8`): utilization limit for scale-up
  capacity checks.
- `SCALE_DOWN_UTILIZATION` (default `0.6`): stricter utilization threshold
  required before scaling down.
- `COOLDOWN_SECONDS` (default `300`).
- `COMMAND_TIMEOUT_SECONDS` (default `60`).
- `KAFKA_TIMEOUT_SECONDS` (default `30`).
- `STATE_FILE` (default `/var/lib/ugc-etl-scaler/state.json`).
- `DRY_RUN` (default `false`).
- `LOG_LEVEL` (default `INFO`).

Effective worker cap is `min(MAX_WORKERS, total_partitions_across_KAFKA_TOPICS)`.
With the current production topics (three partitions each), partition capacity
is six, and the default hardware cap is four.

Rate model:

- `required_rate = incoming_rate + total_lag / TARGET_DRAIN_SECONDS`
- `raw_capacity(n) = SINGLE_WORKER_THROUGHPUT + ADDITIONAL_WORKER_THROUGHPUT * (n - 1)`
- scale up to the smallest `n` where
  `required_rate <= raw_capacity(n) * TARGET_UTILIZATION`
- scale down one worker when demand is below
  `raw_capacity(n - 1) * SCALE_DOWN_UTILIZATION`

Incoming rate is derived from high-watermark deltas between consecutive scaler
runs for partitions present in both observations. On first run (or missing /
corrupt state), the scaler stores the current watermark baseline and skips
demand-based scaling until a second observation is available.
The defaults assume one Kafka event produces one ClickHouse row. If your ETL
expands or collapses events, adjust throughput values to rows/s equivalents.

With defaults and your benchmark assumptions, raw capacity is:

- `1` worker: `150000` rows/s
- `2` workers: `165000` rows/s
- `3` workers: `180000` rows/s
- `4` workers: `195000` rows/s

## Host cron

Keep `ugc-etl-scaler` running as part of the stack, then invoke one decision
each minute with `docker compose exec`. Set `PROJECT_DIR` in the env file (or
rely on Compose’s `${PWD}` override) to the host absolute path of the repo:

```cron
* * * * * cd /absolute/path/to/movies_portfolio && /usr/local/bin/docker compose exec -T ugc-etl-scaler python -m app.main >> /tmp/ugc-etl-scaler.log 2>&1
```

To roll back, remove the cron entry and explicitly restore one worker:

```bash
docker compose up -d --no-deps --scale ugc-etl=1 ugc-etl
```

This image uses Docker Compose as its scaling backend. Running it in a
Kubernetes Job would still require access to a Docker daemon and does not scale
a Kubernetes Deployment.

## Tests

Run the fast unit suite without Docker:

```bash
python -m venv .venv && source .venv/bin/activate
python -m pip install -r requirements-dev.txt
pytest tests/test_scaler.py
```

The functional suite runs pytest on the host against an isolated Docker Compose
stack. It uses a real Kafka broker and the real Compose scaling backend, but
scales only a harmless `test-worker` container:

```bash
docker compose -f docker-compose.tests.yaml up --build -d
pytest tests/functional
docker compose -f docker-compose.tests.yaml down -v
```

GitHub Actions runs the same unit and functional suites. The functional job
builds this isolated stack on the runner, reports its logs on failure, and
always removes its containers and volumes.

## Code quality (PEP pipeline)

Lint tooling includes a pre-commit hook and the `ugc-etl-scaler-pep` GitHub
Actions workflow. Relevant pushes and pull requests run these jobs in order:

1. `ruff` checks formatting and lint rules.
2. `unit-tests` runs `python -m pytest tests/test_scaler.py` without Docker.
3. `functional-tests` runs `python -m pytest tests/functional` against
   `docker-compose.tests.yaml`.

The workflow is triggered by changes to Python and test files, dependency and
tool configuration, the Docker test stack, or the workflow itself.

With the virtual environment activated:

```bash
python -m pip install -r requirements-dev.txt
pre-commit install
```

Run checks manually:

```bash
ruff format --check .
ruff check .
```

Auto-format and apply safe lint fixes:

```bash
ruff check --fix .
ruff format .
```
