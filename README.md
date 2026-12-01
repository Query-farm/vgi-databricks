<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Databricks Jobs, Clusters and Query History in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-databricks/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-databricks/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-databricks/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-databricks?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/databricks/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-databricks</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

The Databricks workspace **control plane** as SQL tables: Lakeflow Jobs and every run and task
attempt, run output and errors, clusters and their events, cluster policies, instance pools, SQL
warehouses and the SQL query history, Lakeflow Declarative (DLT) pipelines with their updates and
event logs, Git folders, secret scope names and the workspace tree. It works with AWS, Azure and
GCP workspaces through the REST API (2.0 / 2.1 / 2.2), and it is read-only.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/databricks/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'databricks' AS databricks (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-databricks@v0.2.0 vgi-databricks-worker'
);

-- Scheduled jobs and their cron expressions
SELECT name, schedule_cron, schedule_timezone
FROM databricks.main.jobs
WHERE trigger_type = 'periodic' AND NOT schedule_paused
ORDER BY name;

-- Failed runs of one job in November 2026 (job_id and the start_time range
-- are sent to the API)
SELECT run_id, start_time, state_message
FROM databricks.main.job_runs
WHERE job_id = 101 AND result_state = 'FAILED' AND start_time >= TIMESTAMPTZ '2026-11-01'
ORDER BY start_time;

-- Tasks that needed retries
SELECT run_id, task_key, count(*) AS attempts
FROM databricks.main.job_run_tasks
GROUP BY ALL
HAVING count(*) > 1
ORDER BY attempts DESC;
```

## Credentials

Every table reads the one `databricks` secret in the session:

| Field | Meaning |
|---|---|
| `HOST` (required) | Workspace URL, e.g. `https://dbc-….cloud.databricks.com`, `https://adb-….azuredatabricks.net`, `https://….gcp.databricks.com`. A bare host name gets `https://`. |
| `TOKEN` | Personal access token, sent as a bearer token. |
| `CLIENT_ID`, `CLIENT_SECRET` | OAuth machine-to-machine: a service principal's OAuth secret, exchanged at `<HOST>/oidc/v1/token` (client credentials, scope `all-apis`). The token is cached per process and refreshed on expiry or a 401. |
| `AZURE_TOKEN` | An Azure AD (Entra ID) access token for the Azure Databricks resource. |
| `AUTH_TYPE` | `auto` (default: `TOKEN`, then `CLIENT_ID`/`CLIENT_SECRET`, then `AZURE_TOKEN`), `pat`, `oauth-m2m` or `azure`. |
| `PAGE_SIZE` | Items per API page (capped at each endpoint's maximum). |
| `TIMEOUT` | Per-request timeout in seconds (default 30). |

```sql
-- OAuth M2M with a service principal
CREATE SECRET dbx (TYPE databricks, HOST 'https://adb-1234567890123456.7.azuredatabricks.net',
                   CLIENT_ID '...', CLIENT_SECRET '...');
-- Azure AD token (e.g. from `az account get-access-token --resource 2ff814a6-3304-4ab8-85cb-cd0e6f879c1d`)
CREATE SECRET dbx (TYPE databricks, HOST 'https://adb-….azuredatabricks.net', AZURE_TOKEN '...');
```

Credentials are read from the secret on every call. They are never written to logs, error
messages or the scan cursor, and nothing is read from environment variables. The principal only
needs read permissions (`CAN VIEW` on jobs and clusters, `CAN MONITOR` on warehouses for other
users' query history, and so on): the worker calls GET endpoints and the read-only cluster events
query.

## Documentation

- **[Orchard: Query Databricks Jobs, Clusters and Query History](https://query.farm/products/orchard/connectors/databricks/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/databricks/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check              # ruff, mypy, pydoclint, pytest, SQL tests (stdio, launch, http), vgi-lint
make test-sql TRANSPORT=stdio
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
