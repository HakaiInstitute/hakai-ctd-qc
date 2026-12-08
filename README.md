# hakai-ctd-qc

`hakai-ctd-qc` is the main package used to handle the QCing of the CTD
Datasets maintained by the Hakai Institute. Please refer to the
[test description manual](doc/tests_description.md) for a full description of the
different tests applied within this package, the
[QC configuration tables](doc/table_qc_config.md) for the per-variable test
parametrization, and the [known issues](doc/hakai_dataset_known_issues/known_issues.md)
for examples of the dataset artefacts these tests are meant to catch.

## Quick Start

The following commands will start a docker container, request all ctd casts that are
awaiting qc from the default api, and process them in batches of `chunksize` casts.
Flags are **not** uploaded back to the database unless `UPDATE_SERVER_DATABASE=true`
is set in the `.env`.

```terminal
git clone git@GitHub.com:HakaiInstitute/hakai-ctd-qc.git
cd hakai-ctd-qc
cp sample.env .env
docker compose up
```

## Installation

The present package can be installed locally or through a docker container.
In all cases, it is best to clone locally the package and apply the appropriate configuration.

```terminal
git clone git@GitHub.com:HakaiInstitute/hakai-ctd-qc.git
```

### Local development

**Requirements:** Python 3.13+, [uv](https://docs.astral.sh/uv/)

**Install dependencies:**

```bash
uv sync
```

**Create .env:**
Copy the `sample.env` file as `.env` and replace the different values accordingly.

```bash
cp sample.env .env
```

### Configuration

Every option can be given either on the command line or through its environment
variable. The variables read by the application are:

| Variable | Purpose |
| --- | --- |
| `HAKAI_API_TOKEN` | Hakai API credentials string used to authenticate the client. Required. |
| `HAKAI_API_ROOT` | API to QC against (default `https://portaldev.hakai.org/api`). |
| `QC_PROCESSING_STAGES` | Processing stages to pick up (default `8_binAvg,8_rbr_processed`). |
| `UPDATE_SERVER_DATABASE` | Upload the resulting flags back to the database. Off by default. |
| `CTD_CAST_CHUNKSIZE` | Number of casts processed per chunk (default `100`). |
| `RUN_TEST_SUITE` | Run against the fixed hakai_id test suite instead of pending casts. |
| `SENTRY_DSN` | Enables Sentry reporting when set. |
| `SENTRY_MONITOR_ID` | Sentry cron monitor slug for the scheduled run. |
| `SENTRY_MINIMUM_DATE` | Casts older than this date do not generate Sentry warnings. |
| `SENTRY_LEVEL` / `SENTRY_EVENT_LEVEL` | Breadcrumb and event thresholds (default `INFO` / `WARNING`). |
| `ENVIRONMENT` | Sentry environment tag (default `development`). |
| `LOGURU_LEVEL` | Console log level. |
| `LOG_FILE` | When set, also logs to this file (weekly rotation, one month retention). |
| `IGNORE_WARNINGS` | Suppress `FutureWarning` and `DeprecationWarning`. |

### Methods

#### Command Line Interface

Once installed the package hakai_ctd_qc can be run via the command line.
See the help menu for a complete description of the different options:

```console
uv run python -m hakai_ctd_qc --help

Usage: python -m hakai_ctd_qc [OPTIONS]

Options:
  --hakai_ids TEXT            Comma delimited list of hakai_ids to qc
  --processing-stages TEXT    Comma list of processing_stage profiles to
                              review [env=QC_PROCESSING_STAGES]  [default:
                              8_binAvg,8_rbr_processed]
  --test-suite                Run Test suite [env=RUN_TEST_SUITE]
  --api-root TEXT             Hakai API root to use [env=HAKAI_API_ROOT]
                              [default: https://portaldev.hakai.org/api]
  --upload-flag               Update database flags
                              [env=UPDATE_SERVER_DATABASE]
  --chunksize INTEGER         Process profiles by chunk
                              [env=CTD_CAST_CHUNKSIZE]  [default: 100]
  --sentry-minimum-date TEXT  Minimum date to use to generate sentry warnings
                              [env=SENTRY_MINIMUM_DATE]
  --profile PATH              Run cProfile
  --help                      Show this message and exit.
```

Before retrieving any cast, the tool checks the `rebuild_status` endpoint of the target
API and exits early if a database rebuild is in progress.

### Deployments

The hakai_ctd_qc tool is deployed via a Docker container (see [Dockerfile](Dockerfile)) and run from Windmill. Each Windmill run pulls the :latest tag of its image (ghcr.io/hakaiinstitute/hakai_ctd_qc for main, ghcr.io/hakaiinstitute/hakai_ctd_qc_dev for development) before starting the container, so a freshly built image is picked up automatically on the next run without a separate deploy step. On container start, the application
will request all ctd casts that are awaiting qc and process them in batches of `chunksize` casts.

- development: https://windmill-dev-server.windmill.hakai.app/scripts/get/d35488d8aec4898b?workspace=data-pipelines -> qc hakaidev database
- main: https://windmill-dev-server.windmill.hakai.app/scripts/get/58d138bc6d80e3d4?workspace=data-pipelines -> qc hakai database
    - a cron schedule is applied to this instance to qc latest data submitted.

see [Windmill Schedules](https://windmill-dev-server.windmill.hakai.app/schedules?filter_kind=schedule&user_and_folders_only=false&status=all) for container run schedule

### Continuous Integration

All CI lives in `.github/workflows/`.

1. **Test suite** — [test-package.yml](.github/workflows/test-package.yml) runs
   `uv run pytest tests/` on pull requests touching `hakai_ctd_qc/**`, `tests/**`,
   `pyproject.toml` or `uv.lock`, and on every push to `main`/`development`. It runs
   **without a `HAKAI_API_TOKEN`**: the suite defaults to `--test-suite-from local` and
   reads the committed parquet fixtures in `tests/test_data/`. A session-scoped
   `_forbid_api_calls` fixture fails the run if anything tries to build an API client
   during a local run, so an accidental network dependency surfaces as a clear error
   instead of a credential prompt.

2. **Docker build test** — [test-docker-build.yml](.github/workflows/test-docker-build.yml)
   runs on pull requests targeting `main` or `development`, and on manual dispatch. It is
   path-filtered: it only fires when `pyproject.toml`, `Dockerfile`, `docker-compose.yaml`
   or the workflow file itself changes, so a pure Python change will not trigger it. The
   job writes a `.env` holding the `HAKAI_API_TOKEN` secret, then runs
   `docker compose up --build --abort-on-container-exit --exit-code-from hakai-profile-qc`.
   `--build` forces a rebuild of the image instead of reusing the published `:latest`, and
   `--exit-code-from` propagates the container's exit code so a failing run fails the job.
   Because only `HAKAI_API_TOKEN` is set, the container runs with the CLI defaults: it QCs
   profiles at `processing_stage={8_binAvg,8_rbr_processed}` against
   `https://portaldev.hakai.org/api` with uploading disabled, so the check exercises a real
   end-to-end QC pass without writing anything back to the database.

3. **Production image build** — [build.yml](.github/workflows/build.yml) runs on push to
   `main` and on manual dispatch. It builds and pushes
   `ghcr.io/hakaiinstitute/hakai_ctd_qc`, tagging `latest` on `main`. Semver tag patterns
   are also configured, but since the workflow only triggers on branch pushes and manual
   dispatch — never on a git tag — `latest` is in practice the only tag produced.

4. **Development image build** — [build_dev.yml](.github/workflows/build_dev.yml) does the
   same on push to `development`, publishing to
   `ghcr.io/hakaiinstitute/hakai_ctd_qc_dev`.

   Both build workflows use Buildx with the GitHub Actions layer cache
   (`cache-from/to: type=gha`) and push to GHCR as the `hakai-it` account using the
   `CI_TOKEN` secret. Windmill pulls `:latest` on its next scheduled run, so merging to
   `main` or `development` *is* the deploy step — there is no separate release action.

5. **Workflow hardening** — all workflows pin actions to a commit SHA, declare
   least-privilege `permissions: contents: read`, and check out with
   `persist-credentials: false`. These came out of the Trivy and zizmor remediation in
   [#53](https://github.com/HakaiInstitute/hakai-ctd-qc/pull/53); adding an unpinned action,
   a broader permission, or a credential-persisting checkout will reintroduce those
   findings. The scanners themselves are not run from a workflow in this repository.

6. **Errors and monitoring** — Sentry is used to monitor the different errors and cron jobs.
   Only the main deployment is required to run a cron job to make sure any newly submitted
   data is QCed; the run is wrapped in a Sentry cron monitor keyed on `SENTRY_MONITOR_ID`.
   See the following links for any
   [issues](https://hakai-institute.sentry.io/projects/ctd-auto-qc/?project=6685251) and
   [cron issues](https://hakai-institute.sentry.io/crons/8ac7c3da-4e18-4c7b-9ce9-c0fa22956775/?project=6685251&statsPeriod=7d)
   encountered.

### Tests parametrization

The different tests applied are defined within the respective configurations:

- [Hakai tests](hakai_ctd_qc/config/hakai_ctd_profile_tests_config.json)
- [QARTOD Tests](hakai_ctd_qc/config/hakai_ctd_profile_qartod_test_config.json)

A subset of hakai_ids is used to test the qc tool and is maintained [here](hakai_ctd_qc/config/HAKAI_ID_TEST_SUITE.txt)

Manual flags can also be implemented on any instrument-specific variables via the [grey-list](hakai_ctd_qc/HakaiProfileDatasetGreyList.csv),
which overwrites any automatically generated flags.

### Testing

To make sure the tests are working appropriately a series of pytests are available. Some of the tests are specific to the hakai tests, others to the hakai test suite.

The test suite is made available locally via the parquet files in `tests/test_data/`, or
retrieved from the development or production database.

To run all the tests locally:

```shell
uv run pytest .
```

This needs no credentials and makes no network calls. It reads three committed
snapshots from `tests/test_data/`: the cast data, the cast metadata, and the station
list (`hakai_stations.parquet`, which supplies the `station_depth` used by the
`depth_in_station_range` test). Pinning the station list also keeps the expected flags
stable when a station's recorded depth changes in the database.

To run all the tests with the production data (hecate) or development data (goose). Use the `--test-suite-from` option. Here's an example for goose:

```shell
uv run pytest . --test-suite-from goose
```

By default the suite re-runs the QC locally when `--test-suite-from=local` and checks
the source's own stored flags otherwise. Use `--test-suite-qc` to force either
behaviour — for example, to check the flags already stored in goose without re-running
the QC:

```shell
uv run pytest . --test-suite-from goose --test-suite-qc False -k test_source_expected_results
```

#### Regenerating the fixtures

The snapshots are refreshed individually so that updating one does not silently
re-baseline the others against current server state:

```shell
uv run python -m tests.utils stations          # station list only
uv run python -m tests.utils data metadata     # cast data and metadata
uv run python -m tests.utils                   # all three
```

Refreshing `data` or `metadata` re-baselines the expected QC results, so review the
resulting diff before committing it.

#### Test suite performance

The full QC pipeline is the dominant cost, so it runs **once per session** and each
test module receives a copy (copying the result is ~0.05 s, versus minutes for a QC
pass). If you add a module that needs QCed data, depend on the existing `df_local`
fixture rather than calling `run_qc_profiles` yourself, or the suite will pay for
another full pass.
