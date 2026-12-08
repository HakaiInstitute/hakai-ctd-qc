# CHANGELOG

## Unreleased

### Remove

- Remove the fastapi endpoints and in-process scheduler added in v1.0.0. The tool is now
  run as a one-shot container scheduled by Windmill, so the HTTP API was no longer used.
- Drop the dependencies that only supported that API: `fastapi`, `uvicorn`, `apscheduler`,
  `scheduler`, `cron-descriptor`, and `panel`.

## v1.0.1(2026-06-19)
- Move package management to `uv`

## v1.0.0 (2024-08-25)

### Add

- Add fastapi endpoints to run qc on cron and trigger specific subsets on demande
  (removed again, see Unreleased)

## v0.3.0 (2024-07-02)

### Add

- Retrieve warnings from process_log
  - warning: slow do sensor for profiling application
  - warning: no soak detected
  - warning: lowered static cast threshold
- Include distance from station warning
- Integrate manual qc profile flags
- Add version test

## v0.2.0 (2023-11-03)

- Refactor code to rely in command line inputs or environment variables via the click package.
- Move package management to `poetry`` and [pyproject.toml](pyproject.toml)
- Reduce codebase
- Add pytest for nature trust sensor_submerged flags
