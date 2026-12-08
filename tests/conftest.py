from pathlib import Path

import pandas as pd
import pytest
from loguru import logger

from hakai_ctd_qc.__main__ import _derived_ocean_variables, run_qc_profiles
from tests.utils import (
    STATIONS_FILE,
    get_hakai_stations,
    get_hakai_test_suite_data,
    get_hakai_test_suite_metadata,
)

MODULE_PATH = Path(__file__).parent


def pytest_addoption(parser):
    parser.addoption(
        "--test-suite-from",
        action="store",
        default="local",
        help="Define from which source the test suite is retrieved (local,hecate,goose)",
    )
    parser.addoption(
        "--test-suite-qc",
        action="store",
        default=None,
        help=(
            "Define if the test suite is re-qced locally (True) or relies on the QC "
            "already stored in the source (False). Defaults to re-qcing only when "
            "--test-suite-from=local."
        ),
    )


@pytest.fixture(scope="session")
def source(request):
    return request.config.getoption("--test-suite-from")


@pytest.fixture(scope="session")
def test_suite_qc(request, source):
    """Whether the expected-results tests run the QC or read the source's own flags."""
    option = request.config.getoption("--test-suite-qc")
    if option is None:
        return source == "local"
    return str(option).strip().lower() in ("true", "1", "yes")


# The fixtures below are split in two: a session-scoped `_*_source` that does the
# expensive work exactly once, and a module-scoped copy handed to the tests. Several
# tests mutate the dataframe in place (adding derived columns, converting time
# columns), so each module still gets its own copy and stays isolated from the others.


@pytest.fixture(scope="session")
def _df_initial_source(source):
    if source == "local":
        logger.debug("Fetching test suite from local")
        df = pd.read_parquet(MODULE_PATH / "test_data" / "ctd_test_suite.parquet")
    elif source in ("hecate", "goose"):
        df = get_hakai_test_suite_data(source)
    else:
        raise ValueError(
            f"Invalid source '{source}' for the test suite. Must be one of 'local', 'hecate', 'goose'"
        )

    return df.set_index("ctd_data_pk")


@pytest.fixture(scope="module")
def df_initial(_df_initial_source):
    return _df_initial_source.copy()


@pytest.fixture(scope="session")
def _df_metadata_source(source):
    if source == "local":
        return pd.read_parquet(
            MODULE_PATH / "test_data" / "ctd_test_suite_metadata.parquet"
        )
    elif source in ("hecate", "goose"):
        return get_hakai_test_suite_metadata(api_root="hecate")
    else:
        raise ValueError(
            f"Invalid source '{source}' for the test suite. Must be one of 'local', 'hecate', 'goose'"
        )


@pytest.fixture(scope="module")
def df_local_metadata(_df_metadata_source):
    return _df_metadata_source.copy()


@pytest.fixture(scope="session")
def hakai_stations(source):
    """Station list used by the depth_in_station_range test.

    Read from a committed snapshot so the suite runs offline and so the results
    do not drift when a station's recorded depth changes in the database.
    """
    if Path(STATIONS_FILE).exists():
        return pd.read_parquet(STATIONS_FILE)

    if source == "local":
        # Deliberately not falling back to the API here: a local run is expected
        # to be offline, and in CI there is no token, so an implicit fetch would
        # stall on authentication instead of reporting the real problem.
        raise FileNotFoundError(
            f"Missing station snapshot {STATIONS_FILE}. Generate it with "
            "`uv run python -m tests.utils stations` and commit the result."
        )

    logger.warning(
        "Missing station snapshot {}; falling back to the API for source={}.",
        STATIONS_FILE,
        source,
    )
    return get_hakai_stations()


@pytest.fixture(autouse=True, scope="session")
def _forbid_api_calls(source):
    """Fail loudly if a local run reaches for the Hakai API.

    Without this an accidental API dependency shows up as a credential prompt or
    a confusing timeout in CI, where no token is configured.
    """
    if source != "local":
        yield
        return

    import hakai_ctd_qc.__main__ as qc_main

    def _refuse():
        raise RuntimeError(
            "The test suite tried to build a Hakai API client while running with "
            "--test-suite-from=local. Local runs must read tests/test_data/*.parquet; "
            "regenerate those fixtures with `uv run python -m tests.utils`."
        )

    original = qc_main.get_client
    qc_main.get_client = _refuse
    try:
        yield
    finally:
        qc_main.get_client = original


@pytest.fixture(scope="session")
def _df_local_qced(_df_initial_source, _df_metadata_source, hakai_stations):
    """Run the full QC pipeline over the test suite once per session."""
    df = _derived_ocean_variables(_df_initial_source.reset_index())
    df = run_qc_profiles(df, _df_metadata_source.copy(), stations=hakai_stations)
    return df.set_index("ctd_data_pk")


@pytest.fixture(scope="module")
def df_local(_df_local_qced):
    return _df_local_qced.copy()
