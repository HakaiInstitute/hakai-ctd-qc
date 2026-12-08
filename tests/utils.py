import os

import pandas as pd
from loguru import logger

from hakai_ctd_qc.variables import CTD_CAST_DATA_VARIABLES, HAKAI_TEST_SUITE

MODULE_PATH = os.path.dirname(__file__)
TEST_DATA_PATH = os.path.join(MODULE_PATH, "test_data")

TEST_SUITE_DATA_FILE = os.path.join(TEST_DATA_PATH, "ctd_test_suite.parquet")
TEST_SUITE_METADATA_FILE = os.path.join(
    TEST_DATA_PATH, "ctd_test_suite_metadata.parquet"
)
STATIONS_FILE = os.path.join(TEST_DATA_PATH, "hakai_stations.parquet")


def _get_client():
    """Build an API client on demand.

    Imported lazily so that collecting the test suite does not pull in
    `hakai_api` and require credentials when running against local fixtures.
    """
    from hakai_api import Client

    return Client()


def define_api_root(api_root=None):
    logger.debug("Selecting API root=={}", api_root)
    if api_root == "hecate":
        return "https://portal.hakai.org/api"
    elif api_root == "goose":
        return "https://portaldev.hakai.org/api"
    return api_root


def get_hakai_test_suite_data(api_root=None):
    client = _get_client()
    root = define_api_root(api_root) or client.api_root
    logger.debug(f"Fetching test suite from {root}")
    query = (
        root
        + "/ctd/views/file/cast/data?hakai_id={"
        + ",".join(HAKAI_TEST_SUITE)
        + "}&fields="
        + ",".join(CTD_CAST_DATA_VARIABLES)
        + "&limit=-1"
    )
    response = client.get(query)
    response.raise_for_status()
    return pd.DataFrame(response.json())


def get_hakai_test_suite_data_locally():
    df = get_hakai_test_suite_data()
    df.to_parquet(TEST_SUITE_DATA_FILE)


def get_hakai_test_suite_metadata(api_root=None):
    client = _get_client()
    root = define_api_root(api_root) or client.api_root
    query = (
        root
        + "/ctd/views/file/cast?hakai_id={"
        + ",".join(HAKAI_TEST_SUITE)
        + "}&limit=-1"
    )
    response = client.get(query)
    response.raise_for_status()
    return pd.DataFrame(response.json())


def get_hakai_test_suite_metadata_locally():
    df = get_hakai_test_suite_metadata()
    df.to_parquet(TEST_SUITE_METADATA_FILE)


def get_hakai_stations():
    """Retrieve the full station list from the production database.

    Only the stations referenced by the test suite are needed, but the endpoint
    returns the whole list and it is small, so it is snapshotted as-is.
    """
    from hakai_ctd_qc.__main__ import get_hakai_station_list

    return get_hakai_station_list()


def get_hakai_stations_locally():
    df = get_hakai_stations()
    # station_depth drives depth_in_station_range_test; the rest of the columns
    # are carried along so the snapshot can serve other tests later.
    df.to_parquet(STATIONS_FILE)


GENERATORS = {
    "data": get_hakai_test_suite_data_locally,
    "metadata": get_hakai_test_suite_metadata_locally,
    "stations": get_hakai_stations_locally,
}

if __name__ == "__main__":
    import sys

    # Update the local fixtures. Named individually so that refreshing one
    # snapshot does not silently re-baseline the others against current
    # server state, which would change the expected QC results.
    requested = sys.argv[1:] or list(GENERATORS)
    unknown = [name for name in requested if name not in GENERATORS]
    if unknown:
        raise SystemExit(
            f"Unknown fixture(s) {unknown}. Choose from: {', '.join(GENERATORS)}"
        )
    for name in requested:
        logger.info("Regenerating {} fixture", name)
        GENERATORS[name]()
