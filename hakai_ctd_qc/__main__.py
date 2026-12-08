import copy
import json
import os
import sys
import warnings
from functools import cache
from pathlib import Path

import click
import gsw
import numpy as np
import pandas as pd
import sentry_sdk
from dotenv import load_dotenv
from ioos_qc.config import Config
from ioos_qc.stores import PandasStore
from ioos_qc.streams import PandasStream
from loguru import logger
from sentry_sdk.crons import monitor
from sentry_sdk.integrations.sys_exit import SysExitIntegration
from sentry_sdk.integrations.logging import LoggingIntegration
from tqdm import tqdm
from tqdm.contrib.logging import logging_redirect_tqdm

from hakai_ctd_qc import hakai_tests, sentry_warnings, variables
from hakai_ctd_qc.hakai_tests import qartod_to_hakai_flag
from hakai_ctd_qc.utils import retry
from hakai_ctd_qc.variables import manual_qc_variables
from hakai_ctd_qc.version import __version__

load_dotenv(".env", override=True)


if os.getenv("IGNORE_WARNINGS") not in ("False", "0", "false", "", None):
    logger.info("Ignore Future and Deprecation Warnings")
    warnings.filterwarnings("ignore", category=FutureWarning)
    warnings.filterwarnings("ignore", category=DeprecationWarning)

logger.debug("Hakai Profile QC version: {}", __version__)

hakai_to_qartod_flag = {v: k for k, v in qartod_to_hakai_flag.items()}

QARTOD_DTYPE = pd.CategoricalDtype([9, 2, 1, 3, 4], ordered=True)


def check_hakai_database_rebuild(api_root):
    response = get_client().get(f"{api_root}/api/rebuild_status")
    is_running_rebuilding = response.json()[0]["rebuild_running"]
    if is_running_rebuilding:
        logger.warning(
            "Stop process early since Hakai DB {} is running a rebuild",
            api_root,
        )
        return True
    return False


def log_to_sentry():
    sentry_dsn = os.environ.get("SENTRY_DSN")
    if not sentry_dsn:
        return

    sentry_logging = LoggingIntegration(
        level=os.environ.get(
            "SENTRY_LEVEL", "INFO"
        ),  # Capture info and above as breadcrumbs
        event_level=os.environ.get(
            "SENTRY_EVENT_LEVEL", "WARNING"
        ),  # Send errors as events
    )
    sentry_sdk.init(
        dsn=sentry_dsn,
        integrations=[
            sentry_logging,
            SysExitIntegration(),
        ],
        environment=os.environ.get("ENVIRONMENT", "development"),
        release=f"hakai-profile-qc@{__version__}",
        traces_sample_rate=1.0,
    )


def run_profiling(output):
    import atexit
    import cProfile
    import io
    import pstats

    logger.info("Profiling...")
    pr = cProfile.Profile()
    pr.enable()

    def exit():
        pr.disable()
        logger.info("Profiling completed")
        s = io.StringIO()
        pstats.Stats(pr, stream=s).sort_stats("cumulative").print_stats()
        with open(output, "w") as file:
            file.write(s.getvalue())

    atexit.register(exit)


tqdm.pandas()
PACKAGE_PATH = Path(__file__).parent
DEFAULT_CONFIG_PATH = PACKAGE_PATH / ".." / "default-config.yaml"
ENV_CONFIG_PATH = PACKAGE_PATH / ".." / "config.yaml"

# Set logger
# logger.remove() # do not remove logger in the hopes that this will log to stdout and docker logs again
logger.add(lambda msg: tqdm.write(msg, end=""), colorize=True)
LOG_FILE = os.environ.get("LOG_FILE")
if LOG_FILE:
    logger.info("Log to file: {}", LOG_FILE)
    logger.add(LOG_FILE, rotation="1 week", retention="1 month")

HAKAI_TESTS_CONFIGURATION = json.loads(
    (PACKAGE_PATH / "config" / "hakai_ctd_profile_tests_config.json").read_text()
)
QARTOD_TESTS_CONFIGURATION = json.loads(
    (PACKAGE_PATH / "config" / "hakai_ctd_profile_qartod_test_config.json").read_text()
)
HAKAI_GREY_LIST = hakai_tests.load_grey_list(
    PACKAGE_PATH / "HakaiProfileDatasetGreyList.csv"
)

ioos_qc_coords_mapping = {
    "tinp": "measurement_dt",
    "zinp": "depth",
    "lon": "longitude",
    "lat": "latitude",
}


log_to_sentry()
logger.info("Start Process")
if "HAKAI_API_TOKEN" in os.environ:
    logger.info(
        "HAKAI_API_TOKEN as env variable: {}", len(os.environ["HAKAI_API_TOKEN"])
    )


@cache
def get_client():
    """Authenticated Hakai API client, built on first use.

    Kept lazy so that importing this module neither requires credentials nor
    hits the network, which lets the test suite run offline.
    """
    from hakai_api import Client

    return Client(credentials=os.environ.get("HAKAI_API_TOKEN"))


@cache
def get_hakai_station_list():
    """get_hakai_station_list
        Retrieve station list available within the Hakai production database.

    Returns:
        dataframe: full dataframe list of stations and
            associated depth, latitude, and longitude
    """
    return pd.DataFrame(
        get_client()
        .get("https://portal.hakai.org/api/eims/views/output/sites?limit=-1")
        .json()
    ).rename(columns={"name": "station", "depth": "station_depth"})


def _run_ioosqc_on_dataframe(df, qc_config, tinp="t", zinp="z", lat="lat", lon="lon"):
    """
    Apply ioos_qc configuration to a Pandas DataFrame by using the
    PandasStream mand PandasStore methods from ioos_qc
    """
    # Reset index ioos_qc failed otherwise
    original_index = list(df.index.names)
    if original_index == [None]:
        original_index = ["index"]
    df = df.reset_index()

    # Set Stream
    stream = PandasStream(df, time=tinp, z=zinp, lat=lat, lon=lon)
    # Set Configuration
    c = Config(qc_config)

    # Run
    results = stream.run(c)
    # Save to a pandas DataFrame
    store = PandasStore(results, axes={"t": tinp, "z": zinp, "lat": lat, "lon": lon})
    result_store = store.save(write_data=False, write_axes=False)

    return df.join(result_store).set_index(original_index)


def _generate_process_flags_json(cast, data):
    """
    Generate a JSON representation of the qced data compatible the
    hakai_api endpoint "{api_root}/ctd/process/flags/json/{row['ctd_cast_pk']}"
    """
    return json.dumps(
        {
            "cast": json.loads(
                cast[
                    ["ctd_cast_pk", "hakai_id", "processing_stage", "process_error"]
                ].to_json()
            ),
            "ctd_data": json.loads(
                data.query(f"hakai_id=='{cast['hakai_id']}'")
                .filter(regex="^ctd_data_pk$|_flag$|_flag_level_1$")
                .drop(
                    columns=[
                        "direction_flag",
                        "process_flag",
                        "process_flag_level_1",
                        "location_flag",
                        "location_flag_level_1",
                    ]
                )
                .to_json(orient="records")
            ),
        }
    )


def _derived_ocean_variables(df):
    """Compute Derived Variables with TEOS-10 equations"""

    def _drop_sbe_flag(x):
        return x.replace({-9.99e-29: np.nan})

    longitude = df["station_longitude"].fillna(df["longitude"])
    latitude = df["station_latitude"].fillna(df["latitude"])
    df["absolute salinity"] = gsw.SA_from_SP(
        _drop_sbe_flag(df["salinity"]),
        _drop_sbe_flag(df["pressure"]),
        longitude,
        latitude,
    )
    df["conservative temperature"] = gsw.CT_from_t(
        df["absolute salinity"],
        _drop_sbe_flag(df["temperature"]),
        df["pressure"],
    )
    df["density"] = gsw.rho(
        df["absolute salinity"],
        df["conservative temperature"],
        _drop_sbe_flag(df["pressure"]),
    )
    df["sigma0"] = gsw.sigma0(df["absolute salinity"], df["conservative temperature"])
    return df


def _convert_time_to_datetime(df):
    time_vars = ["start_dt", "bottom_dt", "end_dt", "measurement_dt"]
    for time_var in time_vars:
        df[time_var] = pd.to_datetime(df[time_var], utc=True)
    return df


def _cleanup():
    sentry_sdk.flush()
    sys.exit(1)


def run_qc_profiles(df, metadata, stations=None):
    """
    Main method that runs on a number of profiles a series of QARTOD tests and specific
    to the Hakai CTD Dataset.

    `stations` defaults to the live station list from the production database. The
    test suite passes a local snapshot instead so it can run offline.
    """
    if stations is None:
        stations = get_hakai_station_list()
    # Read configurations
    qartod_config = QARTOD_TESTS_CONFIGURATION
    hakai_tests_config = HAKAI_TESTS_CONFIGURATION

    # Regroup profiles by profile_id and direction and sort them along zinpQARTOD
    df = df.sort_values(by=["hakai_id", "direction_flag", "depth"])

    # Retrieve tested variables list
    tested_variable_list = []
    for context in qartod_config["contexts"]:
        for stream, _ in context["streams"].items():
            if stream not in tested_variable_list:
                tested_variable_list += [stream]

    # Find Flag values present in the data, attach a FAIL QARTOD Flag to them and replace them by NaN.
    #  Hakai database ingested some seabird flags -9.99E-29 which need to be recognized and removed.
    if "bad_value_test" in hakai_tests_config:
        df = hakai_tests.bad_value_test(
            df,
            **hakai_tests_config["bad_value_test"],
        )
        # Replace all bad values by np.nan
        df = df.replace({value: np.nan for value in [None, pd.NA, -9.99e-29]})

    # Run QARTOD tests
    # Use explicit iteration instead of groupby().progress_apply() so that group
    # key columns (hakai_id, direction_flag) are always present in the sub-DataFrame
    # regardless of the pandas/tqdm include_groups behaviour.
    # On profiles
    _profile_groups = df.query("direction_flag in ('d','u')").groupby(
        ["hakai_id", "direction_flag"]
    )
    _profile_results = [
        _run_ioosqc_on_dataframe(group, qartod_config, **ioos_qc_coords_mapping)
        for _, group in tqdm(
            _profile_groups,
            desc="Apply QARTOD Tests to individual profiles",
            unit=" profile",
            total=_profile_groups.ngroups,
        )
    ]
    df_profiles = pd.concat(_profile_results) if _profile_results else pd.DataFrame()

    # On static measurements
    # Drop QARTOD tests that aren't compatible with static unique mesurements
    static_qartod_config = copy.deepcopy(qartod_config)
    for context in static_qartod_config["contexts"]:
        for var, tests in context["streams"].items():
            tests["qartod"].pop("attenuated_signal_test", None)
    _static_groups = df.query("direction_flag in ('s')").groupby(
        ["hakai_id", "measurement_dt"]
    )
    _static_results = [
        _run_ioosqc_on_dataframe(group, static_qartod_config, **ioos_qc_coords_mapping)
        for _, group in tqdm(
            _static_groups,
            desc="Apply QARTOD Tests to individual static measurements",
            unit=" measurement",
            total=_static_groups.ngroups,
        )
    ]
    df_static = pd.concat(_static_results) if _static_results else pd.DataFrame()

    # Regroup back together profiles and static data
    df = pd.concat([df_profiles, df_static]).reset_index(drop=True)

    # HAKAI SPECIFIC TESTS #
    # This section regroup different non QARTOD tests which are specific to
    # Hakai profile dataset. Most of the them
    # uses the pandas dataframe to transform the data and apply divers tests.
    # DO CAP DETECTION
    logger.info("Apply Hakai Specific Tests")
    if "do_cap_test" in hakai_tests_config:
        do_config = hakai_tests_config["do_cap_test"].copy()
        for key in do_config.pop("variable"):
            logger.debug("DO Cap Detection to {} variable", key)
            df = hakai_tests.do_cap_test(
                df,
                key,
                **do_config,
            )

    # BOTTOM HIT DETECTION
    #  Find Profiles that were flagged near the bottom and assume this is
    # likely related to having it the bottom.
    if "bottom_hit_detection" in hakai_tests_config:
        logger.debug("Flag Bottom Hit Data")
        df = hakai_tests.bottom_hit_detection(
            df, **hakai_tests_config["bottom_hit_detection"]
        )

    # Detect PAR Shadow
    if "par_shadow_test" in hakai_tests_config:
        logger.debug("Flag PAR Shadow Data")
        df = hakai_tests.par_shadow_test(
            df,
            **hakai_tests_config["par_shadow_test"],
        )
    # Station Maximum Depth Test
    if "depth_range_test" in hakai_tests_config:
        logger.debug("Review maximum depth per profile vs station")
        df = hakai_tests.hakai_station_maximum_depth_test(
            df, stations, **hakai_tests_config["depth_range_test"]
        )
    # Apply Query Based Flag
    if "query_based_flag" in hakai_tests_config:
        logger.debug("Run Query Based flag test")
        df = hakai_tests.query_based_flag_test(
            df, hakai_tests_config["query_based_flag"]
        )
    # Apply processing_log related flags
    df = hakai_tests.apply_flag_from_process_log(df, metadata)

    # APPLY QARTOD FLAGS FROM ONE CHANNEL TO OTHER AGGREGATED ONES
    # Generate Hakai Flags
    for var in tqdm(
        tested_variable_list, desc="Aggregate flags for each variables", unit="var"
    ):
        logger.debug("Apply flag results to {}", var)
        consirederd_flag_columns = "|".join(
            hakai_tests_config["flag_aggregation"]["default"]
            + hakai_tests_config["flag_aggregation"].get(var, [])
            + [f"{var}_qartod_.*|{var}_hakai_.*|{var}_manual_qc_flag"]
        )
        df = _get_hakai_flag_columns(df, var, consirederd_flag_columns)

    # Apply Hakai Grey List
    # Grey List should overwrite the QARTOD Flags
    logger.debug("Apply Hakai Grey List")
    df = hakai_tests.grey_list(df, HAKAI_GREY_LIST)

    # Make sure that missing values and bad values are appropriately flagged
    for variable in df.columns:
        bad_value_flag = f"{variable}_hakai_bad_value_test"
        if bad_value_flag in df.columns:
            df.loc[df[bad_value_flag].isin([3, 4, 9]), f"{variable}_flag_level_1"] = (
                df.loc[df[bad_value_flag].isin([3, 4, 9]), bad_value_flag]
            )

    return df


@logger.catch(default=pd.DataFrame())
@retry()
def get_hakai_data(url):
    """Run query to hakai api and return a pandas dataframe if sucessfull."""
    response = get_client().get(url)
    response.raise_for_status()
    return pd.DataFrame(response.json())


@logger.catch(default=pd.DataFrame())
@retry()
def post_hakai_data(url, post):
    """Post data to hakai api"""
    response = get_client().post(url, post)
    response.raise_for_status()


@click.command()
@click.option("--hakai_ids", help="Comma delimited list of hakai_ids to qc", type=str)
@click.option(
    "--processing-stages",
    help="Comma list of processing_stage profiles to review [env=QC_PROCESSING_STAGES]",
    default="8_binAvg,8_rbr_processed",
    show_default=True,
    envvar="QC_PROCESSING_STAGES",
)
@click.option(
    "--test-suite",
    help="Run Test suite [env=RUN_TEST_SUITE]",
    is_flag=True,
    default=False,
    envvar="RUN_TEST_SUITE",
)
@click.option(
    "--api-root",
    help="Hakai API root to use [env=HAKAI_API_ROOT]",
    default="https://portaldev.hakai.org/api",
    show_default=True,
    envvar="HAKAI_API_ROOT",
)
@click.option(
    "--upload-flag",
    help="Update database flags [env=UPDATE_SERVER_DATABASE]",
    default=False,
    is_flag=True,
    show_default=True,
    envvar="UPDATE_SERVER_DATABASE",
)
@click.option(
    "--chunksize",
    help="Process profiles by chunk [env=CTD_CAST_CHUNKSIZE]",
    type=int,
    default=100,
    show_default=True,
    envvar="CTD_CAST_CHUNKSIZE",
)
@click.option(
    "--sentry-minimum-date",
    type=str,
    help="Minimum date to use to generate sentry warnings [env=SENTRY_MINIMUM_DATE]",
    default=None,
    envvar="SENTRY_MINIMUM_DATE",
)
@click.option("--profile", type=click.Path(), default=None, help="Run cProfile")
@logger.catch(reraise=True, onerror=_cleanup)
# run the main qc function and pass command line arugments to it
def main_cli(**kwargs):
    main(**kwargs)

# Main QC function run by the CLI or from the API
# when run it will process all available casts that have not been qc'd yet
# it will do it in chunks of 100 (default) casts at a time and
# will exit once all casts have been processed the default upload_flag is
# False so it will not update the results to the database.
@monitor(monitor_slug=os.getenv("SENTRY_MONITOR_ID"))
def main(
    hakai_ids: str = None,
    test_suite: bool = False,
    api_root: str = "https://portaldev.hakai.org/api",
    upload_flag: bool = False,
    processing_stages: str = "8_binAvg,8_rbr_processed",
    chunksize: int = 100,
    sentry_minimum_date: str = None,
    profile: str = None,
) -> dict:
    """QC Hakai Profiles on subset list of profiles given either via an
    hakai_id list, the `test_suite` flag or processing_stage.
    If no input is given, the tool will default to qc all the profiles
    that have been processed but not qced yet:
        processing_stage={8_binAvg,8_rbr_processed}

    Each options can be defined either as an argument
    or via the associated environment variable.

    Args:
        hakai_ids (str): Comma delimited list of hakai_ids to qc
        test_suite (bool): Run Test suite
        api_root (str): Hakai API root to use
        upload_flag (bool): Update database flags
        processing_stages (str): Comma list of processing_stage profiles to review
        chunksize (int): Process profiles by chunk
        sentry_minimum_date (str): Minimum date to use to generate sentry warnings
        profile (str): Run cProfile on the process

    """
    if check_hakai_database_rebuild(api_root):
        return
    if profile:
        run_profiling(profile)
    #  Generate filter query list based on input and configuration
    if hakai_ids:
        run_type = f"hakai_ids={hakai_ids}"
        sentry_sdk.set_tag("process", "special query")
        if isinstance(hakai_ids, list):
            hakai_ids = ",".join(hakai_ids)
        logger.info("Run QC on hakai_ids: {}", hakai_ids)
        cast_filter_query = "hakai_id={%s}" % hakai_ids
    elif test_suite:
        run_type = "Test Suite"
        logger.info("Running test suite")
        cast_filter_query = "hakai_id={%s}" % ",".join(variables.HAKAI_TEST_SUITE)
    else:
        logger.info("Run QC on processing stages: {}", processing_stages)
        cast_filter_query = "processing_stage={%s}" % processing_stages
        run_type = cast_filter_query

    # Create warning if rebuild
    if "8_binAvg,8_rbr_processed,9_qc_auto,10_qc_pi" in run_type:
        logger.warning("Full CTD QC rebuild is started on {}", api_root)

    # Retrieve casts to qc
    url = f"{api_root}/ctd/views/file/cast?{cast_filter_query}&limit=-1&fields={','.join(variables.CTD_CAST_VARIABLES)}"
    logger.info("Retrieve: {}", url)
    df_casts = get_hakai_data(url)
    if df_casts.empty:
        logger.info("No Drops needs to be QC")
        return {
            "query": url,
            "message": "No Drops needs to be QC",
            "hakai_ids": [],
        }

    # Split cast list to qc into chunks and run qc tests on each chunks.
    logger.info("QC {} drops", len(df_casts))
    gen_pbar = tqdm(
        total=len(df_casts),
        desc="Profiles to qc",
        unit="profiles",
        colour="GREEN",
        dynamic_ncols=True,
        ncols=100,
    )
    with logging_redirect_tqdm():
        for chunk in (df_casts.iloc[i : i + chunksize] for i in range(0, len(df_casts), chunksize)):
            # Retrieve cast data for this chunk
            query = "%s/ctd/views/file/cast/data?hakai_id={%s}&limit=-1&fields=%s" % (
                api_root,
                ",".join(chunk["hakai_id"].values),
                ",".join(variables.CTD_CAST_DATA_VARIABLES),
            )
            metadata_query = "%s/ctd/views/file/cast?hakai_id={%s}&limit=-1" % (
                api_root,
                ",".join(chunk["hakai_id"].values),
            )
            manual_qc_query = (
                "%s/eims/views/output/ctd_qc?hakai_id={%s}&limit=-1&fields=%s"
                % (
                    api_root,
                    ",".join(chunk["hakai_id"].values),
                    ",".join(manual_qc_variables),
                )
            )

            logger.debug("Run query: {}", query)
            df_qced = get_hakai_data(query)
            metadata = get_hakai_data(metadata_query)
            manual_qc = get_hakai_data(manual_qc_query)

            original_variables = df_qced.columns
            if df_qced is None:
                logger.error(
                    "Failed to retrieve profile data for the hakai_ids: {}",
                    chunk["hakai_id"],
                )
                continue

            # Generate derived variables and convert time
            df_qced = _derived_ocean_variables(df_qced)
            df_qced = _convert_time_to_datetime(df_qced)

            # Include manual_qc
            manual_qc = (
                manual_qc.set_index("hakai_id").replace(hakai_to_qartod_flag).fillna(2)
            )
            manual_qc.columns = [
                col.replace("_flag", "_manual_qc_flag") for col in manual_qc.columns
            ]
            df_qced = df_qced.merge(manual_qc, on="hakai_id", how="left")

            # Run QC Process
            logger.debug("Run QC Process")
            df_qced = run_qc_profiles(df_qced, metadata)
            if sentry_minimum_date:
                sentry_minimum_date = pd.to_datetime(
                    sentry_minimum_date, utc=True, format="ISO8601"
                )
                sentry_warnings.run_sentry_warnings(df_qced, chunk, sentry_minimum_date)

            # Convert QARTOD to string temporarily
            qartod_columns = df_qced.filter(regex="_flag_level_1").columns
            df_qced[qartod_columns] = df_qced[qartod_columns].astype(str)
            df_qced = df_qced.replace({"": None})

            # Update qced casts processing_stage
            chunk["processing_stage"] = chunk["processing_stage"].replace(
                {"8_binAvg": "9_qc_auto", "8_rbr_processed": "9_qc_auto"}
            )
            chunk["process_error"] = chunk["process_error"].fillna("")

            # Upload to server
            if upload_flag:
                # Filter out extra variables generated during qc
                df_upload = df_qced[original_variables]
                logger.info("Upload results to {}", api_root)
                for _, row in tqdm(
                    chunk.iterrows(),
                    desc="Upload to server",
                    unit="cast",
                    total=len(chunk),
                ):
                    post_hakai_data(
                        f"{api_root}/ctd/process/flags/json/{row['ctd_cast_pk']}",
                        post=_generate_process_flags_json(row, df_upload),
                    )
            else:
                logger.info("Do not upload results to {}", api_root)

            gen_pbar.update(n=len(chunk))
            logger.info("Processed: {}/{}", chunk["hakai_id"].values, len(df_casts))

    if "8_binAvg,8_rbr_processed,9_qc_auto,10_qc_pi" in run_type:
        logger.warning("Full CTD QC rebuild is completed on {}", api_root)
    sentry_sdk.flush()

    return {
        "query": url,
        "message": "Qc Process Completed",
        "hakai_ids": df_casts["hakai_id"].tolist(),
    }


def _get_hakai_flag_columns(
    df,
    variable,
    flag_regex,
):
    """
    Generate the different Level1 and Level2 flag columns by
    grouping the different tests results.
    """

    def __generate_level2_flag(row: pd.Series):
        """
        row contains original flag values (1, 2, 3, 4, 9, or NaN).
        Returns:
          pd.NA  – any flag is truly null (test was never run)
          "AV"   – no truly null flags and none are SUSPECT(3) or FAIL(4)
          string – formatted description for any SUSPECT/FAIL flags present
        """
        non_good = row[row.isin([3, 4])]
        if non_good.empty:
            return pd.NA if row.isna().any() else "AV"
        return "; ".join(
            sorted(
                [
                    f"{hakai_tests.qartod_to_hakai_flag[int(v)]}: {k}"
                    for k, v in non_good.items()
                ],
                reverse=True,
            )
        )

    # Retrieve each flags column associated to a variable
    df_subset_flag = df.filter(regex=flag_regex).replace({9: None, 2: None})
    ignore_records = (df_subset_flag.notna().any(axis=1)) & (df[variable].notna())
    df_subset = df_subset_flag.loc[ignore_records]

    if df_subset.empty:
        return df

    if f"{variable}_flag" in df_subset:
        raise RuntimeError(
            "Variable grouped flag considered in flag columns to compare"
        )
    if f"{variable}_flag_level_1" in df_subset:
        raise RuntimeError(
            "Variable flag level 1 considered in flag columns to compare"
        )

    # Generete Level 1 Aggregated flag columns
    logger.debug("Get Aggregated QARTOD Level 1 Flags")
    df.loc[df_subset.index, variable + "_flag_level_1"] = (
        df_subset.astype(QARTOD_DTYPE).max(axis=1).astype(int)
    )
    logger.debug("Get Aggregated Hakai Flags")
    # Generate Level 2 Flag Description using original flag values so the helper
    # can distinguish truly-null (test never ran) from GOOD/NOT_EVALUATED flags.
    df.loc[df_subset.index, variable + "_flag"] = (
        df.filter(regex=flag_regex).loc[df_subset.index]
        .astype("float64")
        .apply(
            lambda x: __generate_level2_flag(x),
            axis=1,
        )
    )
    return df


if __name__ == "__main__":
    try:
        main_cli()
    except Exception as e:
        sentry_sdk.capture_exception(e)
        sentry_sdk.flush()
    finally:
        sentry_sdk.flush()
    sys.exit(0)
