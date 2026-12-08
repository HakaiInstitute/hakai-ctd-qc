# Tests applied

We present here a brief summary of the different tests applied. For a more accurate description of the tests and
thresholds used, please review the [**Hakai Institute Profile QC Tests List**](table_qc_config.md).

## Order of application

The tests are applied in the following order by `run_qc_profiles`:

1. [Bad Value Test](#bad-value-test) (bad values are then replaced by `NaN`)
1. [IOOS QC QARTOD tests](#ioos-qc-qartod-tests)
1. [Dissolved Oxygen Cap test](#dissolved-oxygen-cap-test)
1. [Bottom Hit Detection](#bottom-hit-detection)
1. [PAR Boat Shadow Detection](#par-boat-shadow-detection)
1. [Station Maximum Depth Test](#station-maximum-depth-test)
1. [Query Based Flags](#query-based-flags)
1. [Processing Log Flags](#processing-log-flags)
1. [Flag aggregation](#flag-aggregation) into the level 1 and level 2 flag columns
1. [Grey List](#grey-list), which overwrites the aggregated flags
1. Re-application of the bad value flags on the level 1 flag columns

## Bad Value Test

Hakai's database ingested some Seabird flag values (`-9.99E-29`) which need to be recognized and removed.
For each of the QCed variables, this test flags:

* missing values (`NaN`) as **MISSING**
* `-9.99E-29` as **FAIL**

The matching records are then replaced by `NaN` so the downstream tests ignore them.

## Station Maximum Depth Test

If the profile is associated to a [Hakai Station](https://hakai.maps.arcgis.com/apps/webappviewer/index.html?id=38e1b1da8d16466bbe5d7c7a713d2678),
the maximum depth of each profile is compared to the station depth. The whole profile is flagged if the maximum depth
exceeds **both** a percentage *and* an absolute range above the station depth:

* **SUSPECT** if max depth > 110% of the station depth **and** > station depth + 30 m
* **FAIL** if max depth > 125% of the station depth **and** > station depth + 50 m
* **UNKNOWN** if the station depth is unknown

> **Note:** the QARTOD `location_test` (position within a given distance of the station, unknown latitude/longitude)
> is not configured in this package. The `location_flag`/`location_flag_level_1` columns referenced by the Sentry
> warnings are produced upstream by the Hakai processing pipeline, not here.

## IOOS QC QARTOD tests

The following section applies a series of general tests developed and available
within the [ioos_qc tool](https://github.com/ioos/ioos_qc). You can find a each tests available and its input parameters [here](https://ioos.github.io/ioos_qc/api/ioos_qc.html#submodules).
We present here the different QARTOD tests described in the [Temperature and Salinity QARTOD Manual](https://cdn.ioos.noaa.gov/media/2017/12/qartod_temperature_salinity_manual.pdf)
, the [Dissolved Oxygen QARTOD Manual](https://repository.oceanbestpractices.org/handle/11329/270) and their implementation as of now:

1. **Required Tests**
    1. Timing/Gap Test *[Not available]*
        * Unavailable
        * Could use instrument measurement time and compare it to start, bottom and end times.
    1. Syntax Test *[Not available]*
        * This is completed by the Hakai Portal.
    1. Location Test *[Not applied]*
        * See the note in the section above.
    1. Gross Range Test
        * Applied for most parameters.
    1. Climatological Test
        * Not Applied
        * Could be implemented per station, particularly Hakai's primary stations.

1. **Strongly Recommended**
    1. Spike Test *[Not applied]*
        * Was previously applied to the Dissolved Oxygen variables to detect communication issues observed in the past.
        * The spike test implemented within IOOS_QC gives some debatable results and is presently disabled in the
         configuration. Hakai will potentially suggest an alternative method of spike detection.
    1. Rate of Change Test
        * Applied to the Dissolved Oxygen variables, temperature and salinity.
        * As of now the rate of change test within  IOOS_QC test is using a time rate, ideally it would be better to
        use a rate based on the depth. Hakai will suggest changes to IOOS_QC rate_of_change_test to be compatible with
        the different axis.
    1. Flat Line Test *[Not applied]*

1. **Suggested**
    1. Multi-Variate Test *[Not available]*
    1. Attenuated Signal Test
        * Used to detect if there any real data associated to a PAR, Transmissometer or Turbidity sensor.
        * Also applied to the Dissolved Oxygen variables.
        * Could easily be added to all other parameters.
    1. Neighbor Test *[Not available]*
    1. TS Curve/Space Test *[Not available]*
    1. Density Inversion Test. *[Added to IOOS_qc by Hakai!]*

Profiles (`direction_flag` in `d`/`u`) are evaluated profile by profile and cast direction by cast direction.
Static measurements (`direction_flag == 's'`) are evaluated per `hakai_id` and `measurement_dt`, and the
attenuated signal test is dropped since it isn't compatible with a single static measurement.

## Hakai Specific Tests

### Dissolved Oxygen Cap test

Occasionally, Hakai's field technician omit to remove the protective cap over the JFE Rinko
dissolved oxygen sensors units, which then make the associated data unusable. In such case, the oxygen value recorded is
obviously bad and need to be flagged.  Generally, the dissolved oxygen signal recorded by the sensor present a slow
negative trend over time during the deployment which is depth independent.
To detect this issue, we compare both the up and down cast associated with a
profile and compute the difference in dissolved oxygen concentration recorded by each profile for a same pressure.

If the dissolved oxygen concentration difference between the up and down cast exceed for more than 50% of the
profile:

* &Delta;DO > 0.2 mL/L: flag as **SUSPECT**
* &Delta;DO > 0.5 mL/L: flag as **FAIL**

The profile is flagged **UNKNOWN** if fewer than 30 bins have values for both the up and the down cast, and
**MISSING** if the variable is absent or empty.

### Bottom Hit Detection

We use the density inversion flag to detect if an instrument hit bottom. This density inversion is likely caused by
the contact of sediments with the instrument which lowered the conductivity measured by the instrument at the same
occasion the derived conductivity.

To be considered a bottom hit, the lowest pressure bin collected needs to be flagged with a density inversion.
If it's the case this bin and any other consecutive bins flagged above are flagged as **FAIL**.

This flag applies to all the variables QCed.

### PAR Boat Shadow Detection

Photosynthetically Active Radiation data is highly sensitive to the position the instrument is deployed compared to the sun.
If deployed along the opposite side of the ship to the sun. The boat shadow will highly affect the measurement for the
first meters near the surface. This will be represented in a PAR profile by a sudden increase in PAR values once the
instrument gets away from the ship shadow. To detect this issue, we analyse the PAR profile from the bottom going to
the surface and flag any data which is lower than the maximum value recorded up until this depth in the vertical profile.

In normal conditions, we should expect PAR to follow an exponential decay with depth, going from the bottom to the surface
this mean that a PAR profile should always be increasing as it goes closer to the surface.
To ignore any noise effected related to lower value, we set minimum value from which the algorithm is applied.

### Query Based Flags

A configurable list of [pandas queries](https://pandas.pydata.org/docs/reference/api/pandas.DataFrame.query.html) is
run against the data and the matching records get the associated flag. This is used to flag data collected by a
partner organization under a known deployment issue:

* Nature Trust drops with the sensors submerged at `Mid`: PAR flagged as **FAIL**
* Nature Trust drops with the sensors submerged at `Bottom`: PAR and dissolved oxygen flagged as **FAIL**

### Processing Log Flags

Warnings emitted by the upstream processing tool and stored in the cast `process_log` are converted into flags:

* `Slower Oxygen Sensor RBR CODAstandard are not recommended for profiling applications`: dissolved oxygen flagged as
  **SUSPECT** on any non-static cast
* `NO SOAK DETECTED, SUSPICIOUS DATA QUALITY`: dissolved oxygen, temperature, conductivity and salinity flagged as
  **SUSPECT**
* `Static Measurement is considered SUSPICIOUS due to the lowered thredholds`: the whole drop flagged as **SUSPECT**

### Grey List

The [grey list](../hakai_ctd_qc/HakaiProfileDatasetGreyList.csv) is a manually maintained list of known bad data which
is applied **after** the flag aggregation and overwrites the aggregated flags. Each entry defines a time range, a
device model and serial number, and optionally a list of `hakai_id`s and an extra query; the listed variables are
flagged with the given flag value and the comment and reviewer name are appended to the level 2 flag description.

## Flag aggregation

Each test writes its own flag column. For every QCed variable, the individual test results are then aggregated into:

* `{variable}_flag_level_1`: the most severe QARTOD flag over all the tests considered for that variable, following
  the `MISSING(9) < NOT_EVALUATED(2) < GOOD(1) < SUSPECT(3) < FAIL(4)` precedence
* `{variable}_flag`: a human readable description listing each SUSPECT/FAIL test
  (e.g. `SVD: sigma0_qartod_density_inversion_test`), or `AV` if no test failed

The tests considered for a variable are its own `*_qartod_*`, `*_hakai_*` and `*_manual_qc_flag` columns, plus a
configurable list of shared tests (bottom hit, station depth range, pressure and depth gross range, short static
deployment) and per-variable additions such as the density inversion test for temperature, salinity and conductivity.
