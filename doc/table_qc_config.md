# Tests Configuration

The tables below present the standard parameters used by the Hakai Institute to QC their CTD profile data. They
reflect the configuration files shipped with the package:
[`hakai_ctd_profile_tests_config.json`](../hakai_ctd_qc/config/hakai_ctd_profile_tests_config.json) and
[`hakai_ctd_profile_qartod_test_config.json`](../hakai_ctd_qc/config/hakai_ctd_profile_qartod_test_config.json).

## Hakai Tests

| Variable    | Test                              | Parameters                                                                                                                                                                                                                              |
|:------------|:----------------------------------|:----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| hakai_tests | bad_value_test                    | {**variables**: all QCed variables<br>**flag_mapping**: {MISSING: ['.isna'], FAIL: [-9.99e-29]}}                                                                                                                                         |
| hakai_tests | bottom_hit_detection              | {**variables**: 'sigma0_qartod_density_inversion_test'<br>**profile_direction_variable**: 'direction_flag'}                                                                                                                              |
| hakai_tests | do_cap_test                       | {**variable**: ['dissolved_oxygen_ml_l'<br>**rinko_do_ml_l']<br>**bin_size**: 1<br>**suspect_threshold**: 0.2<br>**fail_threshold**: 0.5<br>**ratio_above_threshold**: 0.5<br>**minimum_bins_per_profile**: 30}                          |
| hakai_tests | par_shadow_test                   | {**variable**: 'par'<br>**min_par_for_shadow_detection**: 5}                                                                                                                                                                            |
| hakai_tests | depth_range_test                  | {**suspect_exceedance_percentage**: 1.1<br>**fail_exceedance_percentage**: 1.25<br>**suspect_exceedance_range**: 30<br>**fail_exceedance_range**: 50}                                                                                    |
| hakai_tests | query_based_flag                  | See [Query Based Flags](#query-based-flags) below                                                                                                                                                                                        |
| hakai_tests | apply_flag_from_process_log       | See [Processing Log Flags](#processing-log-flags) below                                                                                                                                                                                  |
| hakai_tests | grey_list                         | [`HakaiProfileDatasetGreyList.csv`](../hakai_ctd_qc/HakaiProfileDatasetGreyList.csv)                                                                                                                                                      |

`bad_value_test` is applied to: `rinko_do_ml_l`, `sigma0`, `conductivity`, `flc`, `salinity`, `turbidity`, `depth`,
`par`, `dissolved_oxygen_percent`, `dissolved_oxygen_ml_l`, `temperature`, `c_star_at`, `pressure`.

### Query Based Flags

| Query                                                                        | Flag columns                                                                                              | Flag value |
|:-----------------------------------------------------------------------------|:----------------------------------------------------------------------------------------------------------|:-----------|
| `organization == 'NATURE TRUST' & sensors_submerged=='Mid' & par.notna()`     | par_hakai_sensor_mid_submerged_test                                                                       | 4          |
| `organization == 'NATURE TRUST' & sensors_submerged=='Bottom' & par.notna()`  | par_hakai_sensor_bottom_submerged_test                                                                    | 4          |
| `organization == 'NATURE TRUST' & sensors_submerged=='Bottom' & dissolved_oxygen_ml_l.notna()` | dissolved_oxygen_percent_hakai_sensor_bottom_submerged_test<br>dissolved_oxygen_ml_l_hakai_sensor_bottom_submerged_test | 4          |

### Processing Log Flags

| `process_log` warning                                                                               | Flag columns                                                                                                                                                        | Flag value |
|:-----------------------------------------------------------------------------------------------------|:----------------------------------------------------------------------------------------------------------------------------------------------------------------------|:-----------|
| `Slower Oxygen Sensor RBR CODAstandard are not recommended for profiling applications` (non-`Static`) | dissolved_oxygen_ml_l_hakai_slow_oxygen_sensor_test                                                                                                                 | 3          |
| `NO SOAK DETECTED, SUSPICIOUS DATA QUALITY`                                                           | dissolved_oxygen_ml_l_hakai_no_soak_test<br>temperature_hakai_no_soak_test<br>conductivity_hakai_no_soak_test<br>salinity_hakai_no_soak_test                         | 3          |
| `Static Measurement is considered SUSPICIOUS due to the lowered thredholds`                           | hakai_short_static_deployment_test                                                                                                                                  | 3          |

### Flag Aggregation

| Variable                 | Additional flag columns considered                                                     |
|:-------------------------|:-----------------------------------------------------------------------------------------|
| default (all variables)  | bottom_hit_test<br>depth_in_station_range_test<br>pressure_qartod_gross_range_test<br>depth_qartod_gross_range_test<br>hakai_short_static_deployment_test |
| temperature              | sigma0_qartod_density_inversion_test                                                     |
| salinity                 | sigma0_qartod_density_inversion_test                                                     |
| conductivity             | sigma0_qartod_density_inversion_test                                                     |
| dissolved_oxygen_ml_l    | dissolved_oxygen_ml_l_hakai_do_cap_test                                                  |
| dissolved_oxygen_percent | dissolved_oxygen_ml_l_hakai_do_cap_test<br>dissolved_oxygen_ml_l_hakai_no_soak_test      |
| rinko_ml_l               | rinko_ml_l_hakai_do_cap_test                                                             |

Each variable also considers its own `{variable}_qartod_*`, `{variable}_hakai_*` and `{variable}_manual_qc_flag` columns.

## QARTOD Tests

| Variable                 | Test                   | Parameters                                                                                                                                |
|:-------------------------|:-----------------------|:------------------------------------------------------------------------------------------------------------------------------------------|
| pressure                 | gross_range_test       | {**suspect_span**: [0, 12000]<br>**fail_span**: [0, 12000]<br>**maximum_suspect_depth_ratio**: 1.05<br>**maximum_fail_depth_ratio**: 1.1} |
| depth                    | gross_range_test       | {**suspect_span**: [0, 12000]<br>**fail_span**: [0, 12000]<br>**maximum_suspect_depth_ratio**: 1.05<br>**maximum_fail_depth_ratio**: 1.1} |
| dissolved_oxygen_ml_l    | attenuated_signal_test | {**suspect_threshold**: 0.1<br>**fail_threshold**: 0.01<br>**check_type**: 'range'}                                                       |
| dissolved_oxygen_ml_l    | gross_range_test       | {**fail_span**: [0, 20]<br>**suspect_span**: [1, 15]}                                                                                     |
| dissolved_oxygen_ml_l    | rate_of_change_test    | {**threshold**: 3}                                                                                                                        |
| dissolved_oxygen_percent | attenuated_signal_test | {**suspect_threshold**: 0.1<br>**fail_threshold**: 0.01<br>**check_type**: 'range'}                                                       |
| dissolved_oxygen_percent | gross_range_test       | {**fail_span**: [-1, 200]<br>**suspect_span**: [0, 170]}                                                                                  |
| dissolved_oxygen_percent | rate_of_change_test    | {**threshold**: 30}                                                                                                                       |
| rinko_do_ml_l            | attenuated_signal_test | {**suspect_threshold**: 0.1<br>**fail_threshold**: 0.01<br>**check_type**: 'range'}                                                       |
| rinko_do_ml_l            | gross_range_test       | {**fail_span**: [0, 20]<br>**suspect_span**: [1, 15]}                                                                                     |
| rinko_do_ml_l            | rate_of_change_test    | {**threshold**: 3}                                                                                                                        |
| turbidity                | attenuated_signal_test | {**suspect_threshold**: 0.01<br>**fail_threshold**: 0.001<br>**check_type**: 'range'}                                                     |
| turbidity                | gross_range_test       | {**fail_span**: [-0.1, 10000]<br>**suspect_span**: [0, 1000]}                                                                             |
| c_star_at                | attenuated_signal_test | {**suspect_threshold**: 0.002<br>**fail_threshold**: 0.0001<br>**check_type**: 'range'}                                                   |
| par                      | attenuated_signal_test | {**suspect_threshold**: 0.05<br>**fail_threshold**: 0.02<br>**check_type**: 'std'<br>**min_obs**: 5}                                      |
| par                      | gross_range_test       | {**fail_span**: [-2, 100000]<br>**suspect_span**: [-1, 50000]}                                                                            |
| salinity                 | gross_range_test       | {**fail_span**: [0, 45]<br>**suspect_span**: [2, 42]}                                                                                     |
| salinity                 | rate_of_change_test    | {**threshold**: 5}                                                                                                                        |
| temperature              | gross_range_test       | {**fail_span**: [-2, 100]<br>**suspect_span**: [-2, 40]}                                                                                  |
| temperature              | rate_of_change_test    | {**threshold**: 5}                                                                                                                        |
| conductivity             | gross_range_test       | {**fail_span**: [-0.1, 100]<br>**suspect_span**: [0, 100]}                                                                                |
| sigma0                   | density_inversion_test | {**suspect_threshold**: -0.005<br>**fail_threshold**: -0.03}                                                                              |
| flc                      | gross_range_test       | {**fail_span**: [-0.5, 150]<br>**suspect_span**: [-0.1, 80]}                                                                              |

The attenuated signal test is dropped when running the QARTOD tests on static measurements (`direction_flag == 's'`).
