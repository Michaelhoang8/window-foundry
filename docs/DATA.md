# ECCC observation provenance

**Data Source: Environment and Climate Change Canada**

The input is [ECCC MSC GeoMet climate-hourly](https://api.weather.gc.ca/collections/climate-hourly?f=json), station **CALGARY INT'L CS**, climate identifier **3031094**, station ID **27211**. The [manifest](../sources/eccc/manifest.json) records time, query URLs, page offsets, compressed/original response hashes, row counts, and exact metadata/licence files.

Selection is `CLIMATE_IDENTIFIER=3031094&UTC_YEAR=2024`, sorted by UTC_DATE, in pages of 1,000. Nine pages hold 8,777 distinct IDs and hourly UTC timestamps. All UTC components agree and every row is in `[2024-01-01T00:00:00Z, 2025-01-01T00:00:00Z)`. Repeated IDs/hours, unsorted records and page-count disagreement are rejected. There is no demonstrated API snapshot token: frozen acquisition is reproducible but not a guaranteed atomic publisher snapshot across requests.

2024 has 8,784 expected hourly slots. These seven are absent and never zero-filled:

| Missing UTC date | Hours |
| --- | --- |
| 2024-02-21 | 19:00, 20:00, 21:00, 22:00 |
| 2024-09-27 | 04:00 |
| 2024-10-30 | 03:00 |
| 2024-12-28 | 14:00 |

## Time-field interpretation

The retained [schema](../sources/eccc/schema.json) marks **LOCAL_DATE** as its primary instant. Generic `datetime` filtering must not be assumed to select UTC. UTC_DATE strings omit an offset and have no explicit timezone annotation in that schema. This project interprets the explicitly named UTC field as UTC and validates its components; it does not apply Calgary daylight-saving rules to LOCAL_DATE.

A July example is UTC_DATE `2024-07-01T00:00:00` and LOCAL_DATE `2024-06-30 17:00:00`. ECCC's [historical technical documentation](https://climate.meteo.gc.ca/doc/Technical_Documentation.pdf) describes local standard time for hourly records. Station metadata unexpectedly says `TIMEZONE: CST`; that publisher value remains unchanged and visible. Neither that string nor geographic intuition overrides the explicit UTC-field selection.

Original properties and flags are retained. TEMP lexemes are parsed as Decimal before float normalization, so long fractional tails cannot round into valid tenths. Canonical feature hashes bind the normalized JSON feature; original HTTP-body hashes preserve exact publisher bytes. All temperatures in this snapshot are present and all TEMP_FLAG values are null. Separate null/flag tests are authored fixtures.

## Authored arrivals

The source provides observation time, not measured delivery latency. Selected readings are assigned 8- or 18-hour delays; stress adds duplicate observations and three malformed wire fixtures. A stable SHA-256 function assigns partitions. Exported delivery sequence, authored arrival time, partition, wire hash and labels make the perturbation explicit. Actual broker receipt order can vary across retries, so late counts are verified against retained receipt order rather than assumed identical across runs.

The weekly chart plots source readings; missing hours break the path. The annual brush samples every sixth available observation, not six-hour averages. Decision colors describe processing, not weather quality.

## Terms and reacquisition

The [ECCC Data Services End-use Licence](https://eccc-msc.github.io/open-data/licence/readme_en/) is captured verbatim in [licence.html](../sources/eccc/licence.html). Its heading says 2.1.1, August 2026; a body paragraph says 2.1. Both are preserved. No government endorsement or logo use is implied.

`python scripts/acquire.py --help` describes acquisition into a new directory; existing snapshots are not overwritten. A changed manifest requires a new study identity. No network access is needed to verify the committed snapshot.

## Hospital reports

`wet/reports.json` is cut from [COVID-19_hospitalizations.csv](https://github.com/KITmetricslab/hospitalization-nowcast-hub/tree/main/data-truth/COVID-19), kept by the hospitalization nowcast hub at the Karlsruhe Institute of Technology. They built it from the daily archive the [Robert Koch Institute](https://github.com/robert-koch-institut/COVID-19-Hospitalisierungen_in_Deutschland) publishes under CC BY 4.0. It covers all of Germany and all ages, 6 April 2021 to 20 December 2024. Each row is a day, followed by how many people were added to it on each later day, for nine weeks. Corrections downward are kept as they are.
