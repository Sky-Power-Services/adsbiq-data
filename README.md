# ADSBiq history — daily ADS-B aircraft data

> **Daily files are back.** Every day from 2026-10-12 on has been filled in, and
> a new file is published each night. There is no file for 2026-10-11.
> Privacy-restricted aircraft are removed from every file, old and new.

Free, open daily snapshots of aircraft seen by the [ADSBiq](https://adsbiq.com)
feeder network with privacy-restricted aircraft removed. One
[release](../../releases) per UTC **month** holds one Parquet file per published day.

## What's in each release
Each monthly release (tag `YYYY-MM`) groups files by UTC day.

| Asset | Description |
|---|---|
| `aircraft_diffs_<date>.parquet` | That day's ADS-B aircraft state, as append-only **diffs** (zstd Parquet) |

Per-day **row counts and SHA-256 checksums** are listed in the release notes.
Download a specific day at
`.../releases/download/<YYYY-MM>/aircraft_diffs_<date>.parquet`.

## Data model — append-only diffs
Rows are time-ordered state changes, not full snapshots every tick (keeps files
small):
- `is_snapshot = true` → a **full** row: every known field for that aircraft at that moment.
- `is_snapshot = false` → a **sparse diff**: only the fields that *changed* since the prior row are populated; everything else is null. Carry forward the last value per `hex`.
- `is_removed = true` → the aircraft dropped off coverage.

To reconstruct full state at any time, forward-fill per `hex` ordered by `ts`.

## Resolution — adaptive trace thinning
Rows are **adaptively thinned** (trace style), not raw 1 Hz. A point is
kept when the aircraft *does something* — a heading change ≥ 5°, an altitude change
≥ 80 ft, or a state change (squawk/callsign/snapshot/removal) — plus a **30 s
heartbeat** so straight cruise still has a point at least every 30 s. The result:
turns and climbs keep full detail, while redundant cruise points are dropped
(~10× smaller files). The exact thresholds are those listed above.

Files are sorted by `(hex, ts)`. `lat` and `lon` are degrees. `alt_baro`,
`alt_geom`, `gs`, `baro_rate`, and `geom_rate` are integers.

### Key columns
`ts` (UTC timestamp), `date`, `is_snapshot`, `is_removed`, `hex` (ICAO 24-bit),
`src`, `flight`, `lat`, `lon`, `alt_baro`, `alt_geom`, `gs`, `track`, `squawk`,
`type`, `category`, `r` (registration), and quality indicators such as
`nic`, `nac_p`, and `sil`. See the Parquet schema for the complete list.

Files from the restart omit all `route_*` fields (including `route_origin`
and `route_dest`) and `dbFlags`. `rssi` and `messages` retain their existing
types. The existing omissions include `ias`, `tas`, `mach`, `roll`,
`mag_heading`, `true_heading`, `track_rate`, `oat`, `tat`, `ws`, `wd`,
`nav_altitude_mcp`, `nav_altitude_fms`, `nav_qnh`, and `nav_modes`.

## Loading
```python
import duckdb
# read a specific day straight from GitHub (no download needed)
duckdb.sql("SELECT hex, ts, lat, lon, alt_baro FROM read_parquet('https://github.com/Sky-Power-Services/adsbiq-data/releases/download/2026-06/aircraft_diffs_2026-06-27.parquet') WHERE is_snapshot LIMIT 10")
```
```python
import pandas as pd
df = pd.read_parquet("aircraft_diffs_2026-06-27.parquet")
```

## License
Open Database License (**ODbL-1.0**). Attribution: "ADSBiq feeder network".

## Citation

A bounded, immutable Caribbean sample is archived on Zenodo with a permanent
DOI: [10.5281/zenodo.22062551](https://doi.org/10.5281/zenodo.22062551).
Use that DOI when citing the sample in research, teaching materials, or derived
work. The GitHub releases contain the daily files.

## Machine-readable Data Package

[`datapackage.json`](datapackage.json) describes the small repository sample using the Frictionless Data Package convention. Production daily files remain release assets so the descriptor stays stable and lightweight.
## Community metadata

The Data Package includes an optional link for contributing receiver data.
