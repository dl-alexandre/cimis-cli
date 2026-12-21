# CIMIS CLI Tool

[![Go Report Card](https://goreportcard.com/badge/github.com/dl-alexandre/cimis-cli)](https://goreportcard.com/report/github.com/dl-alexandre/cimis-cli)

A command-line tool for fetching, storing, and querying California Irrigation Management Information System (CIMIS) weather data.

Built on top of the [cimis-tsdb](https://github.com/dl-alexandre/cimis-tsdb) high-performance time-series storage library.

See the [shared Go weather library](https://github.com/dl-alexandre/agweather-go) for station catalogs, provider clients and multi-source daily observations.

## Features

- **Fetch Data**: Download weather data from CIMIS API with streaming and retry support
- **Local Storage**: Store data in optimized compressed format for fast offline access
- **Query**: Fast queries with optional caching and performance metrics
- **Batch Operations**: Process multiple stations in parallel with worker pools
- **Monitoring**: Built-in performance profiling and cache statistics
- **Weather Exports**: Export locally stored daily weather records to CSV or JSON
- **Irrigation Reports**: Summarize crop ET and net irrigation need for a date range
- **Scheduled Exports**: Save reusable export definitions for an external scheduler

## Installation

On macOS or Linux, install the prebuilt CLI with Homebrew.

```sh
brew install dl-alexandre/tap/cimis
cimis version
```

Windows binaries are available in the [release downloads](https://github.com/dl-alexandre/cimis-cli/releases).
The release binaries include SQLite support. Building from source requires
Go 1.26 or later, a C compiler, and access to the private `cimis-tsdb` module.

```sh
git clone https://github.com/dl-alexandre/cimis-cli
cd cimis-cli
GOPRIVATE=github.com/dl-alexandre/cimis-tsdb make build
```

See [CONTRIBUTING.md](docs/CONTRIBUTING.md) for build instructions.

## Setup

1. Get a CIMIS API key from [CIMIS Web Services](https://cimis.water.ca.gov/Default.aspx)

2. Set your API key:
   ```bash
   export CIMIS_APP_KEY=your-api-key-here
   ```

3. Initialize the database:
   ```bash
   ./build/cimis init
   ```

## Usage

### Basic Commands

```bash
# Show version
cimis version

# Fetch recent data for a station (doesn't store)
cimis fetch -station 2 -days 30

# Fetch and store data for a year
cimis ingest -station 2 -year 2023

# Query stored data
cimis query -station 2 -start 2023-06-01 -end 2023-06-30

# Show database statistics
cimis stats

# Verify chunk integrity
cimis verify
```

### Daily precipitation and CDEC fallback

Use the CIMIS API key from setup for ingestion. On Smith River station 263,
the CLI automatically checks [Dr Fine Bridge 2 (DR2)](https://cdec.water.ca.gov/dynamicapp/staMeta?station_id=DR2)
for differences and gaps in daily precipitation. CDEC needs no additional key. Other CIMIS
stations use CIMIS alone unless you select a nearby gauge.

```bash
# New station-year
cimis ingest --station 263 --year 2026

# Backfill or refresh rain for an existing daily chunk
cimis ingest --station 263 --year 2026 --refresh-precip

# Inspect the saved observations offline
cimis export --stations 263 --start 2026-12-13 --end 2026-12-19 --format json
```

- Use `--cdec-station off` to disable fallback or `--cdec-station DR2` to
  choose a CDEC station with hourly cumulative RAINTIP sensor 16. The option
  applies to `ingest`, `ingest-opt`, and `fetch-streaming`. An explicit gauge
  requires one CIMIS station per invocation.
- Every CIMIS daily row keeps its usable precipitation, including zero.
  Missing, invalid or incomplete amounts (including [QC codes](https://cimis.water.ca.gov/docs/CurrentFlags.pdf)
  I, M, S, N and H) qualify for fallback. Other numeric values retain their
  original flags. CDEC fills precipitation only on existing CIMIS dates.
- CDEC rain is the change in inches between consecutive midnights in Pacific
  standard time, converted to millimeters. All 25 hourly readings must be
  present, unflagged and nondecreasing. A reset, gap or service failure
  leaves the amount unknown. A refresh preserves usable values during outages.
- Store each `.rain.json` file alongside its corresponding `.zst` file when
  copying a dataset. Older chunks remain readable with unknown precipitation.
  `--refresh-precip` updates only dates in an existing daily chunk and leaves
  its weather measurements untouched.

Daily queries, CSV/JSON exports and irrigation reports show the selected
rainfall and source. Exports and reports include `precipitation_mm`,
`precipitation_source`, `cimis_precipitation_mm`, `cimis_precipitation_qc`,
`cdec_station`, `cdec_precipitation_qc`, `cdec_precipitation_mm` and `precipitation_anomaly`. Unknown amounts are blank in CSV
and `null` in JSON. Measured rainfall is separate from the effective rainfall
used in irrigation calculations.

#### Screening rainfall

CIMIS remains primary. A configured CDEC station is checked on all stored dates, including days with CIMIS rain. The following local review flags are separate from provider QC.

- `gauge_disagreement` means one station recorded at least 10 mm while the other recorded at most 1 mm. The readings alone cannot determine which station was right.
- When CDEC would fill at least 10 mm, a known station pair also checks the nearby NOAA observer on that date and both neighboring dates. Any valid reading over 1 mm supports retaining the fallback. NOAA is never used as the stored amount.
- `dry_noaa_window` withholds the fallback if all three days are at most 1 mm, counting traces as dry. The raw gauge amount is preserved. `unverified_cdec` keeps the fallback with a warning when evidence is incomplete and there is no wet observation.

Use `ingest --refresh-precip` with the station and year to screen previously stored dates. Year requests stop at the last completed day in Pacific standard time. Refresh does not append dates or modify the compressed weather measurements.

### Advanced Features

#### Streaming Fetch (Production-Ready)

Fetch multiple stations in parallel with detailed metrics:

```bash
# Fetch multiple stations for 2024
cimis fetch-streaming \
  -stations 2,5,10,15 \
  -year 2024 \
  -concurrency 8 \
  -perf

# Fetch station range
cimis fetch-streaming \
  -stations 1-20 \
  -year 2024 \
  -concurrency 10 \
  -retries 3
```

#### Query with Caching

Enable caching for repeated queries:

```bash
cimis query \
  -station 2 \
  -start 2023-01-01 \
  -end 2023-12-31 \
  -cache 100MB \
  -perf
```

Output includes cache statistics:
```
=== Cache Statistics ===
Total Size: 52.3 MB / 100.0 MB (52.3%)
Entries: 12
Hits: 8
Misses: 4
Hit Rate: 66.67%
Evictions: 0
```

#### Optimized Ingestion

This command writes a standalone optimized file and its precipitation companion.
Use `ingest` or `fetch-streaming` for the indexed database used by queries and exports.

```bash
cimis ingest-opt \
  -station 263 \
  -year 2024 \
  -compression 3
```

#### Performance Profiling

Profile CPU and memory usage:

```bash
cimis profile \
  -station 2 \
  -start 2023-01-01 \
  -end 2023-12-31 \
  -cpu-profile cpu.prof \
  -mem-profile mem.prof
```

#### Local Weather Export and Irrigation Report

Export daily records already stored in the local CIMIS database:

```bash
cimis export --stations "2,5" \
  --start 2024-06-01 --end 2024-06-30 \
  --format csv --out exports/june.csv
```

Dates are inclusive. Use `--format json` for JSON output, or omit `--out` to
write to standard output.

Create an irrigation summary from a station's stored daily reference ET. The
crop coefficient is applied to each day's ET; effective rainfall is supplied
as a period total in millimeters:

```bash
cimis irrigation-report --station 2 \
  --start 2024-06-01 --end 2024-06-30 \
  --kc 0.85 --effective-rainfall-mm 4.0 \
  --out reports/field-2-june.json
```

Net irrigation need is `max(total reference ET × crop coefficient − effective
rainfall, 0)`. Reports include daily reference and crop ET values.

#### Saved Export Schedules

Save a recurring export definition locally:

```bash
cimis --data-dir ./data schedule add morning \
  --cron "0 6 * * *" --stations "2,5" --days-back 7 \
  --format csv --out "exports/weather-{date}.csv"
cimis --data-dir ./data schedule list
```

This stores a JSON definition under `data/schedules/`; it does not install a
crontab, launchd job, or other background schedule. To activate it, configure
your scheduler to invoke the one-shot runner at the saved cadence. For cron,
the equivalent command is:

```cron
0 6 * * * cimis --data-dir /path/to/data schedule run morning
```

The default output path is `data/exports/<name>-{date}.csv`. The `{date}` token
is replaced with the UTC run date. `schedule remove <name>` deletes the local
definition.

## Commands Reference

| Command | Description |
|---------|-------------|
| `version` | Show version information |
| `init` | Initialize database directories and metadata |
| `fetch` | Fetch data from CIMIS API (testing only) |
| `fetch-streaming` | Production fetch with streaming and retries |
| `ingest` | Fetch and store data in compressed chunks |
| `ingest-opt` | Optimized batch ingestion |
| `query` | Query stored data with filtering |
| `stats` | Show database statistics |
| `verify` | Verify chunk integrity |
| `profile` | Performance profiling |
| `export` | Export locally stored daily weather data as CSV or JSON |
| `irrigation-report` | Summarize reference ET, crop ET, and estimated net irrigation need |
| `schedule` | Add, list, run, or remove local export definitions |

## Configuration

### Global Flags

- `-data-dir string` - Data directory (default: `./data`)
- `-app-key string` - CIMIS API app key (or `CIMIS_APP_KEY` env var)

### Query Flags

- `-station int` - Station ID (required)
- `-start string` - Start date `YYYY-MM-DD`
- `-end string` - End date `YYYY-MM-DD`
- `-hourly` - Query hourly data (default: daily)
- `-cache string` - Cache size (e.g., `100MB`, `1GB`)
- `-perf` - Show performance metrics

### Fetch Streaming Flags

- `-stations string` - CSV list or range (e.g., `2,5,10` or `1-10`)
- `-year int` - Year to fetch
- `-start string` - Start date `YYYY-MM-DD` (overrides year; `MM/DD/YYYY` also accepted)
- `-end string` - End date `YYYY-MM-DD` (overrides year; `MM/DD/YYYY` also accepted)
- `-concurrency int` - Worker pool size (default: 4)
- `-retries int` - Max retries on failure (default: 3)
- `-perf` - Print detailed metrics
- `-dry-run` - Fetch without storing

## Data Directory Structure

```
data/
├── metadata.sqlite3        # Station info and chunk index
└── stations/
    ├── 002/                # Station 002
    │   ├── 2020_daily.zst  # Compressed daily data
    │   ├── 2021_daily.zst
    │   └── 2020_hourly.zst # Compressed hourly data
    └── 005/                # Station 005
        └── ...
```

## Performance Tips

1. **Use streaming fetch for production**: `fetch-streaming` handles retries and provides detailed metrics
2. **Enable caching for repeated queries**: `-cache 100MB` significantly speeds up re-queries
3. **Batch operations**: Process multiple stations in parallel with `-concurrency`
4. **Compression levels**: Higher compression (3-5) for storage, lower (1) for speed
5. **Verify integrity**: Run `verify` periodically to check for corrupted chunks

## Storage Library

This CLI uses the [cimis-tsdb](https://github.com/dl-alexandre/cimis-tsdb) library for storage.

If you need programmatic access or want to build custom tools, use the library directly:

```go
import "github.com/dl-alexandre/cimis-tsdb/storage"
```

See the [library documentation](https://github.com/dl-alexandre/cimis-tsdb#readme) for API details.

## Examples

### Daily Workflow

```bash
# Fetch today's data for station 2
cimis fetch-streaming -stations 2 -start $(date -v-1d +%Y-%m-%d) -end $(date +%Y-%m-%d)

# Query last 7 days
cimis query -station 2 -start $(date -v-7d +%Y-%m-%d) -end $(date +%Y-%m-%d)
```

### Historical Data Ingestion

```bash
# Fetch all available stations for 2020-2024
for year in {2020..2024}; do
  cimis fetch-streaming \
    -stations 1-100 \
    -year $year \
    -concurrency 20 \
    -retries 5 \
    -perf
done
```

### Data Analysis

```bash
# Export to CSV for analysis
cimis query -station 2 -start 2023-01-01 -end 2023-12-31 > station2_2023.csv
```

## Troubleshooting

**API rate limits**: CIMIS API limits concurrent requests. Reduce `-concurrency` if you see 429 errors.

**Out of memory**: Reduce cache size or batch size for large queries.

**Corrupted chunks**: Run `cimis verify` to identify and remove corrupted files.

## License

MIT

## Links

- [CIMIS Website](https://cimis.water.ca.gov/)
- [CIMIS API Documentation](https://et.water.ca.gov/)
- [cimis-tsdb Library](https://github.com/dl-alexandre/cimis-tsdb)
