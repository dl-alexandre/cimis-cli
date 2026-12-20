# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

## [0.2.0] - 2026-12-20

- Preserve daily rainfall, measured zeros, quality flags and sources in
  `.rain.json` files beside existing weather chunks. Keep these files together
  when copying a dataset. Use `ingest --refresh-precip` to backfill older data.
- Use CDEC as an optional fallback for missing CIMIS rain, enabled by default
  for Smith River station 263. Queries, exports and irrigation reports show the source.
- Share provider clients with Agweather through agweather-go v0.1.0.
- Enable SQLite in packaged binaries so database commands work after installation.

## [0.0.8] - 2026-03-16

### Added
- GoReleaser configuration with automated releases
- Scoop bucket distribution support
- Homebrew tap distribution support

### Fixed
- CI workflow for dependency checkout
- Added CI_PAT for private repo access
