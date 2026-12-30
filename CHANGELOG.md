# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [2026.12.0] - 2026-12-30

### Fixed

- Retries with lower resources wait until the memory used by the previous attempt is released, instead of failing one after another right after the start

## [2026.11.3] - 2026-11-24

### Added

- `MapLibreLayer` with a basemap of any MapLibre style for Folium maps, and the `folium` optional dependency group

## [2026.11.2] - 2026-11-07

### Added

- Usage guide for the progress display in `rq_geo_toolkit/rich_utils.md`
- Marking spinners and progress bars that end with an exception as `failed`

## [2026.11.1] - 2026-11-05

### Added

- `ProgressDisplay.skip_step` for counting and showing a step with nothing to do

### Fixed

- Verbose progress in Jupyter stays in the live widget, instead of a separate output for each finished row
- Finished progress bars show real speed based on the whole duration, instead of `?` after a single update
- Empty progress bars are shown as skipped, instead of a full bar with `0%`, `0/0` and `?`

## [2026.11.0] - 2026-11-04

### Added

- `temporary_duckdb_connection` context manager for an isolated DuckDB connection backed by a temporary database file
- `atomic_output_path` context manager for writing files atomically
- `progress_display` context manager and `with_progress_display` decorator for showing the progress of a whole operation in a single live display, including operations from multiple threads and attached child processes
- `StepCounter` with numbered major and minor steps, enabled with `with_progress_display(total_steps=...)`; nested operations continue the numbering of the outer one
- `ProgressDisplay.step_group` for showing minor steps with their own counter under a major step
- Labels of concurrent operations and child processes have different colors
- Warnings are printed through the progress display while it's open, with operation labels and without the source location
- `ProgressDisplay.pooch_progressbar` for showing `pooch` downloads with a file name and a correct final transfer speed

### Changed

- Raised the minimal `rich` version to 12.3.0, required by steps without a total

### Fixed

- Threads started with a copied context open their own progress display instead of reusing the parent's one
- Replaced the global DuckDB connection with a temporary one to support running functions from multiple threads
- Writing compressed and sorted parquet files atomically to support concurrent runs with the same output path
- Crashed worker processes are no longer reported as `MemoryError` and retried with lower limits on Linux and macOS, unless they were killed with `SIGKILL`. On Windows, any crashed worker process is still reported as `MemoryError`

## [2026.10.1] - 2026-10-26

### Fixed

- Changed Python API calls to DuckDB relations after [v2.0 release](https://duckdb.org/docs/2.0/clients/python/migration)

## [2026.10.0] - 2026-10-22

### Fixed

- Added automatic exception raising inside `run_query_with_memory_monitoring` function

## [2026.9.0] - 2026-09-11

### Fixed

- False-positive memory limits in containerized environments by using cgroup-aware memory detection (fixes kraina-ai/quackosm#319)

## [2026.6.0] - 2026-06-16

### Added

- Support for sorting geoparquet with STR algorithm - changed to default

## [2026.4.0] - 2026-04-18

### Fixed

- Added path for missing parquet file metadata while compressing

## [2026.2.1] - 2026-02-08

### Changed

- Simplified duckdb conn kwargs typing

## [2026.2.0] - 2026-02-07

### Added

- Option to provision DuckDB connection with config/extensions and dedicated setup queries

## [2025.9.0] - 2025-09-12

### Added

- Option to disable memory limiting and only limit number of threads for DuckDB queries

## [2025.8.7] - 2025-08-25

### Added

- Dedicated function `run_process_with_memory_monitoring` for running process with memory monitoring

## [2025.8.6] - 2025-08-24

### Fixed

- Added return to the while loop in local duckdb query execution

## [2025.8.5] - 2025-08-20

### Added

- Option to run DuckDB query with resources monitoring for an existing connection

### Changed

- Gradually increase sleep time for short sql operations

## [2025.8.4] - 2025-08-18

### Changed

- Removed unnecessary sleep call
- Reordered `run_duckdb_query_function_with_memory_limit` function arguments and added default values

## [2025.8.3] - 2025-08-11

### Fixed

- Add support for compression level only for `zstd` compression

## [2025.8.2] - 2025-08-11

### Changed

- Default `PARQUET_VERSION` from `v1` to `v2` with option to specify manually

## [2025.8.1] - 2025-08-05

### Fixed

- Added graceful subprocess termination if memory error is raised from the main process

## [2025.8.0] - 2025-08-03

### Fixed

- Added process termination and additional resources checks

## [2025.7.0] - 2025-07-29

### Added

- Automatic threads limiting after DuckDB OOM errors
- Progress reporting callback for sorting features
- `WorkerProcess` class for multiprocessing usage

## [2025.6.1] - 2025-06-16

### Changed

- Removed some dependencies

## [2025.6.0] - 2025-06-15

### Added

- License file for conda package

## [2025.5.1] - 2025-05-15

### Changed

- Simplified and refactored sorting by geometry

## [2025.5.0] - 2025-05-03

## [2025.4.4] - 2025-04-13

### Fixed

- Sorting geocoding results by importance after download from Nominatim

## [2025.4.3] - 2025-04-10

### Added

- Option to compress DuckDB SQL query instead of existing parquet file

## [2025.4.2] - 2025-04-10

### Added

- Option to keep input after sorting with dedicated `remove_input_file` parameter

### Changed

- Modified sorted parquet writing by manipulating loaded tables in memory instead of writing by chunk

## [2025.4.1] - 2025-04-06

### Added

- Option to pass parquet compression with level and number of rows per row group

## [2025.4.0] - 2025-04-04

### Added

- GeoParquet file sorting
- GeoParquet file compression
- Geocoder logic
- Rich utility constants
- Georelated constants
- DuckDB initialization function

[unreleased]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2026.12.0...HEAD
[2026.12.0]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2026.11.3...2026.12.0
[2026.11.3]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2026.11.2...2026.11.3
[2026.11.2]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2026.11.1...2026.11.2
[2026.11.1]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2026.11.0...2026.11.1
[2026.11.0]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2026.10.1...2026.11.0
[2026.10.1]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2026.10.0...2026.10.1
[2026.10.0]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2026.9.0...2026.10.0
[2026.9.0]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2026.6.0...2026.9.0
[2026.6.0]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2026.4.0...2026.6.0
[2026.4.0]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2026.2.1...2026.4.0
[2026.2.1]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2026.2.0...2026.2.1
[2026.2.0]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.9.0...2026.2.0
[2025.9.0]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.8.7...2025.9.0
[2025.8.7]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.8.6...2025.8.7
[2025.8.6]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.8.5...2025.8.6
[2025.8.5]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.8.4...2025.8.5
[2025.8.4]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.8.3...2025.8.4
[2025.8.3]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.8.2...2025.8.3
[2025.8.2]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.8.1...2025.8.2
[2025.8.1]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.8.0...2025.8.1
[2025.8.0]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.7.0...2025.8.0
[2025.7.0]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.6.1...2025.7.0
[2025.6.1]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.6.0...2025.6.1
[2025.6.0]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.5.1...2025.6.0
[2025.5.1]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.5.0...2025.5.1
[2025.5.0]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.4.4...2025.5.0
[2025.4.4]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.4.3...2025.4.4
[2025.4.3]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.4.2...2025.4.3
[2025.4.2]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.4.1...2025.4.2
[2025.4.1]: https://github.com/kraina-ai/rq_geo_toolkit/compare/2025.4.0...2025.4.1
[2025.4.0]: https://github.com/kraina-ai/rq_geo_toolkit/compare/7d20aec8f2d1f49031920ef62084c59c9a3b8098...2025.4.0
