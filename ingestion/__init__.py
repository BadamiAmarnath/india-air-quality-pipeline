"""Ingestion code for the India Air Quality & Weather Pipeline.

Each module with a ``main()`` is a small command-line tool, run as ``python -m ingestion.<name>``:

- ``extract``          call both APIs for one day and save one raw JSON file per source/city/day
- ``backfill``         the same for a date range, one API call per city per month
- ``load``             copy raw files for a date or range into the warehouse RAW tables
- ``run_dbt``          run dbt with the settings from ``.env``
- ``checks``           row-count checks for one date after dbt has run
- ``export_marts``     write the dashboard CSV files from the marts
- ``snowflake_keygen`` create the key pair and the one-time Snowflake setup script
"""
