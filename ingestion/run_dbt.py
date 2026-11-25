"""Run dbt with the pipeline's settings.

Usage (any dbt command and flags)::

    python -m ingestion.run_dbt build
    python -m ingestion.run_dbt source freshness
    python -m ingestion.run_dbt build --select staging

What it adds over plain ``dbt``: it loads ``.env``, turns relative paths (DuckDB file,
Snowflake key) into absolute ones, points dbt at ``dbt/aq`` for the project and
profiles, and runs ``dbt deps`` first if the packages are not installed yet. The dbt
target follows WAREHOUSE (``duckdb`` or ``snowflake``, see dbt/aq/profiles.yml).
"""

from __future__ import annotations

import os
import sys

from ingestion.config import DBT_PROJECT_DIR, get_settings


def prepare_environment() -> None:
    settings = get_settings()
    os.environ["WAREHOUSE"] = settings.warehouse
    os.environ["DUCKDB_PATH"] = str(settings.duckdb_path)
    os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"] = str(settings.snowflake.private_key_path)
    os.environ["DBT_PROJECT_DIR"] = str(DBT_PROJECT_DIR)
    os.environ["DBT_PROFILES_DIR"] = str(DBT_PROJECT_DIR)
    settings.duckdb_path.parent.mkdir(parents=True, exist_ok=True)


def run(args: list[str]) -> int:
    from dbt.cli.main import dbtRunner

    prepare_environment()
    runner = dbtRunner()
    needs_deps = args[:1] != ["deps"] and not (DBT_PROJECT_DIR / "dbt_packages").exists()
    if needs_deps and not runner.invoke(["deps"]).success:
        return 1
    result = runner.invoke(args)
    return 0 if result.success else 1


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if not args:
        print(__doc__)
        return 2
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
