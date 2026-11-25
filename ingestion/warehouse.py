"""Warehouse connections and RAW-layer loading, for DuckDB (local/CI) and Snowflake (prod).

Both classes offer the same methods, so ``load.py`` and ``checks.py`` do not care which
warehouse they talk to. SQL placeholders are ``?`` (qmark) for both.

Idempotency: ``load_raw`` replaces a whole date range inside one transaction
(DELETE the range, then insert/COPY the files for it). Loading the same dates twice
leaves exactly the same rows, and readers never see a half-loaded state.
"""

from __future__ import annotations

import calendar
import json
import logging
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime
from pathlib import Path

from ingestion.config import SQL_DIR, City, Settings, SnowflakeSettings, date_range, month_chunks

log = logging.getLogger(__name__)

RAW_TABLES = {"air_quality": "air_quality_hourly", "weather": "weather_hourly"}
SNOWFLAKE_STAGE = "raw.landing"


class LoadError(RuntimeError):
    pass


def _utc_now() -> datetime:
    return datetime.now(UTC).replace(microsecond=0)


def _sql_statements(path: Path) -> list[str]:
    """Split a .sql file on ';' (our DDL files have no ';' inside strings or comments)."""
    lines = [ln for ln in path.read_text("utf-8").splitlines() if not ln.strip().startswith("--")]
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip()]


def _city_rows(cities: list[City], loaded_at: datetime) -> list[tuple]:
    return [
        (c.city_id, c.city_name, c.state, c.region, c.latitude, c.longitude, c.is_coastal, loaded_at)
        for c in cities
    ]


class DuckDBWarehouse:
    name = "duckdb"

    def __init__(self, path: Path) -> None:
        import duckdb

        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.con = duckdb.connect(str(path))

    def ensure_raw_objects(self) -> None:
        for statement in _sql_statements(SQL_DIR / "duckdb_raw.sql"):
            self.con.execute(statement)

    def load_cities(self, cities: list[City]) -> int:
        self.con.execute("begin transaction")
        try:
            self.con.execute("delete from raw.cities")
            self.con.executemany(
                "insert into raw.cities values (?, ?, ?, ?, ?, ?, ?, ?)",
                _city_rows(cities, _utc_now()),
            )
            self.con.execute("commit")
        except Exception:
            self.con.execute("rollback")
            raise
        return len(cities)

    def load_raw(self, source: str, start: date, end: date, files: list[Path]) -> int:
        table = f"raw.{RAW_TABLES[source]}"
        loaded_at = _utc_now().isoformat()
        with tempfile.TemporaryDirectory() as tmp:
            # Bundle the day files into one newline-delimited JSON file first: DuckDB reads
            # one big file in under a second, but thousands of small ones take minutes.
            bundle = Path(tmp) / f"{source}.ndjson"
            with open(bundle, "w", encoding="utf-8") as out:
                for f in files:
                    name = f"{source}/{f.parent.name}/{f.name}"  # same layout as the stage
                    out.write(f'{{"source_file":{json.dumps(name)},"doc":{f.read_text("utf-8").strip()}}}\n')

            self.con.execute("begin transaction")
            try:
                self.con.execute(f"delete from {table} where data_date between ? and ?", [start, end])
                self.con.execute(
                    f"""
                    insert into {table}
                        (city_id, data_date, payload, source_file, extracted_at, loaded_at)
                    select
                        doc ->> 'city_id',
                        cast(doc ->> 'data_date' as date),
                        doc -> 'response',
                        source_file,
                        cast(doc ->> 'extracted_at' as timestamptz),
                        cast(? as timestamptz)
                    from read_json(?, format = 'newline_delimited',
                                   columns = {{'source_file': 'varchar', 'doc': 'json'}})
                    """,
                    [loaded_at, str(bundle)],
                )
                loaded = self.con.execute(
                    f"select count(*) from {table} where data_date between ? and ?", [start, end]
                ).fetchone()[0]
                if loaded != len(files):
                    raise LoadError(f"{table}: expected {len(files)} rows, found {loaded}")
                self.con.execute("commit")
            except Exception:
                self.con.execute("rollback")
                raise
        return loaded

    def fetch(self, sql: str, params: list | None = None) -> tuple[list[str], list[tuple]]:
        cur = self.con.execute(sql, params or [])
        return [d[0].lower() for d in cur.description], cur.fetchall()

    def close(self) -> None:
        self.con.close()


def snowflake_date_regex(start: date, end: date) -> str:
    """Regex alternation matching every date in ``start..end`` (whole months shortened).

    Used as the COPY ... PATTERN so only that range's staged files are loaded, e.g.
    2025-01-01..2025-02-03 -> (2025-01-[0-9]{2}|2025-02-01|2025-02-02|2025-02-03)
    """
    parts: list[str] = []
    for chunk_start, chunk_end in month_chunks(start, end):
        last_day = calendar.monthrange(chunk_start.year, chunk_start.month)[1]
        if chunk_start.day == 1 and chunk_end.day == last_day:
            parts.append(f"{chunk_start:%Y-%m}-[0-9]{{2}}")
        else:
            parts.extend(d.isoformat() for d in date_range(chunk_start, chunk_end))
    return "(" + "|".join(parts) + ")"


class SnowflakeWarehouse:
    name = "snowflake"

    def __init__(self, cfg: SnowflakeSettings, put_workers: int = 8) -> None:
        import snowflake.connector

        if not cfg.account:
            raise ValueError("SNOWFLAKE_ACCOUNT is not set (see .env.example)")
        if not cfg.private_key_path.exists():
            raise ValueError(
                f"Snowflake key file not found: {cfg.private_key_path} "
                "(run: python -m ingestion.snowflake_keygen)"
            )
        self.cfg = cfg
        self.put_workers = put_workers
        self.con = snowflake.connector.connect(
            account=cfg.account,
            user=cfg.user,
            role=cfg.role,
            warehouse=cfg.warehouse,
            database=cfg.database,
            authenticator="SNOWFLAKE_JWT",
            private_key_file=str(cfg.private_key_path),
            private_key_password=cfg.private_key_passphrase,
            paramstyle="qmark",
            session_parameters={"QUERY_TAG": "aq_pipeline", "TIMEZONE": "UTC"},
        )

    def ensure_raw_objects(self) -> None:
        cur = self.con.cursor()
        for statement in _sql_statements(SQL_DIR / "snowflake_raw.sql"):
            cur.execute(statement)

    def load_cities(self, cities: list[City]) -> int:
        cur = self.con.cursor()
        cur.execute("begin")
        try:
            cur.execute("delete from raw.cities")
            cur.executemany(
                "insert into raw.cities values (?, ?, ?, ?, ?, ?, ?, ?)",
                _city_rows(cities, _utc_now()),
            )
            cur.execute("commit")
        except Exception:
            cur.execute("rollback")
            raise
        return len(cities)

    def _put_folder(self, source: str, folder: Path) -> int:
        """Upload one date folder's files to the stage (gzipped, replacing older copies)."""
        local = folder.as_posix()
        target = f"@{SNOWFLAKE_STAGE}/{source}/{folder.name}/"
        cur = self.con.cursor()
        cur.execute(
            f"put 'file://{local}/*.json' '{target}' auto_compress = true overwrite = true parallel = 4"
        )
        rows = cur.fetchall()
        status_idx = [d[0].lower() for d in cur.description].index("status")
        bad = [r for r in rows if r[status_idx] not in ("UPLOADED", "SKIPPED")]
        if bad:
            raise LoadError(f"PUT failed for {folder}: {bad[:3]}")
        return len(rows)

    def load_raw(self, source: str, start: date, end: date, files: list[Path]) -> int:
        table = f"raw.{RAW_TABLES[source]}"
        folders = sorted({f.parent for f in files})

        # 1. Upload: one PUT per date folder, several folders at once.
        with ThreadPoolExecutor(max_workers=min(self.put_workers, len(folders))) as pool:
            uploaded = sum(pool.map(lambda folder: self._put_folder(source, folder), folders))
        log.info(
            "[%s] uploaded %d files from %d date folders to @%s",
            source,
            uploaded,
            len(folders),
            SNOWFLAKE_STAGE,
        )

        # 2. Replace the range: DELETE + COPY in one transaction.
        #    FORCE = TRUE because COPY normally skips files it loaded before (load
        #    history); we deleted those rows, so they must be loaded again.
        loaded_at = _utc_now().strftime("%Y-%m-%d %H:%M:%S +00:00")
        pattern = f".*date={snowflake_date_regex(start, end)}/[^/]+[.]json[.]gz"
        cur = self.con.cursor()
        cur.execute("begin")
        try:
            cur.execute(f"delete from {table} where data_date between ? and ?", [start, end])
            cur.execute(
                f"""
                copy into {table} (city_id, data_date, payload, source_file, extracted_at, loaded_at)
                from (
                    select
                        $1:city_id::varchar,
                        $1:data_date::date,
                        $1:response,
                        metadata$filename,
                        $1:extracted_at::timestamp_tz,
                        '{loaded_at}'::timestamp_tz
                    from @{SNOWFLAKE_STAGE}/{source}/
                )
                pattern = '{pattern}'
                file_format = (format_name = 'raw.json_ff')
                force = true
                on_error = abort_statement
                """
            )
            columns = [d[0].lower() for d in cur.description]
            results = cur.fetchall()
            loaded = sum(r[columns.index("rows_loaded")] for r in results) if "rows_loaded" in columns else 0
            if loaded != len(files):
                raise LoadError(f"{table}: COPY loaded {loaded} rows, expected {len(files)}")
            cur.execute("commit")
        except Exception:
            cur.execute("rollback")
            raise
        return loaded

    def fetch(self, sql: str, params: list | None = None) -> tuple[list[str], list[tuple]]:
        cur = self.con.cursor()
        cur.execute(sql, params or [])
        return [d[0].lower() for d in cur.description], cur.fetchall()

    def close(self) -> None:
        self.con.close()


Warehouse = DuckDBWarehouse | SnowflakeWarehouse


def connect_warehouse(settings: Settings) -> Warehouse:
    if settings.warehouse == "snowflake":
        return SnowflakeWarehouse(settings.snowflake)
    return DuckDBWarehouse(settings.duckdb_path)
