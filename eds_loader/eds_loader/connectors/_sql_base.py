"""Abstract base class for all SQL write-target connectors.

All shared write logic lives here — FK-ordered topological sort, column-def
DDL building, bulk INSERT, and the full ``write_datasets`` orchestration.
Dialect-specific connectors (``postgres.py``, ``mysql.py``, …) subclass this
and override a small set of abstract methods to provide driver and quoting
details.

Adding a new SQL database
-------------------------
Override the 7 abstract methods and add a driver-specific ``_connect()`` and
``_disconnect()``.  Everything else — sort, DDL, insert, commit loop, error
wrapping — is inherited for free.
"""

from __future__ import annotations

import abc
import os
import time
from typing import Any

import polars as pl

from eds_loader._logging import get_logger
from eds_loader.connectors.base import UpsertResult, WriteResult
from eds_loader.exceptions import ConfigError, LoadError

logger = get_logger(__name__)

__all__ = ["BaseSQLConnector"]


class BaseSQLConnector(abc.ABC):
    """Abstract base for SQL write-target connectors.

    Shared constructor
    ------------------
    ``host``, ``database``, ``user``, ``port``, ``password`` /
    ``password_env``, and ``connect_timeout`` are stored here.
    Subclasses add their own extra attributes by calling ``super().__init__``
    then setting them.

    Context-manager support
    -----------------------
    ``with connector: ...`` opens the connection on entry and closes it on
    exit.  ``__del__`` provides a safety-net close.
    """

    def __init__(
        self,
        host: str,
        database: str,
        user: str,
        port: int,
        password: str | None = None,
        password_env: str | None = None,
        connect_timeout: int = 10,
        **_kwargs: Any,  # absorb unknown future config fields
    ) -> None:
        self._host = host
        self._database = database
        self._user = user
        self._port = int(port)
        self._password = password
        self._password_env = password_env
        self._connect_timeout = int(connect_timeout)
        self._conn: Any = None

    # ------------------------------------------------------------------
    # Abstract — every dialect must override
    # ------------------------------------------------------------------

    @abc.abstractmethod
    def _connect(self) -> Any:
        """Open (or return cached) a DB-API 2 connection.

        Raises:
            ~eds_loader.exceptions.LoadError: On auth or network failure.
        """

    @abc.abstractmethod
    def _disconnect(self) -> None:
        """Close the connection gracefully.  Must be safe to call repeatedly."""

    @abc.abstractmethod
    def _quote(self, name: str) -> str:
        """Quote a single SQL identifier.

        Postgres: ``'"name"'``   MySQL: `` '`name`' ``   MSSQL: ``'[name]'``
        """

    @abc.abstractmethod
    def _table_ref(self, name: str) -> str:
        """Return a fully-qualified table reference.

        Postgres: ``'"public"."customers"'``
        MySQL: `` '`eds_db`.`customers`' ``
        """

    @abc.abstractmethod
    def _sql_type_map(self) -> dict[str, str]:
        """Polars dtype class name → SQL type name for this dialect.

        Example::

            {"Int64": "BIGINT", "Float64": "DOUBLE PRECISION", ...}
        """

    @abc.abstractmethod
    def _drop_table_sql(self, name: str) -> str:
        """SQL to drop a table if it exists.

        Postgres: ``'DROP TABLE IF EXISTS "s"."t" CASCADE'``
        MySQL: ``'DROP TABLE IF EXISTS `db`.`t`'`` (no CASCADE)
        """

    @abc.abstractmethod
    def _build_location(self, name: str) -> str:
        """Return the location URL string for a :class:`~eds_loader.connectors.base.WriteResult`.

        Example: ``'postgres://host:5432/mydb/public.customers'``
        """

    @abc.abstractmethod
    def _upsert_sql(self, table_name: str, df: pl.DataFrame, pk_cols: set[str]) -> str:
        """Return dialect-specific UPSERT SQL for bulk ``executemany``.

        The SQL must accept exactly ``len(df.columns)`` positional parameters
        (one per column, in ``df.columns`` order) and perform an INSERT when
        the primary key is new or an UPDATE of non-PK columns when it exists.
        All columns in *pk_cols* must be excluded from the UPDATE SET so that
        primary-key columns (including composite PK members) are never changed.

        Postgres::

            INSERT INTO "s"."t" (c1, c2, ...) VALUES (%s, %s, ...)
            ON CONFLICT (pk1, pk2) DO UPDATE SET c3 = EXCLUDED.c3, ...

        MySQL::

            INSERT INTO `db`.`t` (c1, c2, ...) VALUES (%s, %s, ...)
            ON DUPLICATE KEY UPDATE c3 = VALUES(c3), ...

        MSSQL::

            MERGE [s].[t] AS target
            USING (VALUES (?,?,...)) AS source (c1, c2, ...)
            ON target.pk1 = source.pk1 AND target.pk2 = source.pk2
            WHEN MATCHED THEN UPDATE SET target.c3 = source.c3, ...
            WHEN NOT MATCHED THEN INSERT (c1, c2, ...) VALUES (source.c1, ...);

        Args:
            table_name: Unquoted target table name.
            df: DataFrame whose columns define the SQL.
            pk_cols: Set of primary-key column names (one or more for composite PKs).

        Returns:
            A parameterised SQL string ready for ``cursor.executemany``.
        """

    # ------------------------------------------------------------------
    # Concrete with overridable defaults
    # ------------------------------------------------------------------

    def _placeholder(self) -> str:
        """SQL parameter placeholder string.

        ``%s`` for psycopg / pymysql (default).
        Override to ``"?"`` for pyodbc (MSSQL).
        """
        return "%s"

    def _ensure_namespace_sql(self) -> str | None:
        """SQL to create the target namespace if it doesn't exist.

        Return ``None`` (default) if no setup is required.

        Postgres override: ``'CREATE SCHEMA IF NOT EXISTS "public"'``
        MySQL override: ``'CREATE DATABASE IF NOT EXISTS `eds_db`'``
        """
        return None

    def _pre_drop_hook(self, cursor: Any) -> None:
        """Called once (with an open cursor) before the DROP TABLE loop.

        Default: no-op.
        MySQL override: ``SET FOREIGN_KEY_CHECKS = 0``
        """

    def _post_write_hook(self, cursor: Any) -> None:
        """Called once (with an open cursor) after all tables are written.

        **Always called** — even when a write error occurs — so hook
        implementations can safely restore state.

        Default: no-op.
        MySQL override: ``SET FOREIGN_KEY_CHECKS = 1``
        """

    # ------------------------------------------------------------------
    # Shared concrete implementations
    # ------------------------------------------------------------------

    def _resolve_password(self) -> str | None:
        """Return the DB password, never logging its value.

        Raises:
            LoadError: If ``password_env`` is set but the variable is absent.
        """
        if self._password_env:
            val = os.environ.get(self._password_env)
            if val is None:
                raise LoadError(
                    f"Environment variable {self._password_env!r} is not set."
                )
            return val
        return self._password

    def _polars_dtype_to_sql(self, dtype: pl.DataType) -> str:
        """Map a Polars dtype to a SQL type string for this dialect.

        Delegates to :meth:`_sql_type_map`.  Unknown dtypes fall back to
        ``TEXT`` — always safe for storage.
        """
        return self._sql_type_map().get(type(dtype).__name__, "TEXT")

    def _indexable_string_type(self, sql_type: str) -> str | None:
        """Return a bounded replacement for *sql_type* if it can't be keyed.

        Most dialects can put a PRIMARY KEY / UNIQUE / FK on an unbounded
        text column directly (e.g. Postgres ``TEXT``). Dialects that can't
        (e.g. MySQL's ``TEXT``/``BLOB`` -- error 1170) override this to
        return a bounded type such as ``VARCHAR(255)``. Return ``None`` to
        leave *sql_type* unchanged.
        """
        return None

    @staticmethod
    def _resolve_pk(schema_entry: dict[str, Any]) -> set[str]:
        """Return the set of primary-key column names from a schema entry.

        ``primary_key`` in ``schema.json`` can be either a single string
        (``"patient_id"``) or a list of strings for composite PKs
        (``["patient_id", "effective_date"]``).  This helper always returns
        a ``set`` so callers can use ``col in pk_cols`` uniformly.

        Returns an empty set when ``primary_key`` is absent or falsy.
        """
        raw = schema_entry.get("primary_key")
        if not raw:
            return set()
        if isinstance(raw, str):
            return {raw}
        return set(raw)  # list / tuple

    @staticmethod
    def _topological_sort(
        schema_metadata: dict[str, Any],
        names: list[str],
    ) -> list[str]:
        """Return *names* ordered so FK-referenced tables are created first.

        Only intra-set FK dependencies are considered; tables not in *names*
        are assumed to already exist in the database.

        Args:
            schema_metadata: Parsed ``schema.json`` contents.
            names: Dataset names that will be written this run.

        Returns:
            Ordered list — safe for sequential ``CREATE TABLE`` with FKs.

        Raises:
            ~eds_loader.exceptions.ConfigError: Circular FK dependency detected.
        """
        name_set = set(names)
        deps: dict[str, set[str]] = {n: set() for n in names}
        for name in names:
            for fk in schema_metadata.get(name, {}).get("foreign_keys", []):
                ref = fk.get("references")
                # Self-referencing FKs (e.g. categories.parent_category_id ->
                # categories.category_id) don't block table creation order --
                # the column is defined inline in the same CREATE TABLE
                # statement, so they must not be treated as a dependency.
                if ref and ref in name_set and ref != name:
                    deps[name].add(ref)

        result: list[str] = []
        remaining = set(names)
        while remaining:
            ready = sorted(n for n in remaining if not (deps[n] & remaining))
            if not ready:
                raise ConfigError(
                    f"Circular foreign-key dependency detected among tables: "
                    f"{sorted(remaining)}. Cannot determine CREATE TABLE order. "
                    "Check schema.json for cycles."
                )
            result.extend(ready)
            remaining -= set(ready)
        return result

    def _build_column_defs(
        self,
        df: pl.DataFrame,
        schema_entry: dict[str, Any],
        enforce: bool,
    ) -> str:
        """Build the column-definition string for a ``CREATE TABLE`` statement.

        Uses :meth:`_quote` for identifier quoting and :meth:`_table_ref`
        for ``REFERENCES`` clauses — both delegated to the concrete subclass.

        Args:
            df: The dataset whose columns drive the DDL.
            schema_entry: The ``schema.json`` entry for this dataset.
            enforce: Whether to add PK / UNIQUE / FK constraints.

        Returns:
            Comma-separated column definitions, ready to embed between
            ``CREATE TABLE name (`` and ``)``.
        """
        pk_cols: set[str] = self._resolve_pk(schema_entry) if enforce else set()
        unique_set: set[str] = set(schema_entry.get("unique_columns", [])) if enforce else set()
        fk_map: dict[str, dict] = {}
        if enforce:
            for fk in schema_entry.get("foreign_keys", []):
                col = fk.get("column")
                if col:
                    fk_map[col] = fk

        col_defs: list[str] = []
        for col_name in df.columns:
            sql_type = self._polars_dtype_to_sql(df[col_name].dtype)
            parts: list[str] = [self._quote(col_name), sql_type]

            is_pk = col_name in pk_cols
            is_fk = col_name in fk_map
            is_keyed = is_pk or is_fk or col_name in unique_set

            # Some dialects (MySQL) can't index/key an unbounded TEXT/BLOB
            # column without an explicit key length. Swap in a bounded type
            # for columns that will be part of a PK / UNIQUE / FK.
            if is_keyed:
                bounded = self._indexable_string_type(sql_type)
                if bounded:
                    parts[-1] = bounded

            # NOT NULL for non-nullable FK (PK already implies NOT NULL)
            if is_fk and not is_pk:
                if not fk_map[col_name].get("nullable", True):
                    parts.append("NOT NULL")

            if is_pk:
                parts.append("NOT NULL")

            # Composite PKs get a table-level PRIMARY KEY constraint appended
            # after all column defs. Single-column PK gets inline PRIMARY KEY.
            if pk_cols and len(pk_cols) == 1 and is_pk:
                parts.append("PRIMARY KEY")

            # UNIQUE only when:
            #  - not already a PK column, AND
            #  - this is NOT a composite-PK (SCD) table.
            # For SCD tables (composite PK like [patient_id, effective_date]),
            # columns like patient_number appear in every historical row of the
            # same patient, so a UNIQUE constraint would fire on insert of a
            # new SCD version and overwrite the old one instead of adding a row.
            if col_name in unique_set and not is_pk and len(pk_cols) <= 1:
                parts.append("UNIQUE")

            if is_fk:
                fk = fk_map[col_name]
                ref_table = fk["references"]
                ref_col = fk["referenced_column"]
                parts.append(
                    f"REFERENCES {self._table_ref(ref_table)}({self._quote(ref_col)})"
                )

            col_defs.append(" ".join(parts))

        # Composite PK → table-level constraint (single-col PK is already inline above)
        if pk_cols and len(pk_cols) > 1:
            quoted_pk = ", ".join(self._quote(c) for c in pk_cols)
            col_defs.append(f"PRIMARY KEY ({quoted_pk})")

        return ",\n    ".join(col_defs)

    def _bulk_insert(
        self,
        cursor: Any,
        table_name: str,
        df: pl.DataFrame,
    ) -> None:
        """Bulk-insert all rows of *df* into ``<table_ref>``.

        Uses :meth:`_placeholder` and :meth:`_table_ref` from the subclass.
        Polars ``null`` values become ``None`` → SQL ``NULL`` via the driver.

        Args:
            cursor: An open DB-API 2 cursor.
            table_name: Unquoted target table name.
            df: Dataset to insert (empty DataFrames are silently skipped).
        """
        if df.height == 0:
            return
        quoted_cols = ", ".join(self._quote(c) for c in df.columns)
        ph = self._placeholder()
        placeholders = ", ".join([ph] * len(df.columns))
        sql = (
            f"INSERT INTO {self._table_ref(table_name)} "
            f"({quoted_cols}) VALUES ({placeholders})"
        )
        cursor.executemany(sql, df.rows())

    def __enter__(self) -> "BaseSQLConnector":
        self._connect()
        return self

    def __exit__(self, *_args: object) -> None:
        self._disconnect()

    def __del__(self) -> None:
        self._disconnect()

    # ------------------------------------------------------------------
    # Writable interface — shared orchestration
    # ------------------------------------------------------------------

    def write_datasets(
        self,
        datasets: dict[str, pl.DataFrame],
        schema_metadata: dict[str, Any],
    ) -> list[WriteResult]:
        """Write datasets to SQL tables — full replace, FK-ordered (NFR-3).

        Orchestration:

        1. Ensure target namespace (schema / database) exists.
        2. Call :meth:`_pre_drop_hook` (MySQL: ``SET FOREIGN_KEY_CHECKS=0``).
        3. For each table in FK dependency order:
           ``DROP`` → ``CREATE TABLE`` → bulk ``INSERT`` → ``COMMIT``.
        4. Call :meth:`_post_write_hook` (always, even on error).

        Args:
            datasets: Dataset name → Polars DataFrame.
            schema_metadata: Parsed ``schema.json``.  Empty dict skips
                constraint enforcement and FK sort.

        Returns:
            One :class:`~eds_loader.connectors.base.WriteResult` per
            dataset, in original *datasets* iteration order.

        Raises:
            ~eds_loader.exceptions.ConfigError: Circular FK dependency.
            ~eds_loader.exceptions.LoadError: Connection, DDL, or insert
                error.
        """
        conn = self._connect()
        logger.info(
            "Connected to %s@%s:%s/%s", self._user, self._host, self._port, self._database,
            extra={"progress": {"stage": "connect_target", "label": f"{self._host}:{self._port}"}},
        )
        enforce = bool(schema_metadata)
        names = list(datasets)
        ordered_names = (
            self._topological_sort(schema_metadata, names)
            if schema_metadata
            else names
        )
        if schema_metadata:
            logger.debug("Table write order (FK-sorted): %s", ", ".join(ordered_names))

        # 1. Ensure namespace exists.
        ns_sql = self._ensure_namespace_sql()
        if ns_sql:
            logger.debug("Ensuring namespace exists: %s", ns_sql)
            try:
                with conn.cursor() as cur:
                    cur.execute(ns_sql)
                conn.commit()
            except Exception as exc:
                raise LoadError(
                    f"Cannot ensure namespace in "
                    f"{self._database}@{self._host}: {exc}"
                ) from exc

        # 2. Pre-drop hook.
        try:
            with conn.cursor() as cur:
                self._pre_drop_hook(cur)
            conn.commit()
        except Exception as exc:
            raise LoadError(f"Pre-drop hook failed: {exc}") from exc

        results_map: dict[str, WriteResult] = {}
        write_error: BaseException | None = None

        try:
            # 3. Per-table: DROP → CREATE → INSERT.
            total_tables = len(ordered_names)
            for i, name in enumerate(ordered_names, start=1):
                df = datasets[name]
                schema_entry = schema_metadata.get(name, {})
                t0 = time.monotonic()
                try:
                    with conn.cursor() as cur:
                        drop_sql = self._drop_table_sql(name)
                        logger.debug("[%s] %s", name, drop_sql)
                        cur.execute(drop_sql)

                        col_defs = self._build_column_defs(df, schema_entry, enforce)
                        create_sql = f"CREATE TABLE {self._table_ref(name)} (\n    {col_defs}\n)"
                        logger.debug("[%s] %s", name, create_sql)
                        cur.execute(create_sql)

                        logger.debug("[%s] inserting %d row(s)", name, df.height)
                        self._bulk_insert(cur, name, df)
                    conn.commit()
                except (ConfigError, LoadError):
                    raise
                except Exception as exc:
                    logger.error("[%s] write failed: %s", name, exc)
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    raise LoadError(
                        f"Failed to write dataset {name!r} to "
                        f"{self._table_ref(name)} in "
                        f"{self._database}@{self._host}: {exc}"
                    ) from exc

                elapsed = time.monotonic() - t0
                logger.info(
                    "[%s] wrote %d row(s) in %.2fs", name, df.height, elapsed,
                    extra={"progress": {"stage": "write", "current": i, "total": total_tables, "label": name}},
                )

                results_map[name] = WriteResult(
                    dataset=name,
                    location=self._build_location(name),
                    rows=df.height,
                )

        except BaseException as exc:
            write_error = exc

        finally:
            # 4. Post-write hook — always runs, best-effort.
            try:
                with conn.cursor() as cur:
                    self._post_write_hook(cur)
                conn.commit()
            except Exception:
                pass  # Never mask the real error.

        if write_error is not None:
            raise write_error

        return [results_map[n] for n in names]

    # ------------------------------------------------------------------
    # Upsertable interface — incremental / delta load
    # ------------------------------------------------------------------

    def _count_rows(self, conn: Any, table_name: str) -> int:
        """Return the current row count of *table_name* (best-effort).

        Returns ``0`` if the table does not exist or the query fails.
        """
        try:
            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) FROM {self._table_ref(table_name)}")
                row = cur.fetchone()
                return int(row[0]) if row else 0
        except Exception:
            return 0

    def _create_if_not_exists_sql(self, name: str, df: pl.DataFrame,
                                  schema_entry: dict, enforce: bool) -> str:
        """Return a CREATE TABLE IF NOT EXISTS statement for *name*.

        Default implementation uses standard SQL ``CREATE TABLE IF NOT EXISTS``.
        MSSQL overrides this because T-SQL lacks that syntax.
        """
        col_defs = self._build_column_defs(df, schema_entry, enforce)
        return (
            f"CREATE TABLE IF NOT EXISTS {self._table_ref(name)} (\n"
            f"    {col_defs}\n"
            f")"
        )

    def _bulk_upsert(
        self,
        cursor: Any,
        table_name: str,
        df: pl.DataFrame,
        upsert_sql: str,
    ) -> None:
        """Execute *upsert_sql* for every row in *df* via ``executemany``.

        Subclasses can override to set driver-specific flags before the call
        (e.g. ``cursor.fast_executemany = True`` for pyodbc).
        """
        if df.height == 0:
            return
        cursor.executemany(upsert_sql, df.rows())

    def upsert_datasets(
        self,
        datasets: dict[str, pl.DataFrame],
        schema_metadata: dict[str, Any],
    ) -> list[UpsertResult]:
        """Upsert datasets using dialect-specific INSERT … ON CONFLICT / MERGE.

        For each dataset:

        1. ``CREATE TABLE IF NOT EXISTS`` — preserves existing data.
        2. Count rows before the upsert.
        3. Execute :meth:`_upsert_sql` via ``executemany`` → ``COMMIT``.
        4. Count rows after to derive ``rows_inserted``;
           ``rows_updated = total_upserted - rows_inserted``.

        Datasets without a ``primary_key`` in *schema_metadata* fall back to
        a full replace for that dataset (with a logged warning).

        Args:
            datasets: Dataset name → Polars DataFrame.
            schema_metadata: Parsed ``schema.json``.  Non-empty enables
                constraint-derived DDL and PK-based upsert.

        Returns:
            One :class:`~eds_loader.connectors.base.UpsertResult` per
            dataset in original *datasets* iteration order.

        Raises:
            ~eds_loader.exceptions.LoadError: Connection, DDL, or upsert error.
        """
        conn = self._connect()
        logger.info(
            "Connected to %s@%s:%s/%s for upsert",
            self._user, self._host, self._port, self._database,
            extra={"progress": {"stage": "connect_target",
                                "label": f"{self._host}:{self._port}"}},
        )

        # Ensure the target namespace (schema/database) exists.
        ns_sql = self._ensure_namespace_sql()
        if ns_sql:
            try:
                with conn.cursor() as cur:
                    cur.execute(ns_sql)
                conn.commit()
            except Exception as exc:
                raise LoadError(
                    f"Cannot ensure namespace in "
                    f"{self._database}@{self._host}: {exc}"
                ) from exc

        enforce = bool(schema_metadata)
        results: list[UpsertResult] = []
        total = len(datasets)

        for i, (name, df) in enumerate(datasets.items(), start=1):
            schema_entry = schema_metadata.get(name, {})
            pk_cols: set[str] = self._resolve_pk(schema_entry) if enforce else set()
            t0 = time.monotonic()

            if not pk_cols:
                # No primary key — fall back to full replace for this dataset.
                logger.warning(
                    "[%s] No primary key in schema — falling back to full replace", name
                )
                try:
                    with conn.cursor() as cur:
                        cur.execute(self._drop_table_sql(name))
                        col_defs = self._build_column_defs(df, schema_entry, enforce)
                        create_sql = (
                            f"CREATE TABLE {self._table_ref(name)} (\n"
                            f"    {col_defs}\n)"
                        )
                        cur.execute(create_sql)
                        self._bulk_insert(cur, name, df)
                    conn.commit()
                except Exception as exc:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    raise LoadError(
                        f"Failed to full-replace dataset {name!r}: {exc}"
                    ) from exc
                elapsed = time.monotonic() - t0
                logger.info(
                    "[%s] full-replace wrote %d row(s) in %.2fs",
                    name, df.height, elapsed,
                    extra={"progress": {"stage": "write", "current": i,
                                        "total": total, "label": name}},
                )
                results.append(UpsertResult(
                    dataset=name,
                    location=self._build_location(name),
                    rows_inserted=df.height,
                    rows_updated=0,
                ))
                continue

            # Ensure the table exists without dropping it.
            try:
                with conn.cursor() as cur:
                    create_if_sql = self._create_if_not_exists_sql(
                        name, df, schema_entry, enforce
                    )
                    cur.execute(create_if_sql)
                conn.commit()
            except Exception as exc:
                raise LoadError(
                    f"Cannot ensure table {self._table_ref(name)} exists: {exc}"
                ) from exc

            rows_before = self._count_rows(conn, name)

            upsert_sql = self._upsert_sql(name, df, pk_cols)
            try:
                with conn.cursor() as cur:
                    self._bulk_upsert(cur, name, df, upsert_sql)
                conn.commit()
            except Exception as exc:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise LoadError(
                    f"Failed to upsert dataset {name!r} into "
                    f"{self._table_ref(name)}: {exc}"
                ) from exc

            rows_after = self._count_rows(conn, name)
            rows_inserted = max(0, rows_after - rows_before)
            rows_updated = max(0, df.height - rows_inserted)
            elapsed = time.monotonic() - t0
            logger.info(
                "[%s] upserted %d row(s) (%d inserted, %d updated) in %.2fs",
                name, df.height, rows_inserted, rows_updated, elapsed,
                extra={"progress": {"stage": "write", "current": i,
                                    "total": total, "label": name}},
            )
            results.append(UpsertResult(
                dataset=name,
                location=self._build_location(name),
                rows_inserted=rows_inserted,
                rows_updated=rows_updated,
            ))

        return results

    # ------------------------------------------------------------------
    # Appendable interface — append-only / growing-history load
    # ------------------------------------------------------------------

    def append_datasets(
        self,
        datasets: dict[str, pl.DataFrame],
        schema_metadata: dict[str, Any],
    ) -> list["AppendResult"]:
        """Append rows to SQL tables without dropping or updating existing data.

        For each dataset:

        1. ``CREATE TABLE IF NOT EXISTS`` — preserves existing rows.
        2. Bulk-``INSERT`` all rows from the DataFrame unconditionally.
        3. Commit.

        The table grows with every run.  No rows are ever deleted or updated.

        Args:
            datasets:        Dataset name → Polars DataFrame of new rows.
            schema_metadata: Parsed ``schema.json``.  Empty dict skips
                             constraint enforcement in DDL.

        Returns:
            One :class:`~eds_loader.connectors.base.AppendResult` per dataset.

        Raises:
            ~eds_loader.exceptions.LoadError: Connection, DDL, or insert error.
        """
        from eds_loader.connectors.base import AppendResult

        conn = self._connect()
        logger.info(
            "Connected to %s@%s:%s/%s for append",
            self._user, self._host, self._port, self._database,
            extra={"progress": {"stage": "connect_target",
                                "label": f"{self._host}:{self._port}"}},
        )

        # Ensure the target namespace exists.
        ns_sql = self._ensure_namespace_sql()
        if ns_sql:
            try:
                with conn.cursor() as cur:
                    cur.execute(ns_sql)
                conn.commit()
            except Exception as exc:
                raise LoadError(
                    f"Cannot ensure namespace in {self._database}@{self._host}: {exc}"
                ) from exc

        enforce = bool(schema_metadata)
        results: list[AppendResult] = []
        total = len(datasets)

        for i, (name, df) in enumerate(datasets.items(), start=1):
            schema_entry = schema_metadata.get(name, {})
            t0 = time.monotonic()

            # Step 1: CREATE TABLE IF NOT EXISTS (no DROP).
            try:
                with conn.cursor() as cur:
                    create_if_sql = self._create_if_not_exists_sql(
                        name, df, schema_entry, enforce
                    )
                    cur.execute(create_if_sql)
                conn.commit()
            except Exception as exc:
                raise LoadError(
                    f"Cannot ensure table {self._table_ref(name)} exists: {exc}"
                ) from exc

            # Step 2: Plain INSERT (no conflict handling).
            try:
                with conn.cursor() as cur:
                    self._bulk_insert(cur, name, df)
                conn.commit()
            except Exception as exc:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise LoadError(
                    f"Failed to append dataset {name!r} into "
                    f"{self._table_ref(name)}: {exc}"
                ) from exc

            elapsed = time.monotonic() - t0
            logger.info(
                "[%s] appended %d row(s) in %.2fs", name, df.height, elapsed,
                extra={"progress": {"stage": "write", "current": i,
                                    "total": total, "label": name}},
            )
            results.append(AppendResult(
                dataset=name,
                location=self._build_location(name),
                rows_appended=df.height,
            ))

        return results
