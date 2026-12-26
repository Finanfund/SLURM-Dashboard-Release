"""SQLite-backed local history projection with bounded query-time memory."""

from __future__ import annotations

import json
import sqlite3
import time
from collections.abc import Iterable, Mapping
from pathlib import Path
from threading import RLock
from typing import Any

import zstandard as zstd

from slurm_dashboard.shared.protocol import EventRecord, canonical_pack, canonical_unpack

from .cache import ByteLRUCache
from .history_usage import UsageGranularity, UsageRange, aggregate_usage
from .persistence.store import GapMarker

_SAMPLE_FORMAT = "cluster-history-sample-v1"
_ACTIVE_STATES = {"PENDING", "CONFIGURING", "RUNNING", "COMPLETING"}
_SCHEMA_VERSION = 1
_SQLITE_CACHE_KIB = 256 * 1024
_CHUNK_CACHE_BYTES = 512 * 1024 * 1024
_MAX_QUERY_POINTS = 1_000_000
_ARCHIVE_USER_SQL = "trim(COALESCE(json_extract(payload, '$.user'), ''))"
_ARCHIVE_ACTIVE_SQL = (
    "COALESCE(json_extract(payload, '$.state') IN "
    "('PENDING', 'CONFIGURING', 'RUNNING', 'COMPLETING'), 0)"
)
_COMPRESSOR = zstd.ZstdCompressor(level=3)
_DECOMPRESSOR = zstd.ZstdDecompressor()


class HistoryProjectionError(ValueError):
    """A durable history sample cannot be projected without changing semantics."""


class HistoryQueryTooLarge(HistoryProjectionError):
    """An exact query exceeds the bounded interactive working set."""


class LocalHistoryProjection:
    """Durable, cursor-idempotent history index over the authoritative segment store."""

    def __init__(
        self,
        database_path: str | Path | None = None,
        *,
        chunk_cache_bytes: int = _CHUNK_CACHE_BYTES,
    ) -> None:
        self.database_path = database_path
        self._lock = RLock()
        self._connection: sqlite3.Connection | None = None
        self._chunks: ByteLRUCache[int, bytes] = ByteLRUCache(
            high_watermark_bytes=chunk_cache_bytes,
            low_watermark_bytes=chunk_cache_bytes * 3 // 4,
        )
        self._totals: dict[str, dict[str, Any]] = {}
        self._hot_records: list[EventRecord] = []
        self._hot_cursors: set[tuple[str, str, int]] = set()
        self._hot_nodes: dict[str, list[dict[str, Any]]] = {}
        self._hot_jobs: dict[str, list[dict[str, Any]]] = {}
        self._hot_archived: dict[str, dict[str, Any]] = {}
        self._hot_active: dict[str, dict[str, Any]] = {}
        self._gap_intervals: tuple[tuple[float, float, str], ...] = ()

    def set_gap_markers(self, markers: Iterable[GapMarker]) -> None:
        """Reload authoritative missing ranges; markers are not metric samples."""

        with self._lock:
            self._gap_intervals = tuple(
                (
                    marker.first_occurred_at_ns / 1_000_000_000,
                    marker.last_occurred_at_ns / 1_000_000_000,
                    marker.reason,
                )
                for marker in markers
            )

    def open(self) -> LocalHistoryProjection:
        with self._lock:
            if self._connection is not None:
                return self
            if self.database_path is None:
                target = ":memory:"
            else:
                path = Path(self.database_path)
                path.parent.mkdir(parents=True, exist_ok=True)
                target = str(path)
            connection = sqlite3.connect(
                target,
                isolation_level=None,
                check_same_thread=False,
                timeout=5,
            )
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA busy_timeout = 5000")
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("PRAGMA temp_store = MEMORY")
            # Keep the compressed SQLite index lazy, but let repeated history reads
            # use RAM instead of re-reading the Windows disk.
            connection.execute(f"PRAGMA cache_size = -{_SQLITE_CACHE_KIB}")
            if target != ":memory:":
                connection.execute("PRAGMA journal_mode = WAL")
                connection.execute("PRAGMA synchronous = FULL")
            self._connection = connection
            self._create_schema()
            self._reload_metadata_unlocked()
            self._rebuild_hot_unlocked()
            return self

    def close(self) -> None:
        with self._lock:
            if self._connection is None:
                return
            if self.database_path is not None:
                self._connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            self._connection.close()
            self._connection = None
            self._chunks.clear()
            self._totals.clear()
            self._clear_hot_unlocked()

    def __enter__(self) -> LocalHistoryProjection:
        return self.open()

    def __exit__(self, _exc_type: object, _exc: object, _traceback: object) -> None:
        self.close()

    def rebuild(self, records: Iterable[EventRecord]) -> None:
        """Clear derived state and stream a complete authoritative replay."""

        with self._lock:
            connection = self._connection_or_open()
            connection.execute("BEGIN IMMEDIATE")
            try:
                for table in (
                    "history_chunks",
                    "archived_jobs",
                    "active_jobs",
                    "applied_streams",
                ):
                    connection.execute(f"DELETE FROM {table}")
                connection.commit()
            except Exception:
                connection.rollback()
                self._reload_metadata_unlocked()
                raise
            self._reload_metadata_unlocked()
        self.catch_up(records)

    def catch_up(self, records: Iterable[EventRecord], *, batch_size: int = 512) -> None:
        """Apply only records newer than the index cursor without loading them all."""

        batch: list[EventRecord] = []
        for record in records:
            batch.append(record)
            if len(batch) >= batch_size:
                self.apply(batch)
                batch.clear()
        if batch:
            self.apply(batch)

    def applied_cursors(self) -> dict[tuple[str, str], int]:
        """Return projection bounds so startup can skip fully indexed segments."""

        with self._lock:
            connection = self._connection_or_open()
            return {
                (str(row["dataset_id"]), str(row["stream_epoch"])): _blob_to_u64(
                    row["sequence"]
                )
                for row in connection.execute(
                    "SELECT dataset_id, stream_epoch, sequence FROM applied_streams"
                )
            }

    def apply(self, records: Iterable[EventRecord]) -> None:
        """Commit records only after their immutable segment is durable."""

        materialized = list(records)
        if not materialized:
            return
        with self._lock:
            connection = self._connection_or_open()
            connection.execute("BEGIN IMMEDIATE")
            try:
                self._apply_unlocked(connection, materialized)
                connection.commit()
                durable = {
                    (record.cursor.dataset_id, record.cursor.stream_epoch): record.cursor.sequence
                    for record in materialized
                }
                self._hot_records = [
                    record
                    for record in self._hot_records
                    if record.cursor.sequence
                    > durable.get(
                        (record.cursor.dataset_id, record.cursor.stream_epoch), -1
                    )
                ]
                self._rebuild_hot_unlocked()
            except Exception:
                connection.rollback()
                self._reload_metadata_unlocked()
                raise

    def preview(self, records: Iterable[EventRecord]) -> None:
        """Expose the received-but-not-durable tail from bounded sync RAM."""

        with self._lock:
            connection = self._connection_or_open()
            applied = {
                (
                    str(row["dataset_id"]),
                    str(row["stream_epoch"]),
                ): _blob_to_u64(row["sequence"])
                for row in connection.execute(
                    "SELECT dataset_id, stream_epoch, sequence FROM applied_streams"
                )
            }
            for record in records:
                cursor = (
                    record.cursor.dataset_id,
                    record.cursor.stream_epoch,
                    record.cursor.sequence,
                )
                stream = cursor[:2]
                if cursor in self._hot_cursors or cursor[2] <= applied.get(stream, -1):
                    continue
                self._hot_records.append(record)
                self._hot_cursors.add(cursor)
                self._preview_record_unlocked(record)

    def import_legacy(
        self,
        chunks: Iterable[tuple[str, str, list[dict[str, Any]], str]],
        archived_jobs: Mapping[str, object],
    ) -> dict[str, int]:
        """Atomically import a verified v3 checkpoint/batch stream and job archive."""

        with self._lock:
            connection = self._connection_or_open()
            connection.execute("BEGIN IMMEDIATE")
            inserted_chunks = 0
            inserted_points = 0
            try:
                for kind, key, points, source_id in chunks:
                    if self._insert_chunk(
                        connection,
                        kind=kind,
                        series_id=key,
                        points=points,
                        source_id=source_id,
                    ):
                        inserted_chunks += 1
                        inserted_points += len(points)
                imported_jobs = self._import_archived_jobs(connection, archived_jobs)
                connection.commit()
            except Exception:
                connection.rollback()
                self._reload_metadata_unlocked()
                raise
            return {
                "chunks": inserted_chunks,
                "points": inserted_points,
                "archived_jobs": imported_jobs,
            }

    def compact_chunks(self, *, target_points: int = 10_000) -> dict[str, int]:
        """Rewrite many small import chunks into bounded sequential query chunks."""

        if not 100 <= target_points <= 100_000:
            raise ValueError("history compaction target is out of bounds")
        with self._lock:
            connection = self._connection_or_open()
            before = int(
                connection.execute("SELECT COUNT(*) FROM history_chunks").fetchone()[0]
            )
            connection.execute("BEGIN IMMEDIATE")
            try:
                connection.execute("DROP TABLE IF EXISTS history_chunks_compacted")
                connection.execute(
                    """
                    CREATE TABLE history_chunks_compacted (
                        chunk_id INTEGER PRIMARY KEY,
                        kind TEXT NOT NULL CHECK(kind IN ('node', 'job')),
                        series_id TEXT NOT NULL,
                        first_timestamp REAL NOT NULL,
                        last_timestamp REAL NOT NULL,
                        point_count INTEGER NOT NULL CHECK(point_count > 0),
                        payload BLOB NOT NULL,
                        source_id TEXT NOT NULL,
                        UNIQUE(kind, series_id, source_id)
                    )
                    """
                )
                series = list(
                    connection.execute(
                        """
                        SELECT kind, series_id
                        FROM history_chunks
                        GROUP BY kind, series_id
                        ORDER BY kind, series_id
                        """
                    )
                )
                for series_row in series:
                    kind = str(series_row["kind"])
                    series_id = str(series_row["series_id"])
                    buffer: list[dict[str, Any]] = []
                    ordinal = 0
                    rows = connection.execute(
                        """
                        SELECT payload FROM history_chunks
                        WHERE kind = ? AND series_id = ?
                        ORDER BY first_timestamp, chunk_id
                        """,
                        (kind, series_id),
                    )
                    for row in rows:
                        buffer.extend(_decode_points(row["payload"]))
                        while len(buffer) >= target_points:
                            ordinal += 1
                            self._insert_compacted_chunk(
                                connection,
                                kind,
                                series_id,
                                buffer[:target_points],
                                ordinal,
                            )
                            del buffer[:target_points]
                    if buffer:
                        ordinal += 1
                        self._insert_compacted_chunk(
                            connection, kind, series_id, buffer, ordinal
                        )
                connection.execute("DELETE FROM history_chunks")
                connection.execute(
                    """
                    INSERT INTO history_chunks(
                        kind, series_id, first_timestamp, last_timestamp,
                        point_count, payload, source_id
                    )
                    SELECT kind, series_id, first_timestamp, last_timestamp,
                           point_count, payload, source_id
                    FROM history_chunks_compacted ORDER BY chunk_id
                    """
                )
                connection.execute("DROP TABLE history_chunks_compacted")
                connection.commit()
            except Exception:
                connection.rollback()
                self._reload_metadata_unlocked()
                raise
            self._reload_metadata_unlocked()
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            connection.execute("VACUUM")
            after = int(
                connection.execute("SELECT COUNT(*) FROM history_chunks").fetchone()[0]
            )
            return {"before_chunks": before, "after_chunks": after}

    def get_node_history(
        self,
        node: str,
        *,
        points: int = 0,
        since: float = 0,
    ) -> list[dict[str, Any]]:
        with self._lock:
            return self._query_with_hot_unlocked(
                "node", node, points=points, since=since
            )

    def get_job_history(
        self,
        job_id: str,
        *,
        points: int = 0,
        since: float = 0,
    ) -> list[dict[str, Any]]:
        with self._lock:
            return self._query_with_hot_unlocked(
                "job", job_id, points=points, since=since
            )

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        """Return the locally indexed active/archive record for Host-owned fallbacks."""

        with self._lock:
            hot = self._hot_active.get(job_id) or self._hot_archived.get(job_id)
            result = dict(hot) if hot is not None else None
            connection = self._connection_or_open()
            for table in ("active_jobs", "archived_jobs"):
                row = connection.execute(
                    f"SELECT payload FROM {table} WHERE job_id = ?",
                    (job_id,),
                ).fetchone()
                if row is not None:
                    previous = _decode_job(row["payload"])
                    if result is None:
                        return previous
                    _retain_log_paths(result, previous)
                    return result
            return result

    def job_manifest(self, job_id: str, *, since: float = 0) -> dict[str, Any]:
        """Describe one exact local query before transferring its JSON payload."""

        with self._lock:
            connection = self._connection_or_open()
            # Metadata is covered by the index. Only a chunk straddling the
            # requested boundary needs its compressed payload, never all jobs.
            rows = connection.execute(
                """
                SELECT chunk_id, first_timestamp, last_timestamp, point_count
                FROM history_chunks INDEXED BY history_chunks_metadata
                WHERE kind = 'job' AND series_id = ? AND last_timestamp >= ?
                """,
                (job_id, since),
            )
            total_points = 0
            stored_chunks = 0
            first_timestamp: float | None = None
            last_timestamp: float | None = None
            for row in rows:
                stored_chunks += 1
                row_first = float(row["first_timestamp"])
                row_last = float(row["last_timestamp"])
                if row_first >= since:
                    count = int(row["point_count"])
                    selected_first = row_first
                    selected_last = row_last
                else:
                    timestamps = [
                        _point_timestamp(point)
                        for point in _decode_points(
                            self._chunk_payload_unlocked(int(row["chunk_id"]))
                        )
                        if _point_timestamp(point) >= since
                    ]
                    count = len(timestamps)
                    if not timestamps:
                        continue
                    selected_first = min(timestamps)
                    selected_last = max(timestamps)
                total_points += count
                first_timestamp = (
                    selected_first
                    if first_timestamp is None
                    else min(first_timestamp, selected_first)
                )
                last_timestamp = (
                    selected_last
                    if last_timestamp is None
                    else max(last_timestamp, selected_last)
                )

            hot_points = [
                _point_timestamp(point)
                for point in self._hot_jobs.get(job_id, ())
                if _point_timestamp(point) >= since
            ]
            if hot_points:
                total_points += len(hot_points)
                hot_first = min(hot_points)
                hot_last = max(hot_points)
                first_timestamp = (
                    hot_first if first_timestamp is None else min(first_timestamp, hot_first)
                )
                last_timestamp = (
                    hot_last if last_timestamp is None else max(last_timestamp, hot_last)
                )

            durable_coverage_start = self._totals["job"]["first_timestamp"]
            hot_coverage = [
                _point_timestamp(point)
                for values in self._hot_jobs.values()
                for point in values
            ]
            history_coverage_start = durable_coverage_start
            if hot_coverage:
                history_coverage_start = (
                    min(hot_coverage)
                    if history_coverage_start is None
                    else min(history_coverage_start, min(hot_coverage))
                )

            archived = self.get_job(job_id)
            unavailable_reason: str | None = None
            if total_points == 0:
                end_timestamp = (
                    _number(archived.get("end_timestamp"), default=0)
                    if archived is not None
                    else 0
                )
                unavailable_reason = (
                    "before_metric_coverage"
                    if history_coverage_start is not None
                    and end_timestamp > 0
                    and end_timestamp < history_coverage_start
                    else "no_samples_recorded"
                )
            return {
                "job_id": job_id,
                "requested_since": since,
                "total_points": total_points,
                "stored_chunks": stored_chunks,
                "first_timestamp": first_timestamp,
                "last_timestamp": last_timestamp,
                "history_coverage_start": history_coverage_start,
                "archived": archived,
                "unavailable_reason": unavailable_reason,
            }

    def get_history_batch(
        self,
        node: str | None,
        job_ids: list[str],
        *,
        points: int,
        since: float,
    ) -> dict[str, Any]:
        with self._lock:
            node_result = (
                None
                if node is None
                else {
                    "node": node,
                    "data": self._query_with_hot_unlocked(
                        "node", node, points=points, since=since
                    ),
                }
            )
            jobs: list[dict[str, Any]] = []
            query_points = len(node_result["data"]) if node_result is not None else 0
            for job_id in job_ids:
                job = {
                    "job_id": job_id,
                    "data": self._query_with_hot_unlocked(
                        "job", job_id, points=points, since=since
                    ),
                }
                query_points += len(job["data"])
                _check_query_size(query_points)
                jobs.append(job)
            return {
                "node": node_result,
                "jobs": jobs,
                "points": points,
                "since": since,
            }

    def archived_jobs_payload(
        self,
        *,
        limit: int,
        history_track_users: str,
    ) -> dict[str, Any]:
        tracked_users = {
            user.strip() for user in history_track_users.split(",") if user.strip()
        }
        if not tracked_users:
            return {"jobs": [], "total": 0, "limit": limit, "tracked_users": []}
        with self._lock:
            connection = self._connection_or_open()
            overrides = {**self._hot_archived, **self._hot_active}
            parameters = sorted(tracked_users)
            where = f"{_ARCHIVE_USER_SQL} IN ({','.join('?' for _ in parameters)})"
            if overrides:
                where += f" AND job_id NOT IN ({','.join('?' for _ in overrides)})"
                parameters.extend(overrides)
            total = int(connection.execute(
                f"SELECT COUNT(*) FROM archived_jobs WHERE {where}", parameters
            ).fetchone()[0])
            # Filter/order/limit on the small indexed archive metadata; do not
            # JSON-decode every historical task to display the first 100 rows.
            order = f"{_ARCHIVE_ACTIVE_SQL} DESC, end_timestamp DESC, CAST(job_id AS INTEGER) DESC"
            sql = f"SELECT job_id, payload FROM archived_jobs WHERE {where} ORDER BY {order}"
            query_parameters: list[Any] = list(parameters)
            if limit > 0:
                sql += " LIMIT ?"
                query_parameters.append(limit)
            jobs = {
                str(row["job_id"]): _decode_job(row["payload"])
                for row in connection.execute(sql, query_parameters)
            }
            for job_id, job in overrides.items():
                if str(job.get("user", "")).strip() in tracked_users:
                    jobs[job_id] = dict(job)
                    total += 1
        ordered = sorted(jobs.values(), key=_history_sort_key, reverse=True)
        return {
            "jobs": ordered if limit == 0 else ordered[:limit],
            "total": total,
            "limit": limit,
            "tracked_users": sorted(tracked_users),
        }

    def archived_usage_payload(self, selection: UsageRange | UsageGranularity) -> dict[str, Any]:
        """Aggregate the durable archive independently of current tracking settings."""

        with self._lock:
            connection = self._connection_or_open()
            owners = (
                str(row[0]).strip()
                for row in connection.execute(
                    f"SELECT DISTINCT {_ARCHIVE_USER_SQL} FROM archived_jobs "
                    "WHERE json_type(payload, '$.user') = 'text'"
                )
            )
            archive_granularity: UsageGranularity | None = None
            period: UsageRange | None
            if isinstance(selection, UsageRange):
                period = selection
                rows = connection.execute(
                    """
                    SELECT job_id, end_timestamp, payload FROM archived_jobs
                    WHERE end_timestamp > MAX(?, 0)
                    UNION ALL
                    SELECT job_id, end_timestamp, payload FROM archived_jobs
                    WHERE end_timestamp <= 0
                    """,
                    (period.start_timestamp,),
                )
            else:
                archive_granularity = selection
                period = UsageRange.from_archive(
                    selection,
                    (
                        (row[0], row[1], row[2])
                        for row in connection.execute(
                            """
                            SELECT end_timestamp, json_extract(payload, '$.start_time'),
                                   json_extract(payload, '$.time_used') FROM archived_jobs
                            """
                        )
                    ),
                )
                rows = connection.execute(
                    "SELECT job_id, end_timestamp, payload FROM archived_jobs"
                )
            return aggregate_usage(
                period,
                owners,
                (
                    (row["job_id"], row["end_timestamp"], _decode_job(row["payload"]))
                    for row in rows
                ),
                archive_granularity=archive_granularity,
            )

    def stats(self) -> dict[str, Any]:
        with self._lock:
            connection = self._connection_or_open()
            result: dict[str, Any] = {}
            for kind in ("node", "job"):
                row = self._totals[kind]
                result[f"{kind}_series"] = int(row["series"])
                hot = self._hot_nodes if kind == "node" else self._hot_jobs
                result[f"{kind}_points"] = int(row["points"]) + sum(
                    len(values) for values in hot.values()
                )
            result["archived_jobs"] = int(
                connection.execute("SELECT COUNT(*) FROM archived_jobs").fetchone()[0]
            )
            result["applied_epochs"] = int(
                connection.execute("SELECT COUNT(*) FROM applied_streams").fetchone()[0]
            )
            result["chunk_count"] = sum(row["chunks"] for row in self._totals.values())
            result["hot_points"] = sum(
                len(values) for values in (*self._hot_nodes.values(), *self._hot_jobs.values())
            )
            first = [row["first_timestamp"] for row in self._totals.values()
                     if row["first_timestamp"] is not None]
            last = [row["last_timestamp"] for row in self._totals.values()
                    if row["last_timestamp"] is not None]
            result["first_timestamp"] = min(first) if first else None
            result["last_timestamp"] = max(last) if last else None
            result["database_bytes"] = self._database_bytes_unlocked()
            cache = self._chunks.stats()
            result["chunk_cache"] = {
                "entries": cache.entries,
                "bytes": cache.bytes,
                "max_bytes": cache.high_watermark_bytes,
            }
            return result

    def clear_query_cache(self) -> int:
        """Evict derived payload bytes; authoritative history is untouched."""
        with self._lock:
            return self._chunks.clear()

    def _database_bytes_unlocked(self) -> int:
        if self.database_path is None:
            return 0
        path = Path(self.database_path)
        return sum(
            candidate.stat().st_size
            for candidate in (path, Path(f"{path}-wal"), Path(f"{path}-shm"))
            if candidate.exists()
        )

    def _connection_or_open(self) -> sqlite3.Connection:
        if self._connection is None:
            self.open()
        if self._connection is None:  # pragma: no cover - defensive invariant
            raise RuntimeError("history projection is not open")
        return self._connection

    def _create_schema(self) -> None:
        connection = self._connection_or_open()
        version = int(connection.execute("PRAGMA user_version").fetchone()[0])
        if version not in (0, _SCHEMA_VERSION):
            raise HistoryProjectionError(
                f"unsupported history projection schema version {version}"
            )
        connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS history_chunks (
                chunk_id INTEGER PRIMARY KEY,
                kind TEXT NOT NULL CHECK(kind IN ('node', 'job')),
                series_id TEXT NOT NULL,
                first_timestamp REAL NOT NULL,
                last_timestamp REAL NOT NULL,
                point_count INTEGER NOT NULL CHECK(point_count > 0),
                payload BLOB NOT NULL,
                source_id TEXT NOT NULL,
                UNIQUE(kind, series_id, source_id)
            );
            CREATE INDEX IF NOT EXISTS history_chunks_tail
                ON history_chunks(kind, series_id, last_timestamp DESC, chunk_id DESC);
            CREATE INDEX IF NOT EXISTS history_chunks_metadata
                ON history_chunks(kind, series_id, last_timestamp DESC, chunk_id DESC,
                                  first_timestamp, point_count);
            CREATE TABLE IF NOT EXISTS archived_jobs (
                job_id TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                end_timestamp REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS archived_jobs_end
                ON archived_jobs(end_timestamp DESC, job_id DESC);
            CREATE TABLE IF NOT EXISTS active_jobs (
                job_id TEXT PRIMARY KEY,
                payload TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS applied_streams (
                dataset_id TEXT NOT NULL,
                stream_epoch TEXT NOT NULL,
                sequence BLOB NOT NULL
                    CHECK(typeof(sequence) = 'blob' AND length(sequence) = 8),
                PRIMARY KEY(dataset_id, stream_epoch)
            );
            """
        )
        connection.execute(
            "CREATE INDEX IF NOT EXISTS archived_jobs_user_order ON archived_jobs("
            f"{_ARCHIVE_USER_SQL}, {_ARCHIVE_ACTIVE_SQL} DESC, "
            "end_timestamp DESC, CAST(job_id AS INTEGER) DESC)"
        )
        connection.execute(f"PRAGMA user_version = {_SCHEMA_VERSION}")

    def _reload_metadata_unlocked(self) -> None:
        """Rebuild tiny RAM summaries from the covering index once at startup.

        No new durable format: old releases can still open the database. Rollback,
        explicit rebuild and compaction invalidate both summaries and payload IDs.
        """
        self._chunks.clear()
        self._totals = {
            kind: {"series": 0, "points": 0, "chunks": 0,
                   "first_timestamp": None, "last_timestamp": None}
            for kind in ("node", "job")
        }
        for row in self._connection_or_open().execute(
            """
            SELECT kind, series_id, COUNT(*) AS chunks, SUM(point_count) AS points,
                   MIN(first_timestamp) AS first_timestamp,
                   MAX(last_timestamp) AS last_timestamp
            FROM history_chunks INDEXED BY history_chunks_metadata
            GROUP BY kind, series_id
            """
        ):
            self._record_metadata_unlocked(
                str(row["kind"]),
                chunks=int(row["chunks"]), points=int(row["points"]),
                first=float(row["first_timestamp"]), last=float(row["last_timestamp"]),
            )

    def _record_metadata_unlocked(
        self, kind: str, *, chunks: int, points: int,
        first: float, last: float, new_series: bool = True,
    ) -> None:
        total = self._totals[kind]
        if new_series:
            total["series"] += 1
        total["chunks"] += chunks
        total["points"] += points
        previous_first = total["first_timestamp"]
        previous_last = total["last_timestamp"]
        total["first_timestamp"] = first if previous_first is None else min(previous_first, first)
        total["last_timestamp"] = last if previous_last is None else max(previous_last, last)

    def _chunk_payload_unlocked(self, chunk_id: int) -> bytes:
        payload = self._chunks.get(chunk_id)
        if payload is None:
            row = self._connection_or_open().execute(
                "SELECT payload FROM history_chunks WHERE chunk_id = ?", (chunk_id,)
            ).fetchone()
            if row is None:
                raise HistoryProjectionError("history chunk disappeared during read")
            payload = bytes(row["payload"])
            self._chunks.put(chunk_id, payload, weight_bytes=len(payload) + 256)
        return payload

    def _apply_unlocked(
        self,
        connection: sqlite3.Connection,
        records: list[EventRecord],
    ) -> None:
        applied = {
            (
                str(row["dataset_id"]),
                str(row["stream_epoch"]),
            ): _blob_to_u64(row["sequence"])
            for row in connection.execute(
                "SELECT dataset_id, stream_epoch, sequence FROM applied_streams"
            )
        }
        accepted: list[EventRecord] = []
        seen = dict(applied)
        for record in records:
            stream = (record.cursor.dataset_id, record.cursor.stream_epoch)
            if record.cursor.sequence <= seen.get(stream, -1):
                continue
            seen[stream] = record.cursor.sequence
            accepted.append(record)
        if not accepted:
            return

        grouped: dict[
            tuple[str, str, str, str], tuple[list[dict[str, Any]], list[int]]
        ] = {}
        active = self._load_job_table(connection, "active_jobs")
        archive_updates: dict[str, dict[str, Any]] = {}
        archive_deletes: set[str] = set()
        touched_streams: set[tuple[str, str]] = set()
        for record in accepted:
            stream = (record.cursor.dataset_id, record.cursor.stream_epoch)
            touched_streams.add(stream)
            if record.name != "cluster_snapshot":
                continue
            snapshot, history = _sample_payload(record.payload)
            for kind, field in (("node", "nodes"), ("job", "jobs")):
                values = _mapping(history.get(field), f"history {field}")
                for key, point in values.items():
                    group_key = (*stream, kind, str(key))
                    bucket, sequences = grouped.setdefault(group_key, ([], []))
                    bucket.append(dict(_mapping(point, f"{kind} history point {key}")))
                    sequences.append(record.cursor.sequence)
            _apply_job_lifecycle(
                snapshot,
                active=active,
                archive_updates=archive_updates,
                archive_deletes=archive_deletes,
            )

        for (dataset_id, stream_epoch, kind, series_id), (
            points,
            sequences,
        ) in grouped.items():
            source_id = (
                f"stream:{dataset_id}:{stream_epoch}:{min(sequences)}-{max(sequences)}"
            )
            self._insert_chunk(
                connection,
                kind=kind,
                series_id=series_id,
                points=points,
                source_id=source_id,
            )
        for job_id in archive_deletes:
            connection.execute("DELETE FROM archived_jobs WHERE job_id = ?", (job_id,))
        for job_id, job in archive_updates.items():
            self._upsert_archived_job(connection, job_id, job)
        connection.execute("DELETE FROM active_jobs")
        connection.executemany(
            "INSERT INTO active_jobs(job_id, payload) VALUES (?, ?)",
            ((job_id, _encode_job(job)) for job_id, job in active.items()),
        )
        connection.executemany(
            """
            INSERT INTO applied_streams(dataset_id, stream_epoch, sequence)
            VALUES (?, ?, ?)
            ON CONFLICT(dataset_id, stream_epoch)
            DO UPDATE SET sequence = excluded.sequence
            """,
            (
                (
                    dataset_id,
                    stream_epoch,
                    _u64_to_blob(seen[(dataset_id, stream_epoch)]),
                )
                for dataset_id, stream_epoch in touched_streams
            ),
        )

    def _insert_chunk(
        self,
        connection: sqlite3.Connection,
        *,
        kind: str,
        series_id: str,
        points: list[dict[str, Any]],
        source_id: str,
    ) -> bool:
        if kind not in {"node", "job"} or not series_id or not source_id or not points:
            raise HistoryProjectionError("history chunk identity is invalid")
        copied = [dict(_mapping(point, "history point")) for point in points]
        try:
            copied.sort(key=lambda point: float(point["t"]))
            first_timestamp = float(copied[0]["t"])
            last_timestamp = float(copied[-1]["t"])
        except (KeyError, TypeError, ValueError) as exc:
            raise HistoryProjectionError("history point has no valid timestamp") from exc
        payload = _encode_points(copied)
        cursor = connection.execute(
            """
            INSERT OR IGNORE INTO history_chunks(
                kind, series_id, first_timestamp, last_timestamp,
                point_count, payload, source_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                kind,
                series_id,
                first_timestamp,
                last_timestamp,
                len(copied),
                payload,
                source_id,
            ),
        )
        if cursor.rowcount != 1:
            return False
        # A two-entry index probe detects the first chunk without retaining an
        # ever-growing Python set of historical task IDs.
        new_series = connection.execute(
            "SELECT 1 FROM history_chunks INDEXED BY history_chunks_metadata "
            "WHERE kind = ? AND series_id = ? LIMIT 1 OFFSET 1",
            (kind, series_id),
        ).fetchone() is None
        self._record_metadata_unlocked(
            kind, chunks=1, points=len(copied),
            first=first_timestamp, last=last_timestamp, new_series=new_series,
        )
        # Write through all newly durable series, including every running task.
        # Keep compressed immutable bytes, not millions of Python point objects.
        chunk_id = cursor.lastrowid
        if chunk_id is None:  # pragma: no cover - INSERT always assigns a rowid
            raise HistoryProjectionError("history chunk insert has no rowid")
        self._chunks.put(chunk_id, payload, weight_bytes=len(payload) + 256)
        return True

    @staticmethod
    def _insert_compacted_chunk(
        connection: sqlite3.Connection,
        kind: str,
        series_id: str,
        points: list[dict[str, Any]],
        ordinal: int,
    ) -> None:
        points.sort(key=_point_timestamp)
        connection.execute(
            """
            INSERT INTO history_chunks_compacted(
                kind, series_id, first_timestamp, last_timestamp,
                point_count, payload, source_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                kind,
                series_id,
                _point_timestamp(points[0]),
                _point_timestamp(points[-1]),
                len(points),
                _encode_points(points),
                f"compact:{kind}:{series_id}:{ordinal}",
            ),
        )

    def _query_unlocked(
        self,
        kind: str,
        series_id: str,
        *,
        points: int,
        since: float,
    ) -> list[dict[str, Any]]:
        connection = self._connection_or_open()
        rows = connection.execute(
            """
            SELECT chunk_id, last_timestamp
            FROM history_chunks INDEXED BY history_chunks_metadata
            WHERE kind = ? AND series_id = ? AND last_timestamp >= ?
            ORDER BY last_timestamp DESC, chunk_id DESC
            """,
            (kind, series_id, since),
        )
        selected: list[dict[str, Any]] = []
        cutoff: float | None = None
        for row in rows:
            if cutoff is not None and float(row["last_timestamp"]) < cutoff:
                break
            for point in _decode_points(self._chunk_payload_unlocked(int(row["chunk_id"]))):
                timestamp = _point_timestamp(point)
                if timestamp >= since:
                    selected.append(point)
            _check_query_size(len(selected))
            if points > 0 and len(selected) >= points:
                timestamps = sorted(
                    (_point_timestamp(point) for point in selected), reverse=True
                )
                cutoff = timestamps[points - 1]
        selected.sort(key=_point_timestamp)
        return selected[-points:] if points > 0 else selected

    def _query_with_hot_unlocked(
        self,
        kind: str,
        series_id: str,
        *,
        points: int,
        since: float,
    ) -> list[dict[str, Any]]:
        selected = self._query_unlocked(kind, series_id, points=points, since=since)
        hot = self._hot_nodes if kind == "node" else self._hot_jobs
        selected.extend(
            dict(point)
            for point in hot.get(series_id, ())
            if _point_timestamp(point) >= since
        )
        _check_query_size(len(selected))
        selected.sort(key=_point_timestamp)
        if len(selected) > 1:
            first = _point_timestamp(selected[0])
            last = _point_timestamp(selected[-1])
            selected.extend(
                {"t": (start + end) / 2, "_gap": True, "_gap_reason": reason}
                for start, end, reason in self._gap_intervals
                if first <= start <= end <= last
            )
            selected.sort(key=_point_timestamp)
        selected = selected[-points:] if points > 0 else selected
        _check_query_size(len(selected))
        return selected

    def _rebuild_hot_unlocked(self) -> None:
        connection = self._connection_or_open()
        records = list(self._hot_records)
        self._clear_hot_unlocked(keep_records=True)
        self._hot_records = records
        self._hot_cursors = {
            (
                record.cursor.dataset_id,
                record.cursor.stream_epoch,
                record.cursor.sequence,
            )
            for record in records
        }
        self._hot_active = self._load_job_table(connection, "active_jobs")
        for record in records:
            self._preview_record_unlocked(record)

    def _clear_hot_unlocked(self, *, keep_records: bool = False) -> None:
        if not keep_records:
            self._hot_records.clear()
            self._hot_cursors.clear()
        self._hot_nodes.clear()
        self._hot_jobs.clear()
        self._hot_archived.clear()
        self._hot_active.clear()

    def _preview_record_unlocked(self, record: EventRecord) -> None:
        if record.name != "cluster_snapshot":
            return
        snapshot, history = _sample_payload(record.payload)
        for key, point in _mapping(history.get("nodes"), "history nodes").items():
            self._hot_nodes.setdefault(str(key), []).append(
                dict(_mapping(point, f"node history point {key}"))
            )
        for key, point in _mapping(history.get("jobs"), "history jobs").items():
            self._hot_jobs.setdefault(str(key), []).append(
                dict(_mapping(point, f"job history point {key}"))
            )
        archive_deletes: set[str] = set()
        _apply_job_lifecycle(
            snapshot,
            active=self._hot_active,
            archive_updates=self._hot_archived,
            archive_deletes=archive_deletes,
        )
        for job_id in archive_deletes:
            self._hot_archived.pop(job_id, None)

    @staticmethod
    def _load_job_table(
        connection: sqlite3.Connection, table: str
    ) -> dict[str, dict[str, Any]]:
        return {
            str(row["job_id"]): _decode_job(row["payload"])
            for row in connection.execute(f"SELECT job_id, payload FROM {table}")
        }

    def _import_archived_jobs(
        self,
        connection: sqlite3.Connection,
        archived_jobs: Mapping[str, object],
    ) -> int:
        imported = 0
        for raw_job_id, raw_entry in archived_jobs.items():
            entry = _mapping(raw_entry, f"archived job {raw_job_id}")
            job = dict(_mapping(entry.get("job"), f"archived job payload {raw_job_id}"))
            job_id = str(job.get("job_id") or raw_job_id)
            if not job_id:
                raise HistoryProjectionError("archived job has no job_id")
            end_timestamp = _number(entry.get("end_time"), default=0)
            job["job_id"] = job_id
            job["end_timestamp"] = end_timestamp
            job["end_time"] = _full_end_time(end_timestamp)
            self._upsert_archived_job(connection, job_id, job)
            imported += 1
        return imported

    @staticmethod
    def _upsert_archived_job(
        connection: sqlite3.Connection,
        job_id: str,
        job: Mapping[str, Any],
    ) -> None:
        end_timestamp = _number(job.get("end_timestamp"), default=0)
        previous = connection.execute(
            "SELECT payload FROM archived_jobs WHERE job_id = ?", (job_id,)
        ).fetchone()
        job = dict(job)
        if previous is not None:
            _retain_log_paths(job, _decode_job(previous["payload"]))
        connection.execute(
            """
            INSERT INTO archived_jobs(job_id, payload, end_timestamp)
            VALUES (?, ?, ?)
            ON CONFLICT(job_id) DO UPDATE SET
                payload = excluded.payload,
                end_timestamp = excluded.end_timestamp
            """,
            (job_id, _encode_job(job), end_timestamp),
        )


def _sample_payload(
    payload: Mapping[str, Any],
) -> tuple[Mapping[str, Any], Mapping[str, Any]]:
    if payload.get("format") != _SAMPLE_FORMAT:
        raise HistoryProjectionError("unsupported cluster history sample format")
    return (
        _mapping(payload.get("snapshot"), "history sample snapshot"),
        _mapping(payload.get("history"), "history sample delta"),
    )


def _apply_job_lifecycle(
    snapshot: Mapping[str, Any],
    *,
    active: dict[str, dict[str, Any]],
    archive_updates: dict[str, dict[str, Any]],
    archive_deletes: set[str],
) -> None:
    timestamp = _number(snapshot.get("timestamp"), default=0)
    raw_jobs = snapshot.get("jobs", [])
    if not isinstance(raw_jobs, list):
        raise HistoryProjectionError("snapshot jobs must be a list")
    current: dict[str, dict[str, Any]] = {}
    finished: dict[str, dict[str, Any]] = {}
    for value in raw_jobs:
        job = dict(_mapping(value, "snapshot job"))
        job_id = str(job.get("job_id", ""))
        if not job_id:
            raise HistoryProjectionError("snapshot job has no job_id")
        _retain_log_paths(job, active.get(job_id) or archive_updates.get(job_id) or {})
        if str(job.get("state", "")) in _ACTIVE_STATES:
            job["end_time"] = ""
            job["end_timestamp"] = 0
            current[job_id] = job
        else:
            end_timestamp = _number(job.get("end_timestamp"), default=timestamp)
            job["end_timestamp"] = end_timestamp
            job["end_time"] = _full_end_time(end_timestamp)
            finished[job_id] = job
    for job_id, previous in active.items():
        if job_id in current or job_id in finished:
            continue
        archived = dict(previous)
        archived["state"] = "COMPLETED"
        archived["end_timestamp"] = timestamp
        archived["end_time"] = _full_end_time(timestamp)
        finished[job_id] = archived
    archive_updates.update(finished)
    archive_deletes.update(current)
    active.clear()
    active.update(current)


def _retain_log_paths(job: dict[str, Any], previous: Mapping[str, Any]) -> None:
    if any(
        job.get(key) and previous.get(key) and job[key] != previous[key]
        for key in ("submit_time", "name", "user")
    ):
        return
    for key in ("stdout_path", "stderr_path"):
        if not job.get(key) and previous.get(key):
            job[key] = previous[key]


def _mapping(value: object, name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping) or any(not isinstance(key, str) for key in value):
        raise HistoryProjectionError(f"{name} must be a string-keyed mapping")
    return value


def _number(value: object, *, default: float) -> float:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise HistoryProjectionError("history numeric value is invalid")
    return float(value)


def _point_timestamp(point: Mapping[str, Any]) -> float:
    try:
        return float(point["t"])
    except (KeyError, TypeError, ValueError) as exc:
        raise HistoryProjectionError("history point has no valid timestamp") from exc


def _check_query_size(points: int) -> None:
    if points > _MAX_QUERY_POINTS:
        raise HistoryQueryTooLarge(
            f"历史查询超过单次 {_MAX_QUERY_POINTS:,} 点上限。请缩短时间范围。"
        )


def _encode_job(job: Mapping[str, Any]) -> str:
    return json.dumps(dict(job), ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _decode_job(payload: str) -> dict[str, Any]:
    value = json.loads(payload)
    if not isinstance(value, dict):
        raise HistoryProjectionError("stored job payload is invalid")
    return value


def _encode_points(points: list[dict[str, Any]]) -> bytes:
    return _COMPRESSOR.compress(canonical_pack(points))


def _decode_points(payload: bytes) -> list[dict[str, Any]]:
    decoded = canonical_unpack(_DECOMPRESSOR.decompress(payload))
    if not isinstance(decoded, list):
        raise HistoryProjectionError("history chunk payload is invalid")
    return [dict(_mapping(value, "history point")) for value in decoded]


def _full_end_time(timestamp: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(timestamp)) if timestamp > 0 else ""


def _history_sort_key(item: Mapping[str, Any]) -> tuple[int, float, int]:
    raw_job_id = str(item.get("job_id", "0")).split("_", 1)[0]
    try:
        numeric_job_id = int(raw_job_id)
    except ValueError:
        numeric_job_id = 0
    return (
        1 if item.get("state") in _ACTIVE_STATES else 0,
        _number(item.get("end_timestamp"), default=0),
        numeric_job_id,
    )


def _u64_to_blob(value: int) -> bytes:
    if not 0 <= value < (1 << 64):
        raise HistoryProjectionError("history cursor is outside uint64 range")
    return value.to_bytes(8, byteorder="big", signed=False)


def _blob_to_u64(value: object) -> int:
    if not isinstance(value, bytes) or len(value) != 8:
        raise HistoryProjectionError("stored history cursor is invalid")
    return int.from_bytes(value, byteorder="big", signed=False)
