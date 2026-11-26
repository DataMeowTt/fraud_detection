"""Per-data-file statistics of decision_transactions, read from the Iceberg metadata (no Athena query, no data scan):
row count and min/max of event_time (simulated clock) and produced_at (real clock, the partition column).

Manifests never change once written, so each one is read once and cached by path; refresh() only reads the manifest
list of the current snapshot plus manifests added since (one per Flink checkpoint). Refreshed at most every 60s.
"""
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from pyiceberg.catalog import load_catalog
from pyiceberg.conversions import from_bytes
from pyiceberg.manifest import ManifestContent

from athena import AWS_REGION, DB

REFRESH_SECONDS = 60
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True)
class FileStats:
    records: int
    event_min: datetime
    event_max: datetime
    produced_min: datetime
    produced_max: datetime


class TableStats:
    def __init__(self, table: str):
        self.table_name = f"{DB}.{table}"
        self.table = None
        self.by_manifest: dict[str, list[FileStats]] = {}
        self.current: list[FileStats] = []
        self.loaded_at = 0.0
        self.lock = threading.Lock()

    def files(self) -> list[FileStats]:
        with self.lock:
            if time.monotonic() - self.loaded_at >= REFRESH_SECONDS:
                self.refresh()
                self.loaded_at = time.monotonic()
            return self.current

    def refresh(self) -> None:
        if self.table is None:
            catalog = load_catalog("glue", type="glue", **{"glue.region": AWS_REGION, "s3.region": AWS_REGION})
            self.table = catalog.load_table(self.table_name)
        else:
            self.table.refresh()
        snapshot = self.table.current_snapshot()
        if snapshot is None:
            self.current = []
            return
        schema, io = self.table.schema(), self.table.io
        columns = {name: schema.find_field(name) for name in ("event_time", "produced_at")}
        manifests = [m for m in snapshot.manifests(io) if m.content == ManifestContent.DATA]
        for m in manifests:
            if m.manifest_path not in self.by_manifest:
                self.by_manifest[m.manifest_path] = [
                    self.file_stats(e.data_file, columns) for e in m.fetch_manifest_entry(io, discard_deleted=True)]
        live = {m.manifest_path for m in manifests}
        self.by_manifest = {p: s for p, s in self.by_manifest.items() if p in live}
        self.current = [f for p in live for f in self.by_manifest[p]]

    @staticmethod
    def file_stats(data_file, columns) -> FileStats:
        def bound(bounds, name):
            field = columns[name]
            micros = from_bytes(field.field_type, bounds[field.field_id])
            return EPOCH + timedelta(microseconds=micros)

        return FileStats(
            records=data_file.record_count,
            event_min=bound(data_file.lower_bounds, "event_time"),
            event_max=bound(data_file.upper_bounds, "event_time"),
            produced_min=bound(data_file.lower_bounds, "produced_at"),
            produced_max=bound(data_file.upper_bounds, "produced_at"),
        )


decisions = TableStats("decision_transactions")
