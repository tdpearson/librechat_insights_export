"""Parquet table writing, manifest generation, and atomic run publishing."""

from __future__ import annotations

import json
import os
import shutil
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Iterator, Mapping

import pyarrow as pa
import pyarrow.parquet as pq
from apache_beam.io.parquetio import WriteToParquet

from librechat_capture import schemas
from librechat_capture.config import DEFAULT_PARQUET_CODEC, ensure_utc, isoformat_utc

SCHEMA_VERSION = "1.0"
HASH_ALGORITHM = "HMAC-SHA256"
MANIFEST_FILENAME = "manifest.json"


@dataclass(frozen=True)
class RunPaths:
    output_dir: Path
    run_id: str
    staging: Path
    final: Path


def prepare_run(output_dir: str | os.PathLike[str], run_id: str) -> RunPaths:
    """Create a unique sibling staging directory, refusing existing final runs."""
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    final = out / run_id
    if final.exists():
        raise FileExistsError(
            f"Run directory already exists: {final}. Choose a different --run_id or --output_dir."
        )

    pid = os.getpid()
    base_name = f".tmp-{run_id}-{pid}"
    counter = 0
    while True:
        name = base_name if counter == 0 else f"{base_name}-{counter}"
        staging = out / name
        try:
            staging.mkdir(parents=False, exist_ok=False)
            break
        except FileExistsError:
            counter += 1
    return RunPaths(output_dir=out, run_id=run_id, staging=staging, final=final)


def cleanup_staging(staging: str | os.PathLike[str] | None) -> None:
    """Best-effort removal of a staging directory."""
    if staging is None:
        return
    shutil.rmtree(staging, ignore_errors=True)


@contextmanager
def staged_run(output_dir: str | os.PathLike[str], run_id: str) -> Iterator[RunPaths]:
    """Prepare a staging directory and remove it if the block raises."""
    paths = prepare_run(output_dir, run_id)
    try:
        yield paths
    except BaseException:
        cleanup_staging(paths.staging)
        raise


def table_directory(staging: str | os.PathLike[str], table_name: str) -> Path:
    return Path(staging) / table_name


def write_table_to_parquet(
    pcoll,
    staging: str | os.PathLike[str],
    table_name: str,
    *,
    schema: pa.Schema | None = None,
    codec: str = DEFAULT_PARQUET_CODEC,
    num_shards: int = 0,
):
    """Attach a WriteToParquet sink using the table's explicit schema and codec."""
    arrow_schema = schema if schema is not None else schemas.get_schema(table_name)
    directory = table_directory(staging, table_name)
    directory.mkdir(parents=True, exist_ok=True)
    return pcoll | f"Write {table_name}" >> WriteToParquet(
        file_path_prefix=str(directory / "part"),
        schema=arrow_schema,
        file_name_suffix=".parquet",
        codec=codec,
        num_shards=num_shards,
    )


def parquet_files_for_table(staging: str | os.PathLike[str], table_name: str) -> list[Path]:
    directory = table_directory(staging, table_name)
    if not directory.is_dir():
        return []
    return sorted(path for path in directory.rglob("*.parquet") if path.is_file())


def count_parquet_rows(path: str | os.PathLike[str]) -> int:
    """Count rows using Parquet file metadata (supports a file or directory)."""
    target = Path(path)
    if target.is_dir():
        files = sorted(p for p in target.rglob("*.parquet") if p.is_file())
        return sum(int(pq.ParquetFile(str(p)).metadata.num_rows) for p in files)
    if not target.exists():
        return 0
    return int(pq.ParquetFile(str(target)).metadata.num_rows)


def write_empty_table(
    staging: str | os.PathLike[str],
    table_name: str,
    *,
    schema: pa.Schema | None = None,
    codec: str = DEFAULT_PARQUET_CODEC,
) -> Path:
    """Write a zero-row Parquet file matching the table schema."""
    arrow_schema = schema if schema is not None else schemas.get_schema(table_name)
    directory = table_directory(staging, table_name)
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / "part-00000-of-00001.parquet"
    empty_table = pa.Table.from_pylist([], schema=arrow_schema)
    compression = None if str(codec).lower() == "none" else codec
    pq.write_table(empty_table, str(target), compression=compression)
    return target


def ensure_table_files(
    staging: str | os.PathLike[str],
    table_names: Iterable[str],
    *,
    codec: str = DEFAULT_PARQUET_CODEC,
) -> None:
    """Ensure every non-skipped table has at least one Parquet file with its schema."""
    for table_name in table_names:
        if not parquet_files_for_table(staging, table_name):
            write_empty_table(staging, table_name, codec=codec)


def build_manifest(
    staging: str | os.PathLike[str],
    *,
    run_id: str,
    generated_at: datetime,
    start: datetime,
    end: datetime,
    database: str,
    collections_read: Iterable[str],
    optional_collections_present: Mapping[str, bool] | Iterable[str],
    skipped_tables: Mapping[str, str] | None = None,
    notes: Iterable[str] = (),
    tables: Iterable[str] = schemas.TABLE_ORDER,
    schema_version: str = SCHEMA_VERSION,
    hash_algorithm: str = HASH_ALGORITHM,
) -> dict:
    """Build a manifest with row counts derived from staged Parquet metadata."""
    skipped = dict(skipped_tables or {})
    if isinstance(optional_collections_present, Mapping):
        optional_present: dict | list = {
            str(key): bool(value) for key, value in optional_collections_present.items()
        }
    else:
        optional_present = list(optional_collections_present)

    table_entries = []
    for table_name in tables:
        if table_name in skipped:
            table_entries.append({
                "name": table_name,
                "row_count": 0,
                "skipped": True,
                "reason": skipped[table_name],
            })
        else:
            table_entries.append({
                "name": table_name,
                "row_count": count_parquet_rows(table_directory(staging, table_name)),
                "skipped": False,
                "reason": None,
            })

    generated_utc = ensure_utc(generated_at)
    return {
        "schema_version": schema_version,
        "run_id": run_id,
        "generated_at": isoformat_utc(generated_utc),
        "window": {
            "start": isoformat_utc(ensure_utc(start)),
            "end": isoformat_utc(ensure_utc(end)),
        },
        "source": {
            "database": database,
            "collections_read": list(collections_read),
            "optional_collections_present": optional_present,
        },
        "tables": table_entries,
        "notes": list(notes),
        "hash_algorithm": hash_algorithm,
    }


def write_manifest(staging: str | os.PathLike[str], manifest: Mapping) -> Path:
    path = Path(staging) / MANIFEST_FILENAME
    path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return path


def publish_run(staging: str | os.PathLike[str], final: str | os.PathLike[str]) -> Path:
    """Atomically move the completed staging directory into its final run path."""
    staging_path = Path(staging)
    final_path = Path(final)
    if final_path.exists():
        raise FileExistsError(
            f"Run directory already exists: {final_path}. Choose a different --run_id or --output_dir."
        )
    os.replace(staging_path, final_path)
    return final_path


def utc_now() -> datetime:
    return datetime.now(timezone.utc)
