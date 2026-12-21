"""Tests for gondola.ingest.storage (ADR 0001 §2 and §6)."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest

from gondola.ingest.storage import BronzeStore, StorageError, version_name

TABLES = ("comercio", "sucursales", "productos")
DAY = date(2026, 12, 21)
VERSION = "20261221T161942"


def stage(store: BronzeStore, tables: tuple[str, ...] = TABLES) -> dict[str, Path]:
    """Create one fake Parquet file per table in the staging directory.

    Args:
        store: Bronze store under test.
        tables: Tables to stage.

    Returns:
        Table name to staged file.
    """
    staging = store.staging_dir(DAY, VERSION)
    staging.mkdir(parents=True)
    files = {}
    for table in tables:
        files[table] = staging / f"{table}.parquet"
        files[table].write_bytes(table.encode())
    return files


def test_version_name_is_iso_basic_without_fraction_or_colons() -> None:
    assert version_name(datetime(2026, 12, 18, 16, 19, 52, 276819)) == "20261218T161952"


def test_paths_follow_the_hive_layout(tmp_path: Path) -> None:
    store = BronzeStore(tmp_path)

    assert store.partition_dir("productos", DAY, VERSION) == (
        tmp_path / "productos" / "date=2026-12-21" / "version=20261221T161942"
    )
    assert store.staging_dir(DAY, VERSION) == (
        tmp_path / "_tmp" / "date=2026-12-21_version=20261221T161942"
    )


def test_publish_moves_every_table_and_cleans_staging(tmp_path: Path) -> None:
    store = BronzeStore(tmp_path)

    published = store.publish(stage(store), DAY, VERSION)

    for table in TABLES:
        target = store.partition_dir(table, DAY, VERSION) / f"{table}.parquet"
        assert published[table] == target
        assert target.read_bytes() == table.encode()
    assert not store.staging_dir(DAY, VERSION).exists()


def test_a_new_version_does_not_touch_the_previous_one(tmp_path: Path) -> None:
    store = BronzeStore(tmp_path)
    store.publish(stage(store), DAY, VERSION)
    newer = "20261222T090000"
    staging = store.staging_dir(DAY, newer)
    staging.mkdir(parents=True)
    (staging / "productos.parquet").write_bytes(b"new")

    store.publish({"productos": staging / "productos.parquet"}, DAY, newer)

    day_dir = tmp_path / "productos" / "date=2026-12-21"
    assert sorted(p.name for p in day_dir.iterdir()) == [
        f"version={VERSION}",
        f"version={newer}",
    ]


def test_publish_refuses_an_existing_partition(tmp_path: Path) -> None:
    store = BronzeStore(tmp_path)
    store.partition_dir("productos", DAY, VERSION).mkdir(parents=True)

    with pytest.raises(StorageError, match="partition already exists"):
        store.publish(stage(store), DAY, VERSION)

    # Checked before moving anything: nothing was published.
    assert not store.partition_dir("comercio", DAY, VERSION).exists()


def test_publish_refuses_files_outside_staging(tmp_path: Path) -> None:
    store = BronzeStore(tmp_path)
    stray = tmp_path / "elsewhere.parquet"
    stray.write_bytes(b"x")

    with pytest.raises(StorageError, match="is not in the staging directory"):
        store.publish({"productos": stray}, DAY, VERSION)


def test_crash_between_renames_is_recovered_by_discard(tmp_path: Path, monkeypatch) -> None:
    # ADR 0001 §6: an exception mid-publication leaves no usable partition, only
    # leftovers that discard() removes so the day can be redone from scratch.
    store = BronzeStore(tmp_path)
    real_rename = Path.rename
    renamed_dirs: list[Path] = []

    def crash_on_second_partition(self: Path, target: Path) -> Path:
        if self.is_dir():
            renamed_dirs.append(self)
            if len(renamed_dirs) == 2:
                raise OSError("simulated crash")
        return real_rename(self, target)

    monkeypatch.setattr(Path, "rename", crash_on_second_partition)
    with pytest.raises(OSError, match="simulated crash"):
        store.publish(stage(store), DAY, VERSION)
    monkeypatch.setattr(Path, "rename", real_rename)

    assert store.partition_dir("comercio", DAY, VERSION).exists()
    assert not store.partition_dir("productos", DAY, VERSION).exists()

    store.discard(TABLES, DAY, VERSION)

    assert not store.staging_dir(DAY, VERSION).exists()
    assert not any(store.partition_dir(t, DAY, VERSION).exists() for t in TABLES)
    store.publish(stage(store), DAY, VERSION)
    assert all(store.partition_dir(t, DAY, VERSION).exists() for t in TABLES)


def test_discard_is_a_no_op_when_nothing_is_left(tmp_path: Path) -> None:
    BronzeStore(tmp_path).discard(TABLES, DAY, VERSION)

    assert list(tmp_path.iterdir()) == []
