#!/usr/bin/env python3
"""
Diff tests for tables whose join key repeats, such as payment_items where a
payment has several item rows
"""

import sqlite3
from collections.abc import Sequence
from typing import Any

from memberjojo import mojo_loader

ITEM_COLUMNS = "payment_id TEXT, first_name TEXT, item TEXT, cost TEXT"
ITEM_ROWS: list[tuple[str, ...]] = [
    ("M1", "Ann", "Course", "10"),
    ("M1", "Ann", "Book", "5"),
    ("M2", "Bob", "Membership", "20"),
]


def _two_tables(
    columns: str,
    old_rows: Sequence[tuple[str, ...]],
    new_rows: Sequence[tuple[str, ...]],
) -> sqlite3.Connection:
    """Create old_t and new_t in memory with the given rows"""
    conn = sqlite3.connect(":memory:")
    placeholders = ", ".join("?" for _ in columns.split(","))
    conn.execute(f"CREATE TABLE old_t ({columns})")
    conn.execute(f"CREATE TABLE new_t ({columns})")
    conn.executemany(f"INSERT INTO old_t VALUES ({placeholders})", old_rows)
    conn.executemany(f"INSERT INTO new_t VALUES ({placeholders})", new_rows)
    return conn


def _diff(conn: sqlite3.Connection) -> list[tuple[str, tuple[Any, ...]]]:
    """Return the diff as (diff_type, preview) pairs"""
    return [
        (row.diff_type, row.preview)
        for row in mojo_loader.diff_tables(conn, new_table="new_t", old_table="old_t")
    ]


def test_identical_multi_item_payment_has_no_diff() -> None:
    """Re-importing identical item rows must not report any change"""
    conn = _two_tables(ITEM_COLUMNS, ITEM_ROWS, ITEM_ROWS)
    assert _diff(conn) == []


def test_changed_item_is_deleted_and_added_not_cross_matched() -> None:
    """One item changing cost shows once as deleted and once as added"""
    new_rows = [
        ("M1", "Ann", "Course", "10"),
        ("M1", "Ann", "Book", "6"),
        ("M2", "Bob", "Membership", "20"),
    ]
    conn = _two_tables(ITEM_COLUMNS, ITEM_ROWS, new_rows)
    assert sorted(_diff(conn)) == sorted(
        [
            ("deleted", ("M1", "Ann", "Book", "5")),
            ("added", ("M1", "Ann", "Book", "6")),
        ]
    )


def test_removed_payment_is_reported_as_deleted_for_each_item() -> None:
    """A payment that drops out of the download shows one deleted row per item"""
    new_rows = [("M2", "Bob", "Membership", "20")]
    conn = _two_tables(ITEM_COLUMNS, ITEM_ROWS, new_rows)
    assert sorted(_diff(conn)) == sorted(
        [
            ("deleted", ("M1", "Ann", "Course", "10")),
            ("deleted", ("M1", "Ann", "Book", "5")),
        ]
    )


def test_unique_key_change_is_still_reported_as_changed() -> None:
    """When the key is unique, a changed value is still reported as changed"""
    columns = "payment_id TEXT, first_name TEXT, cost TEXT"
    old_rows = [("M1", "Ann", "10"), ("M2", "Bob", "20")]
    new_rows = [("M1", "Ann", "10"), ("M2", "Bob", "25")]
    conn = _two_tables(columns, old_rows, new_rows)
    assert _diff(conn) == [("changed", ("M2", "Bob", "25"))]
