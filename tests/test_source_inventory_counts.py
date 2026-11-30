from datetime import UTC, datetime

import pytest

from indexer.records.source import create_source_index_documents


@pytest.mark.parametrize("count", [None, 0, 1, 343, 1234])
def test_source_preserves_inventory_item_count(count):
    record = {
        "id": 123,
        "marc_source": "=001  123\n=245  10$aTest inventory",
        "record_type": 8,
        "parent_record_type": None,
        "std_title": "Test inventory",
        "related_institutions": [],
        "created": datetime(2026, 1, 1, tzinfo=UTC),
        "updated": datetime(2026, 1, 1, tzinfo=UTC),
    }
    if count is not None:
        record["num_inventory_items"] = count

    source = create_source_index_documents(record, {})[0]

    expected = count if count is not None else 0
    assert source["num_inventory_items_i"] == expected  # noqa: S101
    assert source["has_inventory_items_b"] is (expected > 0)  # noqa: S101
