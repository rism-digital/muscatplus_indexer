from datetime import UTC, datetime

import orjson
import pytest

from indexer.records.holding import create_holding_index_document
from indexer.records.source import create_source_index_documents


def holding_record(creator, source_people, holding_people, holding_id=10):
    source_marc = ["=001  123", "=240  10$aTest source", "=245  10$aTest source"]
    if creator is not None:
        source_marc.append(f"=100  1#$aSource creator$0{creator}")
    marc = [
        f"=001  {holding_id}",
        "=852  ##$aGB-Test$cMus. 1$eTest Library$x42",
        *[
            f"=700  1#$aHolding person {ident}$0{ident}$4fmo"
            for ident in holding_people
        ],
    ]
    return {
        "id": holding_id,
        "source_id": 123,
        "record_type": 8,
        "source_title": "Test source",
        "source_record_marc": "\n".join(source_marc),
        "source_people_ids": source_people,
        "marc_source": "\n".join(marc),
        "related_institutions": [],
    }


@pytest.mark.parametrize(
    "creator,source_people,holding_people,expected_all",
    [
        ("1", ["person_1", "person_2"], ["3"], {"person_1", "person_2", "person_3"}),
        ("1", ["person_2"], ["3"], {"person_1", "person_2", "person_3"}),
        (None, ["person_2"], ["3"], {"person_2", "person_3"}),
        ("1", None, [], {"person_1"}),
        (None, None, [], set()),
        ("1", ["person_1", "person_2", "person_2"], ["1", "2", "3"], {"person_1", "person_2", "person_3"}),
    ],
)
def test_print_holding_inherits_source_people_without_changing_direct_relationships(
    creator, source_people, holding_people, expected_all
) -> None:
    record = holding_record(creator, source_people, holding_people)
    document = create_holding_index_document(record, {})
    direct_ids = {f"person_{ident}" for ident in holding_people}
    relationships = orjson.loads(document.get("related_people_json") or "[]")

    assert document["creator_id"] == (f"person_{creator}" if creator else None)  # noqa: S101
    assert set(document["all_related_people_ids"]) == expected_all  # noqa: S101
    assert len(document["all_related_people_ids"]) == len(expected_all)  # noqa: S101
    assert set(document.get("related_people_ids") or []) == direct_ids  # noqa: S101
    assert {person["person_id"] for person in relationships} == direct_ids  # noqa: S101
    assert all(person["relationship"] == "fmo" for person in relationships)  # noqa: S101
    assert record["source_people_ids"] == source_people  # noqa: S101


def test_print_holdings_do_not_inherit_sibling_holding_relationships() -> None:
    source_people = ["person_1", "person_2"]
    first = create_holding_index_document(
        holding_record("1", source_people, ["3"], holding_id=10), {}
    )
    second = create_holding_index_document(
        holding_record("1", source_people, ["4"], holding_id=11), {}
    )

    assert set(first["all_related_people_ids"]) == {"person_1", "person_2", "person_3"}  # noqa: S101
    assert set(second["all_related_people_ids"]) == {"person_1", "person_2", "person_4"}  # noqa: S101
    assert set(first["related_people_ids"]) == {"person_3"}  # noqa: S101
    assert set(second["related_people_ids"]) == {"person_4"}  # noqa: S101


@pytest.mark.parametrize("record_type", [2, 11])
@pytest.mark.parametrize("creator", ["1", None])
def test_generated_holding_inherits_only_its_source_people(record_type, creator) -> None:
    marc = [
        "=001  123",
        "=240  10$aTest source",
        "=245  10$aTest source",
        "=700  1#$aSource person 2$02$4lyr",
        "=852  ##$aGB-Test$cMus. 1$eTest Library$x42",
    ]
    if creator:
        marc.append(f"=100  1#$aSource creator$0{creator}")
    source_ids = ["person_2"] + ([f"person_{creator}"] if creator else [])
    record = {
        "id": 123,
        "marc_source": "\n".join(marc),
        "record_type": record_type,
        "parent_record_type": None,
        "std_title": "Test source",
        "people": [{"id": ident, "name": ident} for ident in source_ids],
        "holdings": [
            {
                "lib_siglum": "GB-Other",
                "marc_source": "=001  10\n=700  1#$aOther copy owner$03$4fmo",
            }
        ],
        "related_institutions": [],
        "created": datetime(2026, 1, 1, tzinfo=UTC),
        "updated": datetime(2026, 1, 1, tzinfo=UTC),
    }
    documents = create_source_index_documents(record, {})
    source = next(doc for doc in documents if doc["type"] == "source")
    holding = next(doc for doc in documents if doc["type"] == "holding")

    assert holding["creator_id"] == (f"person_{creator}" if creator else None)  # noqa: S101
    assert set(holding["all_related_people_ids"]) == set(source_ids)  # noqa: S101
    assert "person_3" not in holding["all_related_people_ids"]  # noqa: S101
    assert "person_3" in source["all_related_people_ids"]  # noqa: S101
    assert holding.get("related_people_ids") is None  # noqa: S101
    assert holding.get("related_people_json") is None  # noqa: S101
