from datetime import UTC, datetime

import pytest

from indexer.records.source import create_source_index_documents


@pytest.mark.parametrize(
    "creator,source_people,holding_people,expected_related,expected_all",
    [
        ("1", ["1", "2"], ["3"], {"person_2"}, {"person_1", "person_2", "person_3"}),
        ("1", ["1"], [], set(), {"person_1"}),
        ("1", ["2"], [], {"person_2"}, {"person_1", "person_2"}),
        ("1", [], ["1", "3"], set(), {"person_1", "person_3"}),
        (None, ["2"], ["3"], {"person_2"}, {"person_2", "person_3"}),
        (None, [], ["3"], set(), {"person_3"}),
        (None, [], [], set(), set()),
        ("1", ["1", "2", "2"], ["1", "2", "3"], {"person_2"}, {"person_1", "person_2", "person_3"}),
    ],
)
def test_related_people_contains_only_source_relationships_except_creator(
    creator, source_people, holding_people, expected_related, expected_all
) -> None:
    marc = ["=001  123", "=245  10$aTest source"]
    if creator is not None:
        marc.append(f"=100  1#$aTest creator$0{creator}")
    record = {
        "id": 123,
        "marc_source": "\n".join(marc),
        "record_type": 8,
        "parent_record_type": None,
        "std_title": "Test source",
        "people": [
            {"id": f"person_{ident}", "name": f"Person {ident}"}
            for ident in source_people
        ],
        "holdings": [
            {
                "lib_siglum": "GB-Test",
                "marc_source": "\n".join(
                    f"=700  1#$aPerson {ident}$0{ident}" for ident in holding_people
                ),
            }
        ] if holding_people else [],
        "related_institutions": [],
        "created": datetime(2026, 1, 1, tzinfo=UTC),
        "updated": datetime(2026, 1, 1, tzinfo=UTC),
    }

    source = create_source_index_documents(record, {})[0]

    assert source.get("creator_id") == (f"person_{creator}" if creator else None)  # noqa: S101
    assert set(source["related_people_ids"]) == expected_related  # noqa: S101
    assert set(source["all_related_people_ids"]) == expected_all  # noqa: S101
    assert len(source["related_people_ids"]) == len(expected_related)  # noqa: S101
    assert len(source["all_related_people_ids"]) == len(expected_all)  # noqa: S101
