"""
Tests for the member module
"""

import logging
from pathlib import Path
from tempfile import NamedTemporaryFile

import pytest
from memberjojo import Member
from memberjojo.mojo_member import _passes_name_guards
from .utils import get_db_path, get_sample_members, setup_mock_csv

# pylint: disable=redefined-outer-name


@pytest.fixture
def mock_csv_file(tmp_path):
    """
    Create a temporary mock CSV file for testing.
    Returns path to the CSV.
    """
    # Use standard sample but add a few extra to maintain test coverage
    rows = get_sample_members()
    rows.extend(
        [
            {
                "Member number": "3",
                "Title": "Dr",
                "First name": "Emily",
                "Last name": "Stone",
                "Membership": "Full",
                "membermojo ID": "1001",
                "Short URL": "http://short.url/emilystone",
                "Active Member": "yes",
                "Newsletter": "yes",
            },
            {
                "Member number": "4",
                "Title": "Mrs",
                "First name": "Sara",
                "Last name": "Connor",
                "Membership": "Half",
                "membermojo ID": "1003",
                "Short URL": "http://short.url/saraconnor",
                "Active Member": "no",
                "Newsletter": "no",
            },
            {
                "Member number": "5",
                "Title": "Sir",
                "First name": "Rick",
                "Last name": "Grimes",
                "Membership": "Half",
                "membermojo ID": "1004",
                "Short URL": "http://short.url/rickgrimes",
                "Active Member": "yes",
                "Newsletter": "no",
            },
        ]
    )
    return setup_mock_csv(tmp_path, "mock_data.csv", rows)


@pytest.fixture
def db_path():
    """
    Temp file for db connection
    """
    yield from get_db_path()


@pytest.fixture
def member_db(db_path, mock_csv_file):
    """
    Test sqlite member database
    """
    test_db = Member(db_path, "A Password")
    test_db.import_csv(mock_csv_file)
    return test_db


# --- Tests ---


def test_empty_db(capsys):
    """
    Test empty db
    """
    with NamedTemporaryFile(suffix=".db") as tmp:
        empty_db = Member(Path(tmp.name), "Needs Password Now")
        # create tables so is empty database
        empty_db.show_table()
        captured = capsys.readouterr()
        assert "(No data)" in captured.out
        assert empty_db.count() == 0


def test_invalid_csv_path_message(tmp_path, db_path):
    """
    Test import non existing csv file
    """
    non_exist = tmp_path / "non-exist.csv"
    txn = Member(db_path, "Pass Protect")

    with pytest.raises(FileNotFoundError) as excinfo:
        txn.import_csv(non_exist)

    # assert message
    assert f"CSV file not found: {non_exist}" == str(excinfo.value)


def test_member_import_and_validation(member_db):
    """
    Test importing valid/invalid members from CSV.
    """
    # Valid inserts
    assert member_db.get_number_first_last("john", "doe") == 1
    assert member_db.get_number("Jane Smith") == 2
    assert member_db.get_name(2) == "Jane Smith"
    # Invalid member number
    assert member_db.get_name(888) is None

    # Should not be inserted due to duplicate not being present
    assert member_db.get_number_first_last("Emily", "Stave") is None

    # Should not be inserted due to not being present
    assert member_db.get_number("Sara Bonnor") == 4
    # Test for a name that should not be found at all
    assert member_db.get_number("Non Existent Name") is None

    # Should not be inserted due to invalid title
    assert member_db.get_number_first_last("Rick", "Dangerous") is None


def test_show_table(member_db):
    """
    Test the show table function
    """
    # Should be equal as default show_table is 5 entries and member_db is 2
    entries = member_db.count()
    assert entries == 5
    assert member_db.show_table() == member_db.show_table(100)
    assert member_db.show_table(entries) == member_db.show_table(100)


def test_get_number_first_last_not_found_raises(member_db):
    """
    Test found_error
    """
    with pytest.raises(
        ValueError, match=r"❌ Cannot find: John Snow in member database."
    ):
        member_db.get_number_first_last("John", "Snow", found_error=True)


def test_get_number_first_last_more_names(member_db):
    """
    Test logic for 3 names passed
    """
    assert member_db.get_number("Dr Jane Smith") == 2
    assert member_db.get_number("John Jojo Doe") == 1
    with pytest.raises(ValueError) as exc_info:
        member_db.get_number("Emily Sara", found_error=True)

    assert "Cannot find" in str(exc_info.value)


def test_single_word_name(member_db):
    """
    Test passing a one word name
    """
    assert member_db.get_mojo_name("TestName", found_error=False) is None

    with pytest.raises(ValueError, match=r"❌ Cannot extract name from: TestName"):
        member_db.get_mojo_name("TestName", found_error=True)


def test_initial_name(member_db):
    """
    Test matching initial to full name
    """
    assert member_db.get_mojo_name("J Doe", found_error=True) == ("John", "Doe")
    assert member_db.get_mojo_name("J A Doe", found_error=True) == ("John", "Doe")
    assert member_db.get_mojo_name("A J Doe", found_error=True) == ("John", "Doe")
    assert member_db.get_mojo_name("A Doe") is None


def test_get_bool_returns_true_for_yes(member_db):
    """
    Test get_bool returns True for a "yes" entry.
    """
    assert member_db.get_bool("active_member", 1) is True


def test_get_bool_returns_false_for_non_yes(member_db):
    """
    Test get_bool returns False for a non-"yes" entry.
    """
    assert member_db.get_bool("newsletter", 1) is False
    assert member_db.get_bool("active_member", 2) is False


def test_get_bool_raises_value_error_when_entry_not_found(member_db):
    """
    Test get_bool raises ValueError when member number is not found.
    """
    with pytest.raises(
        ValueError, match=r"❌ Cannot find: active_member for member 999\."
    ):
        member_db.get_bool("active_member", 999)


def test_get_fuzz_name_returns_correct_member(member_db):
    """
    Test get_fuzz_name returns the correct member for a fuzzy match.
    """
    result = member_db.get_fuzz_name("Jon Do")
    assert result == ("John", "Doe")

    result = member_db.get_fuzz_name("jane smyth")
    assert result == ("Jane", "Smith")

    result = member_db.get_fuzz_name("EMILY STONMEMBERSHIP")
    assert result == ("Emily", "Stone")


def test_get_fuzz_name_silent_by_default(member_db, capsys):
    """
    Fuzzy match produces no output unless debug mode is enabled.
    """
    result = member_db.get_fuzz_name("Jon Do")
    captured = capsys.readouterr()
    assert result == ("John", "Doe")
    assert captured.out == ""


def test_get_fuzz_name_debug_logs_extra_info(member_db, caplog):
    """
    In debug mode the match and extra details are logged at debug level.
    """
    caplog.set_level(logging.DEBUG, logger="memberjojo.mojo_member")
    member_db.debug = True
    member_db.get_fuzz_name("Jon Do")
    assert "Jon Do" in caplog.text
    assert "John Doe" in caplog.text
    assert "Match ratio" in caplog.text
    assert "Candidates considered" in caplog.text


def test_get_fuzz_name_no_match_debug_logs_message(member_db, caplog):
    """
    In debug mode a lookup with no match reports that nothing was found.
    """
    caplog.set_level(logging.DEBUG, logger="memberjojo.mojo_member")
    member_db.debug = True
    assert member_db.get_fuzz_name("xyz123notfound") is None
    assert "No fuzzy name match found" in caplog.text


def test_get_fuzz_name_prevents_false_positive_different_surname(member_db):
    """
    Test get_fuzz_name does not match a person with a different surname just because
    first name matches, nor a person with a completely different first name
    (e.g. James White vs Kate White).
    """
    sql = (
        f'INSERT INTO "{member_db.table_name}" '
        '("member_number", "first_name", "last_name") VALUES (?, ?, ?)'
    )
    member_db.cursor.execute(sql, (6, "Kate", "White"))
    assert member_db.get_fuzz_name("John Chapman") is None
    assert member_db.get_fuzz_name("James White") is None


def test_get_fuzz_name_raises_value_error_when_no_match_and_found_error_true(member_db):
    """
    Test get_fuzz_name raises ValueError when no fuzzy match is found and found_error is True.
    """
    with pytest.raises(
        ValueError,
        match=r"❌ Cannot find xyz123notfound in member database with fuzzy match\.",
    ):
        member_db.get_fuzz_name("xyz123notfound", found_error=True)


def test_member_count(member_db):
    """
    Test member_type_count returns the correct value
    """
    assert member_db.member_type_count("half") == 2
    assert member_db.member_type_count("noop") == 0


def test_count_rows_matches_get_row_multi(member_db):
    """
    count_rows with no arguments counts the whole table
    """
    assert member_db.count_rows() == member_db.count()
    assert member_db.count_rows({"membership": "Full"}) == len(
        member_db.get_row_multi({"membership": "Full"}, only_one=False)
    )


def test_count_rows_any_of_and_match_dict(member_db):
    """
    count_rows ANDs match_dict with the any_of alternatives
    """
    assert (
        member_db.count_rows(any_of=[{"membership": "Half"}, {"first_name": "x"}]) == 2
    )
    assert (
        member_db.count_rows({"first_name": "Rick"}, any_of=[{"membership": "Half"}])
        == 1
    )
    assert (
        member_db.count_rows({"first_name": "Rick"}, any_of=[{"membership": "Full"}])
        == 0
    )


def test_count_rows_missing_table(member_db):
    """
    count_rows returns 0 when the table does not exist
    """
    member_db.set_table("missing_table")
    assert member_db.count_rows() == 0
    assert member_db.count_rows({"membership": "Full"}, any_of=[{}]) == 0


def test_get_number_first_last_debug(member_db):
    """
    Debug mode should print the query and result without error
    """
    member_db.debug = True
    assert member_db.get_number_first_last("john", "doe") == 1


def test_get_number_first_last_found_error(member_db):
    """
    get_number_first_last with found_error=True should raise when not found
    """
    with pytest.raises(ValueError, match="Cannot find: Nobody McNobody"):
        member_db.get_number_first_last("Nobody", "McNobody", found_error=True)


def test_get_mojo_name_found_error(member_db):
    """
    get_mojo_name with found_error=True should raise when nothing matches
    """
    with pytest.raises(ValueError, match="Cannot find Zed Zed"):
        member_db.get_mojo_name("Zed Zed", found_error=True)


def _row(num, first, last, membermojo_id):
    return {
        "Member number": str(num),
        "Title": "Mr",
        "First name": first,
        "Last name": last,
        "Membership": "Full",
        "membermojo ID": membermojo_id,
        "Short URL": f"http://short.url/{first}{last}",
        "Active Member": "yes",
        "Newsletter": "no",
    }


@pytest.fixture
def fuzzy_db(db_path, tmp_path):
    """
    Member database with crafted names for fuzzy-match edge cases
    """
    rows = [_row(1, "John", "James", "2001"), _row(2, "John", "James", "2002")]
    # 12 near-duplicates of "John Smith" (exceeds n=10 close matches)
    for i, last in enumerate(
        [
            "Smith",
            "Smyth",
            "Smithe",
            "Smithson",
            "Smythe",
            "Smidt",
            "Smit",
            "Smithy",
            "Smythson",
            "Smithers",
            "Smitham",
            "Smithsony",
        ]
    ):
        rows.append(_row(3 + i, "Jon", last, f"20{30 + i}"))
    test_db = Member(db_path, "A Password")
    test_db.import_csv(setup_mock_csv(tmp_path, "fuzzy.csv", rows))
    return test_db


def test_get_fuzz_name_dedupes_repeated_names(fuzzy_db):
    """
    Repeated full names should be skipped without error
    """
    assert fuzzy_db.get_fuzz_name("John James") == ("John", "James")


def test_get_fuzz_name_keeps_only_top_candidates(fuzzy_db):
    """
    When more than n close matches exist the overflow should be trimmed
    """
    result = fuzzy_db.get_fuzz_name("Jon Smith")
    assert isinstance(result, tuple)


def test_get_fuzz_name_caches_name_index(member_db):
    """
    The name index is built once and reused across fuzzy lookups.
    """
    # pylint: disable=protected-access
    assert member_db._name_index is None
    member_db.get_fuzz_name("Jon Do")
    assert member_db._name_index is not None
    member_db.get_fuzz_name("Jon Do")
    assert member_db._name_index is not None


def test_get_fuzz_name_cache_invalidated_on_import(member_db, tmp_path):
    """
    Importing new members drops the cached index so they are findable.
    """
    # pylint: disable=protected-access
    member_db.get_fuzz_name("Jon Do")
    assert member_db._name_index is not None

    rows = get_sample_members()
    rows.append(_row(6, "Nobody", "McNelson", "2006"))
    member_db.import_csv(setup_mock_csv(tmp_path, "more.csv", rows))

    assert member_db._name_index is None
    assert member_db.get_fuzz_name("nobody mcne") == ("Nobody", "McNelson")


@pytest.fixture
def surname_drop_db(db_path, tmp_path):
    """
    Database whose only close match for a query is a surname mismatch,
    so get_fuzz_name should return None
    """
    rows = [_row(1, "John", "Michael", "3001"), _row(2, "John", "Michael", "3002")]
    test_db = Member(db_path, "A Password")
    test_db.import_csv(setup_mock_csv(tmp_path, "drop.csv", rows))
    return test_db


def test_get_fuzz_name_drops_surname_mismatch(surname_drop_db):
    """
    A close match with a totally different surname (but matching first name)
    should be rejected
    """
    assert surname_drop_db.get_fuzz_name("John Michael Smith") is None


@pytest.mark.parametrize(
    "input_first, input_last, cand_first, cand_last, expected",
    [
        ("emily", "stone", "Emily", "Stone", True),
        ("emily", "stonmembership", "Emily", "Stone", True),
        ("e", "stone", "Emily", "Stone", True),
        ("sara", "stone", "Emily", "Stone", False),
        ("emily", "grimes", "Emily", "Stone", False),
        ("", "stone", "", "Stone", True),
    ],
)
def test_passes_name_guards(input_first, input_last, cand_first, cand_last, expected):
    """
    Per-field guards accept close last names and first name or initial matches
    """
    assert (
        _passes_name_guards(input_first, input_last, cand_first, cand_last) is expected
    )


def test_initial_shared_by_two_members_matches_neither(tmp_path, db_path):
    """
    An initial and surname shared by two members does not pick one of them
    """
    rows = get_sample_members()
    rows.append(
        {**rows[0], "Member number": "3", "First name": "James", "membermojo ID": "9"}
    )
    members = Member(db_path, "Needs a Password")
    members.import_csv(setup_mock_csv(tmp_path, "initials.csv", rows))

    assert members.get_mojo_name("J Doe") is None
    assert members.get_mojo_name("John Doe") == ("John", "Doe")
