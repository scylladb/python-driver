"""Exercise bounded recovery from Scylla schema-proposal conflicts."""

from unittest.mock import Mock

import pytest

from cassandra.protocol import ServerError


@pytest.fixture
def metadata_setup(monkeypatch):
    monkeypatch.delenv("SCYLLA_VERSION", raising=False)
    monkeypatch.setenv("CASSANDRA_VERSION", "3.11.4")
    monkeypatch.delenv("MAPPED_CASSANDRA_VERSION", raising=False)
    from tests.integration.standard import test_metadata

    monkeypatch.setattr(test_metadata.time, "sleep", Mock())
    return test_metadata


@pytest.mark.parametrize("group", ["group0", "group 0"])
def test_schema_conflict_retries_table_creation(metadata_setup, group):
    conflict = ServerError(
        0,
        "Failed to apply %s change due to concurrent modification" % group,
        {},
    )
    session = Mock()
    session.execute.side_effect = [conflict, "created"]

    assert (
        metadata_setup.create_pagination_table(
            session, "CREATE TABLE IF NOT EXISTS t"
        )
        == "created"
    )
    assert session.execute.call_count == 2
    metadata_setup.time.sleep.assert_called_once_with(0.1)


def test_persistent_schema_conflict_is_bounded_and_preserves_error(
    metadata_setup,
):
    conflict = ServerError(
        0, "Failed to apply group0 change due to concurrent modification", {}
    )
    session = Mock()
    session.execute.side_effect = conflict

    with pytest.raises(ServerError) as failure:
        metadata_setup.create_pagination_table(
            session, "CREATE TABLE IF NOT EXISTS t"
        )

    assert failure.value is conflict
    assert session.execute.call_count == 5
    assert metadata_setup.time.sleep.call_count == 4


@pytest.mark.parametrize(
    "error",
    [ServerError(0, "unrelated server failure", {}), ValueError("bad query")],
)
def test_unrelated_errors_are_not_retried(metadata_setup, error):
    session = Mock()
    session.execute.side_effect = error

    with pytest.raises(type(error)) as failure:
        metadata_setup.create_pagination_table(
            session, "CREATE TABLE IF NOT EXISTS t"
        )

    assert failure.value is error
    session.execute.assert_called_once()
    metadata_setup.time.sleep.assert_not_called()
