"""DeltaEntityProvider as a StreamCursorEntityProvider (#397, Phase 2).

A Delta batch cursor is the last table version a reader consumed. A stream
handed a cursor starts after it; a stopped stream's committed offset turns
back into the last version it fully consumed. Both directions may re-read,
never skip.
"""

from unittest.mock import MagicMock, patch

import pytest
from kindling.entity_provider import supports_stream_cursors
from kindling.entity_provider_delta import DeltaEntityProvider

TABLE_ID = "1cc78a26-25aa-443f-ab51-9725e10fb175"
OTHER_ID = "9f5c8797-1990-43db-9972-b8d362294163"
TICK = '{"offset":1,"timestamp":1000}'


@pytest.fixture
def provider():
    provider = DeltaEntityProvider.__new__(DeltaEntityProvider)
    with (
        patch.object(DeltaEntityProvider, "_get_table_reference", return_value=MagicMock()),
        patch.object(DeltaEntityProvider, "_table_id", return_value=TABLE_ID),
        patch.object(DeltaEntityProvider, "_current_table_version", return_value=5),
    ):
        yield provider


def _offset(table_id, version, index=-1, starting=False):
    return (
        f'{{"sourceVersion":1,"reservoirId":"{table_id}","reservoirVersion":{version},'
        f'"index":{index},"isStartingVersion":{"true" if starting else "false"}}}'
    )


def test_delta_provider_supports_stream_cursors(provider):
    assert supports_stream_cursors(provider)


@pytest.mark.parametrize(
    "cursor, latest, expected",
    [
        ("3", 5, {"startingVersion": "4"}),  # the next version exists
        ("5", 5, {"startingVersion": "5"}),  # nothing newer: re-read the cursor's own
        ("6", 5, None),  # ahead of the table (recreated): full snapshot
    ],
)
def test_stream_options_after_cursor(provider, cursor, latest, expected):
    with patch.object(DeltaEntityProvider, "_current_table_version", return_value=latest):
        assert provider.stream_options_after_cursor(MagicMock(), cursor) == expected


def test_stream_options_after_cursor_without_a_table(provider):
    with patch.object(DeltaEntityProvider, "_current_table_version", return_value=None):
        assert provider.stream_options_after_cursor(MagicMock(), "3") is None


@pytest.mark.parametrize(
    "offset, expected",
    [
        (_offset(TABLE_ID, 4), "3"),  # at the start of version 4
        (_offset(TABLE_ID, 4, index=2), "3"),  # partway through 4: re-read it
        (_offset(TABLE_ID, 4, index=2, starting=True), None),  # initial snapshot
        (_offset(TABLE_ID, 0), None),  # nothing consumed yet
    ],
)
def test_cursor_from_stream_offsets(provider, offset, expected):
    offsets = [_offset(OTHER_ID, 9), None, offset, TICK]
    assert provider.cursor_from_stream_offsets(MagicMock(), offsets) == expected


def test_cursor_from_stream_offsets_without_this_tables_offset(provider):
    offsets = [_offset(OTHER_ID, 9), TICK, "not json", None]
    assert provider.cursor_from_stream_offsets(MagicMock(), offsets) is None
