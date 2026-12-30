"""A healthy sentinel cannot authorize routing traffic to stale keys."""

from io import BytesIO
from unittest.mock import Mock

import pytest
from botocore.exceptions import ClientError

from firm._core.s3.rejoin import differences, snapshot, wait_ready


def test_rejoin_checks_every_key_and_tombstones(monkeypatch):
    client = Mock()
    client.get_paginator.return_value.paginate.return_value = [
        {"Versions": [{"Key": "probe", "VersionId": "p", "IsLatest": True}]},
        {
            "Versions": [{"Key": "counter", "VersionId": "2", "IsLatest": True}],
            "DeleteMarkers": [{"Key": "old", "VersionId": "d", "IsLatest": True}],
        },
    ]
    versions = client.get_paginator.return_value
    listing = Mock()
    client.get_paginator.side_effect = {
        "list_object_versions": versions,
        "list_objects_v2": listing,
    }.__getitem__
    expected = snapshot(client, "b", "")
    assert len(expected) == 3
    listing.paginate.return_value = [{"Contents": [{"Key": "probe"}, {"Key": "counter"}]}]
    current = {"probe": "p", "counter": "1", "old": "1"}

    def get(Bucket, Key):
        if Key not in current:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"VersionId": current[Key], "Body": BytesIO(b"data")}

    client.get_object.side_effect = get
    assert differences(client, "b", "", expected) == {"counter", "old"}
    with pytest.raises(TimeoutError):
        wait_ready(client, "b", "", expected, timeout=0)
    del current["old"]
    current["counter"] = "2"
    monkeypatch.setattr("firm._core.s3.rejoin.time.sleep", lambda _: None)
    client.get_object.reset_mock()
    wait_ready(client, "b", "", expected)
    assert client.get_object.call_count == 6
    listing.paginate.return_value = []
    assert differences(client, "b", "", expected) == {"counter", "probe"}


def test_rejoin_requires_two_consecutive_matching_delete_markers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = Mock()
    listing, versions = Mock(), Mock()
    client.get_paginator.side_effect = {
        "list_object_versions": versions,
        "list_objects_v2": listing,
    }.__getitem__
    listing.paginate.return_value = []
    client.get_object.side_effect = ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
    marker = [{"DeleteMarkers": [{"Key": "gone", "VersionId": "v2", "IsLatest": True}]}]
    older = [{"DeleteMarkers": [{"Key": "gone", "VersionId": "v1", "IsLatest": True}]}]
    versions.paginate.side_effect = [marker, [], marker, older, marker, marker]
    monkeypatch.setattr("firm._core.s3.rejoin.time.sleep", lambda _: None)
    wait_ready(client, "b", "", {"gone": ["v2", "DeleteMarkers"]})
    assert client.get_object.call_count == 6


def test_survivor_detects_missing_and_unexpected_tombstones() -> None:
    client = Mock()
    listing, versions = Mock(), Mock()
    client.get_paginator.side_effect = {
        "list_object_versions": versions,
        "list_objects_v2": listing,
    }.__getitem__
    listing.paginate.return_value = []
    client.get_object.side_effect = ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
    versions.paginate.return_value = [
        {"DeleteMarkers": [{"Key": "other", "VersionId": "v1", "IsLatest": True}]}
    ]
    expected = {"gone": ["v2", "DeleteMarkers"]}
    assert differences(client, "b", "", expected) == {"gone", "other"}
