"""Checksum handling, without network."""

from __future__ import annotations

import io

import pytest

from transmission_grid import download


def test_wrong_bytes_are_refused_and_removed(tmp_path, monkeypatch):
    monkeypatch.setattr(download.urllib.request, "urlopen", lambda url: io.BytesIO(b"other"))
    with pytest.raises(ValueError, match="checksum"):
        download.fetch_file(tmp_path)
    assert list(tmp_path.iterdir()) == []
