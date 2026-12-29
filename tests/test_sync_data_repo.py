"""The data-repo sync must never stage a file the GitHub mirror cannot push.

GitHub's pre-receive hook rejects any push containing a file over 100 MB — the
nyc year routes.parquet sidecars (104-112 MB) hit this. ``sync_data_repo.py``
therefore skips (and warns about) anything above its size limit so a sync never
re-introduces a push-rejected file.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

_SPEC = importlib.util.spec_from_file_location(
    "sync_data_repo", Path(__file__).parent.parent / "scripts" / "sync_data_repo.py"
)
_sync = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_sync)  # type: ignore[union-attr]


def test_oversized_file_is_skipped(tmp_path: Path):
    src = tmp_path / "big.parquet"
    src.write_bytes(b"x" * (_sync._MAX_SYNC_BYTES + 1))
    dest = tmp_path / "out" / "big.parquet"
    assert _sync._copy_one(src, dest) is False
    assert not dest.exists()


def test_undersized_file_is_copied(tmp_path: Path):
    src = tmp_path / "small.parquet"
    src.write_bytes(b"small")
    dest = tmp_path / "out" / "small.parquet"
    dest.parent.mkdir(parents=True)
    assert _sync._copy_one(src, dest) is True
    assert dest.read_bytes() == b"small"


def test_rsync_path_has_max_size(tmp_path: Path, monkeypatch):
    # Without rsync on PATH, _sync_dir falls back to the guarded copy loop; we
    # only assert the constant exists and the fallback handles the oversize file.
    assert _sync._MAX_SYNC_BYTES == 95 * 1024 * 1024
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    (src_dir / "manifest.json").write_text("{}")
    (src_dir / "routes.parquet").write_bytes(b"x" * (_sync._MAX_SYNC_BYTES + 1))
    dest_dir = tmp_path / "dest"
    monkeypatch.delenv("PATH", raising=False)  # force non-rsync fallback
    _sync._sync_dir(src_dir, dest_dir)
    assert (dest_dir / "manifest.json").exists()
    assert not (dest_dir / "routes.parquet").exists()