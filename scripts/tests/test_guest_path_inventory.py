"""Exercise the qualification walk without privileges or mounted guest images."""

import runpy
from pathlib import Path
from unittest.mock import patch

import pytest

tool = runpy.run_path(
    str(Path(__file__).resolve().parents[1] / "guest_path_inventory.py")
)


def test_overlap_is_transitive_and_does_not_follow_links(tmp_path):
    a, b, c, d = [tmp_path / name for name in "abcd"]
    for root in (a, b, c, d):
        root.mkdir()
    (a / "first").touch()
    (b / "first").hardlink_to(a / "first")
    (c / "second").touch()
    (b / "second").hardlink_to(c / "second")
    (d / "link").symlink_to(a)
    capture = tool["capture"]
    # A temporary directory's ancestors are deliberately not trusted roots.
    with patch.dict(capture.__globals__, resolve=Path):
        roots = dict(capture([str(p) for p in (a, c, b, d)]))
    first, second, third, separate = [roots[str(p)]["component"] for p in (a, b, c, d)]
    assert first == second == third != separate


def test_resolution_checks_every_link_hop(tmp_path):
    (tmp_path / "stable").mkdir()
    (tmp_path / "mutable").mkdir(mode=0o777)
    (tmp_path / "mutable").chmod(0o777)
    (tmp_path / "alias").symlink_to("stable")
    (tmp_path / "bad").symlink_to("mutable/../stable")
    (tmp_path / "cycle").symlink_to("cycle")
    resolve = tool["resolve"]
    # Model a root-owned guest tree, preserving the fixture's permission bits.
    lstat = Path.lstat

    def guest_stat(path):
        info = lstat(path)
        mode = info.st_mode if tmp_path in path.parents else info.st_mode & ~0o022
        return type(info)((mode, info.st_ino, info.st_dev, info.st_nlink, 0, *info[5:]))

    with patch.object(Path, "lstat", guest_stat):
        assert resolve(str(tmp_path / "alias")) == tmp_path / "stable"
        assert resolve(str(tmp_path / "absent")) is None
        for name in ("bad", "cycle", "../stable"):
            with pytest.raises(ValueError):
                resolve(str(tmp_path / name))
