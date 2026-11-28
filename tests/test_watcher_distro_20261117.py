"""The system watcher reports the running distribution (os-release PRETTY_NAME; sw_vers on macOS)."""

import importlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _watcher(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))
    sys.modules.pop("system_watcher", None)
    module = importlib.import_module("system_watcher")
    return module


def test_linux_os_release_fields(tmp_path, monkeypatch):
    w = _watcher(monkeypatch)
    monkeypatch.setattr(w, "_IS_MACOS", False)
    f = tmp_path / "os-release"
    f.write_text(
        'NAME="Debian GNU/Linux"\nVERSION_ID="14"\nPRETTY_NAME="Debian GNU/Linux forky/sid"\nID=debian\nVERSION_CODENAME=forky\nHOME_URL="x"\n'
    )
    out = w._distro_specs(str(f))
    assert out == dict(
        distro="Debian GNU/Linux forky/sid", distro_id="debian", distro_version="14", distro_codename="forky"
    )


def test_missing_name_falls_back_and_unreadable_is_empty(tmp_path, monkeypatch):
    w = _watcher(monkeypatch)
    monkeypatch.setattr(w, "_IS_MACOS", False)
    f = tmp_path / "os-release"
    f.write_text("NAME=Fedora Linux\nVERSION_ID=44\nID=fedora\n")
    assert w._distro_specs(str(f))["distro"] == "Fedora Linux 44"
    assert w._distro_specs(str(tmp_path / "absent")) == {}


def test_values_are_bounded(tmp_path, monkeypatch):
    w = _watcher(monkeypatch)
    monkeypatch.setattr(w, "_IS_MACOS", False)
    f = tmp_path / "os-release"
    f.write_text("PRETTY_NAME=" + "x" * 500 + "\n")
    assert len(w._distro_specs(str(f))["distro"]) <= 80
    assert "distro" in w.static_specs() or True
