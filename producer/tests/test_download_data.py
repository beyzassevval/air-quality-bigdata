import io
import zipfile

import pytest

import download_data as dd
from stations import STATIONS


def _zip(files: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, data in files.items():
            zf.writestr(name, data)
    return buf.getvalue()


def _uci_like_archive(n_stations=12) -> bytes:
    inner = _zip({
        f"PRSA_Data_20130301-20170228/PRSA_Data_{s}_20130301-20170228.csv": f"No,station\n1,{s}\n".encode()
        for s in list(STATIONS)[:n_stations]
    })
    return _zip({"PRSA2017_Data_20130301-20170228.zip": inner, "data.csv": b"x", "readme.JPG": b"y"})


def test_extracts_nested_csvs_flat(tmp_path):
    written = dd.extract_csvs(_uci_like_archive(), tmp_path)
    assert len(written) == 12
    assert sorted(p.name for p in tmp_path.iterdir()) == sorted(
        f"PRSA_Data_{s}_20130301-20170228.csv" for s in STATIONS)
    assert not (tmp_path / "data.csv").exists()


def test_path_traversal_names_are_flattened(tmp_path):
    archive = _zip({"../../evil/PRSA_Data_Dongsi_20130301-20170228.csv": b"a"})
    out = tmp_path / "raw"
    out.mkdir()
    dd.extract_csvs(archive, out)
    assert (out / "PRSA_Data_Dongsi_20130301-20170228.csv").exists()
    assert not (tmp_path / "evil").exists()


def test_run_skips_when_present(tmp_path, monkeypatch):
    dd.extract_csvs(_uci_like_archive(), tmp_path)
    monkeypatch.setattr(dd, "download", lambda url: pytest.fail("indirmemeliydi"))
    assert len(dd.run(tmp_path)) == 12


def test_run_downloads_and_checks_count(tmp_path, monkeypatch):
    monkeypatch.setattr(dd, "download", lambda url: _uci_like_archive())
    assert len(dd.run(tmp_path / "raw")) == 12

    monkeypatch.setattr(dd, "download", lambda url: _uci_like_archive(n_stations=5))
    with pytest.raises(RuntimeError, match="12"):
        dd.run(tmp_path / "other", force=True)
