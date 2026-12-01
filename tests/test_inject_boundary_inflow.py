import json
import pandas as pd
import pytest

from datastreamcli.inject_boundary_inflow import inject, read_nexus, strip_routing


def write_nex(path, flows, start="2026-11-24 12:00:00"):
    times = pd.date_range(start, periods=len(flows), freq="h")
    lines = [f"{i}, {t:%Y-%m-%d %H:%M:%S}, {q}" for i, (t, q) in enumerate(zip(times, flows))]
    path.write_text("\n".join(lines) + "\n")


def test_inject_adds_flow_on_matching_times(tmp_path):
    write_nex(tmp_path / "nex-1_output.csv", [1.0, 2.0, 3.0])
    inflow = pd.DataFrame(
        {"time": pd.date_range("2026-11-24 12:00", periods=3, freq="h"), "nex_id": "nex-1", "q": [10.0, 20.0, 30.0]}
    )
    summary = inject(tmp_path, inflow)
    assert read_nexus(tmp_path / "nex-1_output.csv")["flow"].tolist() == [11.0, 22.0, 33.0]
    assert summary.loc[0, "matched"] == 3


def test_inject_holds_edges_outside_nwm_horizon(tmp_path):
    write_nex(tmp_path / "nex-1_output.csv", [0.0, 0.0, 0.0, 0.0], start="2026-11-24 11:00:00")
    inflow = pd.DataFrame(
        {"time": pd.date_range("2026-11-24 12:00", periods=2, freq="h"), "nex_id": "nex-1", "q": [5.0, 7.0]}
    )
    inject(tmp_path, inflow)
    assert read_nexus(tmp_path / "nex-1_output.csv")["flow"].tolist() == [5.0, 5.0, 7.0, 7.0]


def test_inject_creates_missing_nexus_from_template(tmp_path):
    write_nex(tmp_path / "nex-1_output.csv", [1.0, 1.0])
    inflow = pd.DataFrame(
        {"time": pd.date_range("2026-11-24 12:00", periods=2, freq="h"), "nex_id": "nex-2", "q": [4.0, 4.0]}
    )
    inject(tmp_path, inflow)
    assert read_nexus(tmp_path / "nex-2_output.csv")["flow"].tolist() == [4.0, 4.0]
    assert read_nexus(tmp_path / "nex-1_output.csv")["flow"].tolist() == [1.0, 1.0]


def test_inject_fails_without_nexus_files(tmp_path):
    inflow = pd.DataFrame({"time": ["2026-11-24 12:00"], "nex_id": ["nex-1"], "q": [1.0]})
    with pytest.raises(FileNotFoundError):
        inject(tmp_path, inflow)


def test_strip_routing_keeps_backup(tmp_path):
    real = tmp_path / "realization.json"
    bak = tmp_path / "realization.json.bak"
    real.write_text(json.dumps({"global": {}, "routing": {"t_route_config_file_with_path": "x"}}))
    strip_routing(real, bak)
    assert "routing" not in json.loads(real.read_text())
    assert "routing" in json.loads(bak.read_text())


def test_inject_skips_zero_inflow(tmp_path):
    write_nex(tmp_path / "nex-1_output.csv", [1.0, 2.0])
    before = (tmp_path / "nex-1_output.csv").read_text()
    inflow = pd.DataFrame(
        {"time": pd.date_range("2026-11-24 12:00", periods=2, freq="h"), "nex_id": "nex-1", "q": [0.0, 0.0]}
    )
    assert inject(tmp_path, inflow).empty
    assert (tmp_path / "nex-1_output.csv").read_text() == before


def test_inject_keeps_ngen_line_format(tmp_path):
    # t-route's nexus reformat splits on ", "; any other separator drops the nexus
    write_nex(tmp_path / "nex-1_output.csv", [1.5])
    inflow = pd.DataFrame({"time": ["2026-11-24 12:00:00"], "nex_id": ["nex-1"], "q": [2.0]})
    inject(tmp_path, inflow)
    assert (tmp_path / "nex-1_output.csv").read_text() == "0, 2026-11-24 12:00:00, 3.5\n"


def test_inject_routing_only_format(tmp_path):
    # forcingprocessor writes nex-<id>.csv with no space after commas
    (tmp_path / "nex-1.csv").write_text("0,2026-11-24 12:00:00,0.5\n1,2026-11-24 13:00:00,0.5\n")
    inflow = pd.DataFrame(
        {"time": pd.date_range("2026-11-24 12:00", periods=2, freq="h"), "nex_id": "nex-1", "q": [2.0, 3.0]}
    )
    inject(tmp_path, inflow)
    assert (tmp_path / "nex-1.csv").read_text() == "0,2026-11-24 12:00:00,2.5\n1,2026-11-24 13:00:00,3.5\n"


def test_inject_missing_nexus_uses_template_naming(tmp_path):
    (tmp_path / "nex-1.csv").write_text("0,2026-11-24 12:00:00,0.5\n")
    inflow = pd.DataFrame({"time": ["2026-11-24 12:00:00"], "nex_id": ["nex-2"], "q": [4.0]})
    inject(tmp_path, inflow)
    assert (tmp_path / "nex-2.csv").read_text() == "0,2026-11-24 12:00:00,4.0\n"
