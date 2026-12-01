"""
Add NWM boundary inflow at VPU inlets to nexus lateral inflow files before t-route reads them.
Handles ngen outputs (nex-*_output.csv) and routing-only forcingprocessor outputs (nex-*.csv).
Also strips/restores the routing block so ngen can run without t-route.
"""

import argparse
import json
import shutil
from pathlib import Path

import pandas as pd

NEX_COLUMNS = ["idx", "time", "flow"]


def read_nexus(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path, header=None, names=NEX_COLUMNS, skipinitialspace=True)
    df["time"] = pd.to_datetime(df["time"])
    return df


def separator(path: Path) -> str:
    # keep each file's own delimiter; t-route's ngen reformat splits on ", "
    return ", " if ", " in path.read_text().split("\n", 1)[0] else ","


def write_nexus(df: pd.DataFrame, path: Path, sep: str = ", "):
    times = df["time"].dt.strftime("%Y-%m-%d %H:%M:%S")
    lines = [f"{i}{sep}{t}{sep}{q}" for i, t, q in zip(df["idx"], times, df["flow"])]
    path.write_text("\n".join(lines) + "\n")


def nexus_path(nexus_dir: Path, nex_id: str):
    for name in (f"{nex_id}_output.csv", f"{nex_id}.csv"):
        if (nexus_dir / name).exists():
            return nexus_dir / name
    return None


def inject(nexus_dir: Path, inflow: pd.DataFrame) -> pd.DataFrame:
    """
    Add boundary inflow to each receiving nexus file, matching on time.

    Parameters:
    - nexus_dir: dir with nex-*_output.csv (ngen) or nex-*.csv (routing-only) files
    - inflow: DataFrame with columns time, nex_id, q

    Returns:
    - summary: one row per nexus with matched steps and mean added flow
    """
    inflow = inflow.copy()
    inflow["time"] = pd.to_datetime(inflow["time"])
    template = next(nexus_dir.glob("nex-*.csv"), None)
    if template is None:
        raise FileNotFoundError(f"No nex-*.csv files in {nexus_dir}")

    summary = []
    for nex_id, grp in inflow.groupby("nex_id"):
        if not grp["q"].any():
            continue  # nothing to add, leave ngen's file untouched
        path = nexus_path(nexus_dir, nex_id)
        if path is not None:
            nex = read_nexus(path)
        else:
            # receiving nexus has no local lateral inflow, start from zero flow in the template's naming
            suffix = "_output.csv" if template.name.endswith("_output.csv") else ".csv"
            path = nexus_dir / f"{nex_id}{suffix}"
            nex = read_nexus(template).assign(flow=0.0)
        sep = separator(template if not path.exists() else path)
        q = grp.set_index("time")["q"].sort_index()
        # hold first/last NWM value where ngen steps fall outside the NWM horizon
        q_on_nex = q.reindex(q.index.union(nex["time"])).ffill().bfill().loc[nex["time"]]
        matched = int(nex["time"].isin(q.index).sum())
        nex["flow"] = nex["flow"].to_numpy() + q_on_nex.to_numpy()
        write_nexus(nex, path, sep)
        summary.append(
            {"nex_id": nex_id, "steps": len(nex), "matched": matched, "mean_q_added": q_on_nex.mean()}
        )
    return pd.DataFrame(summary)


def strip_routing(realization: Path, backup: Path):
    shutil.copy(realization, backup)
    real = json.loads(realization.read_text())
    real.pop("routing", None)
    realization.write_text(json.dumps(real, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_s = sub.add_parser("strip-routing", help="Remove routing so ngen skips t-route")
    p_s.add_argument("--realization", type=Path, required=True)
    p_s.add_argument("--backup", type=Path, required=True)

    p_r = sub.add_parser("restore-routing", help="Put the original realization back")
    p_r.add_argument("--realization", type=Path, required=True)
    p_r.add_argument("--backup", type=Path, required=True)

    p_i = sub.add_parser("inject", help="Add boundary inflow to nexus outputs")
    p_i.add_argument("--nexus_dir", type=Path, required=True)
    p_i.add_argument("--inflow", type=Path, required=True)

    args = parser.parse_args()
    if args.cmd == "strip-routing":
        strip_routing(args.realization, args.backup)
    elif args.cmd == "restore-routing":
        shutil.move(args.backup, args.realization)
    else:
        summary = inject(args.nexus_dir, pd.read_csv(args.inflow))
        print(summary.to_string(index=False))
        if summary.empty:
            print("All boundary inflow is zero, nexus files unchanged")
        elif (summary["matched"] == 0).any():
            raise SystemExit("Boundary inflow times do not overlap ngen output times")


if __name__ == "__main__":
    main()
