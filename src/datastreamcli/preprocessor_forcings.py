"""
Build ngen forcings with NGIAB_data_preprocess from a datastream conf_pp.json.

Runs inside the awiciroh/preprocessor image, which provides data_processing.
Mirrors data_processing.forcings.create_forcings, minus its fixed output layout
and the CONUS hydrofabric check the preprocessor's own forcings CLI performs.
"""

import argparse, json, shutil
from pathlib import Path


def main(conf_path):
    import geopandas as gpd
    from data_processing.dask_utils import shutdown_cluster
    from data_processing.dataset_utils import save_and_clip_dataset
    from data_processing.datasets import load_aorc_zarr, load_v3_retrospective_zarr
    from data_processing.forcings import compute_zonal_stats

    with open(conf_path) as fp:
        conf = json.load(fp)

    start = conf["start_time"].replace(" ", "T")
    end = conf["end_time"].replace(" ", "T")
    output_file = Path(conf["output_file"])
    work_dir = Path(conf["work_dir"])
    forcings_dir = work_dir / "forcings"
    (forcings_dir / "temp").mkdir(parents=True, exist_ok=True)
    # leave dask worker count at its default; one worker per core OOMs on large domains

    if conf["source"] == "nwm":
        data = load_v3_retrospective_zarr()
    elif conf["source"] == "aorc":
        data = load_aorc_zarr(int(start[:4]), int(end[:4]))
    else:
        raise ValueError(f"preprocessor source {conf['source']} not understood")

    gdf = gpd.read_file(conf["gpkg_file"], layer="divides")
    cached = save_and_clip_dataset(
        data, gdf, start, end, forcings_dir / "raw_gridded_data.nc"
    )
    gdf = gdf.to_crs(cached.crs)
    # zarr y is ascending; exactextract's raster source expects top-to-bottom rows
    cached = cached.isel(y=slice(None, None, -1))
    compute_zonal_stats(gdf, cached, forcings_dir, conf.get("precip_max_gap", 6))
    cached.close()
    shutdown_cluster()

    output_file.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(forcings_dir / "forcings.nc"), output_file)
    shutil.rmtree(work_dir)
    print(f"Created forcings file: {output_file}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("conf", help="path to conf_pp.json")
    main(parser.parse_args().conf)
