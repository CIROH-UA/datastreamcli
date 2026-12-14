import pytest, json
from datetime import datetime, timezone, timedelta
from datastreamcli.configure_datastream import create_confs, choose_forcing_processor
from pathlib import Path
import shutil, copy, sqlite3

SCRIPT_DIR = Path(__file__).resolve().parent
DATA_DIR = SCRIPT_DIR / "data"
METADATA_DIR = DATA_DIR / "datastream-metadata"
DATASTREAM_DIR = SCRIPT_DIR.parent
REALIZATION_FILE = "realization_sloth_nom_cfe_pet.json"
REALIZATION_ORIG = DATASTREAM_DIR / "configs/ngen" / REALIZATION_FILE
NGEN_RUN_CONF_DIR = DATA_DIR / "ngen-run" / "config"
REALIZATION_RUN = NGEN_RUN_CONF_DIR / "realization.json"
REALIZATION_META_USER = METADATA_DIR / "realization_user.json"
REALIZATION_META_DS = METADATA_DIR / "realization_datastream.json"
CONF_NWM = METADATA_DIR / "conf_nwmurl.json"
CONF_FP = METADATA_DIR / "conf_fp.json"
CONF_PP = METADATA_DIR / "conf_pp.json"
CONF_DATASTREAM = METADATA_DIR / "conf_datastream.json"


class Inputs:
    def __init__(
        self,
        docker_mount="",
        start_date=None,
        end_date="",
        data_dir="",
        geopackage="",
        geopackage_provided="",
        resource_path="",
        forcings="",
        forcing_source="",
        subset_id_type="",
        subset_id="",
        hydrofabric_version="",
        nprocs=None,
        host_os="",
        united_conus="",
        domain_name="Not Specified",
        forcing_split_vpu="",
        realization="",
        realization_provided="",
        troute_restart="",
        troute_crosswalk="",
        s3_bucket="",
        s3_prefix="",
        ngen_bmi_confs="",
        forcing_processor="auto",
    ):
        self.docker_mount = docker_mount
        self.start_date = start_date
        self.end_date = end_date
        self.data_dir = data_dir
        self.geopackage = geopackage
        self.geopackage_provided = geopackage_provided
        self.resource_path = resource_path
        self.forcings = forcings
        self.forcing_source = forcing_source
        self.subset_id_type = subset_id_type
        self.subset_id = subset_id
        self.hydrofabric_version = hydrofabric_version
        self.nprocs = nprocs if nprocs is not None else os.cpu_count()
        self.host_os = host_os
        self.united_conus = united_conus
        self.domain_name = domain_name
        self.forcing_split_vpu = forcing_split_vpu
        self.realization = realization
        self.realization_provided = realization_provided
        self.troute_restart = troute_restart
        self.troute_crosswalk = troute_crosswalk
        self.s3_bucket = s3_bucket
        self.s3_prefix = s3_prefix
        self.ngen_bmi_confs = ngen_bmi_confs
        self.forcing_processor = forcing_processor


inputs = Inputs(
    docker_mount="/mounted_dir",
    start_date="202406100000",
    end_date="202406102300",
    data_dir=str(DATA_DIR),
    geopackage=str(DATA_DIR / "palisade.gpkg"),
    geopackage_provided=str(DATA_DIR / "palisade.gpkg"),
    resource_path="",
    forcings="",
    forcing_source="NWM_RETRO_V3",
    subset_id_type="",
    subset_id="",
    hydrofabric_version="",
    nprocs=2,
    host_os="Linux",
    united_conus=False,
    domain_name="",
    forcing_split_vpu="",
    realization=str(REALIZATION_ORIG),
    realization_provided=str(REALIZATION_ORIG),
    troute_restart="",
    troute_crosswalk="",
    s3_bucket="",
    s3_prefix="",
    ngen_bmi_confs="",
)

# tests below mutate `inputs`; keep a pristine copy
BASE_INPUTS = copy.deepcopy(inputs)


def fresh_inputs(**overrides):
    args = copy.deepcopy(BASE_INPUTS)
    for key, value in overrides.items():
        setattr(args, key, value)
    return args


@pytest.fixture(autouse=True)
def clean_dir():
    if DATA_DIR.exists():
        shutil.rmtree(DATA_DIR)
    DATA_DIR.mkdir(parents=True, exist_ok=True)


def check_paths():
    for path in [
        CONF_NWM,
        CONF_FP,
        CONF_DATASTREAM,
        REALIZATION_META_USER,
        REALIZATION_META_DS,
        REALIZATION_RUN,
    ]:
        assert path.exists(), f"Path does not exist: {path}"


def test_conf_basic():
    create_confs(inputs)
    check_paths()

    with open(CONF_FP, "r") as fp:
        data = json.load(fp)
    assert data["storage"]["output_path"] == "/mounted_dir/ngen-run"
    assert (
        data["forcing"]["gpkg_file"][0]
        == "/mounted_dir/datastream-resources/config/palisade.gpkg"
    )


def test_conf_daily():
    inputs.start_date = "DAILY"
    inputs.end_date = ""
    inputs.forcing_source = "NWM_V3"
    create_confs(inputs)
    check_paths()

    with open(REALIZATION_RUN, "r") as fp:
        data = json.load(fp)
    start = datetime.strptime(data["time"]["start_time"], "%Y-%m-%d %H:%M:%S")
    assert start.day == datetime.now(timezone.utc).day

    with open(CONF_NWM, "r") as fp:
        data = json.load(fp)
    assert data["urlbaseinput"] == 7


def test_conf_daily_pick():
    inputs.start_date = "DAILY"
    inputs.end_date = "202006200000"
    inputs.forcing_source = "NWM_RETRO_V3"
    create_confs(inputs)
    check_paths()

    with open(REALIZATION_RUN, "r") as fp:
        data = json.load(fp)
    start = datetime.strptime(data["time"]["start_time"], "%Y-%m-%d %H:%M:%S")
    assert start.day == datetime.strptime(inputs.end_date, "%Y%m%d%H%M%S").day

    with open(CONF_NWM, "r") as fp:
        data = json.load(fp)
    assert data["urlbaseinput"] == 4


def test_conf_daily_short_range_init00():
    inputs.start_date = "DAILY"
    inputs.end_date = ""
    inputs.forcing_source = "NWM_V3_SHORT_RANGE_00"
    create_confs(inputs)
    check_paths()

    with open(REALIZATION_RUN, "r") as fp:
        data = json.load(fp)
    start = datetime.strptime(data["time"]["start_time"], "%Y-%m-%d %H:%M:%S")
    end = datetime.strptime(data["time"]["end_time"], "%Y-%m-%d %H:%M:%S")
    assert start.day == datetime.now(timezone.utc).day
    assert end.day == datetime.now(timezone.utc).day
    assert end.hour == 18

    with open(CONF_NWM, "r") as fp:
        data = json.load(fp)
    assert data["urlbaseinput"] == 7
    assert data["runinput"] == 1


def test_conf_daily_short_range_init15():
    inputs.start_date = "DAILY"
    inputs.end_date = ""
    inputs.forcing_source = "NWM_V3_SHORT_RANGE_15"
    create_confs(inputs)
    check_paths()

    with open(REALIZATION_RUN, "r") as fp:
        data = json.load(fp)
    start = datetime.strptime(data["time"]["start_time"], "%Y-%m-%d %H:%M:%S")
    end = datetime.strptime(data["time"]["end_time"], "%Y-%m-%d %H:%M:%S")
    assert (start.day == (datetime.now(timezone.utc)).day) or (
        start.day == (datetime.now(timezone.utc) - timedelta(days=1)).day
    )
    assert start.hour == 16
    assert (end.day == (datetime.now(timezone.utc) + timedelta(days=1)).day) or (
        end.day == (datetime.now(timezone.utc)).day
    )
    assert end.hour == 9

    with open(CONF_NWM, "r") as fp:
        data = json.load(fp)
    assert data["urlbaseinput"] == 7
    assert data["runinput"] == 1


def test_conf_daily_short_range_init23():
    inputs.start_date = "DAILY"
    inputs.end_date = ""
    inputs.forcing_source = "NWM_V3_SHORT_RANGE_23"
    create_confs(inputs)
    check_paths()

    with open(REALIZATION_RUN, "r") as fp:
        data = json.load(fp)
    start = datetime.strptime(data["time"]["start_time"], "%Y-%m-%d %H:%M:%S")
    end = datetime.strptime(data["time"]["end_time"], "%Y-%m-%d %H:%M:%S")
    now = datetime.now(timezone.utc)
    cycle_day = now if now.hour >= 23 else now - timedelta(days=1)
    expected_start = cycle_day.replace(
        hour=23, minute=0, second=0, microsecond=0, tzinfo=None
    ) + timedelta(hours=1)
    assert start == expected_start
    assert end == expected_start + timedelta(hours=17)

    with open(CONF_NWM, "r") as fp:
        data = json.load(fp)
    assert data["urlbaseinput"] == 7
    assert data["runinput"] == 1


def test_conf_daily_medium_range_init00_member0():
    inputs.start_date = "DAILY"
    inputs.end_date = ""
    inputs.forcing_source = "NWM_V3_MEDIUM_RANGE_00_0"
    create_confs(inputs)
    check_paths()

    with open(REALIZATION_RUN, "r") as fp:
        data = json.load(fp)
    start = datetime.strptime(data["time"]["start_time"], "%Y-%m-%d %H:%M:%S")
    end = datetime.strptime(data["time"]["end_time"], "%Y-%m-%d %H:%M:%S")
    assert start.day == datetime.now(timezone.utc).day
    assert start.hour == 1
    assert end.day == (datetime.now(timezone.utc) + timedelta(days=10)).day
    assert end.hour == 0

    with open(CONF_NWM, "r") as fp:
        data = json.load(fp)
    assert data["urlbaseinput"] == 7
    assert data["runinput"] == 2
    assert data["meminput"] == 0


def test_conf_daily_medium_range_init12_member3():
    inputs.start_date = "DAILY"
    inputs.end_date = ""
    inputs.forcing_source = "NWM_V3_MEDIUM_RANGE_12_3"
    create_confs(inputs)
    check_paths()

    with open(REALIZATION_RUN, "r") as fp:
        data = json.load(fp)
    start = datetime.strptime(data["time"]["start_time"], "%Y-%m-%d %H:%M:%S")
    end = datetime.strptime(data["time"]["end_time"], "%Y-%m-%d %H:%M:%S")
    assert (
        start.day == (datetime.now(timezone.utc)).day
        or start.day == (datetime.now(timezone.utc) - timedelta(days=1)).day
    )
    assert start.hour == 13
    assert (
        end.day == (datetime.now(timezone.utc) + timedelta(days=10)).day
        or end.day == (datetime.now(timezone.utc) + timedelta(days=9)).day
        or end.day == (datetime.now(timezone.utc) + timedelta(days=8)).day
    )
    assert end.hour == 0

    with open(CONF_NWM, "r") as fp:
        data = json.load(fp)
    assert data["urlbaseinput"] == 7
    assert data["runinput"] == 2
    assert data["meminput"] == 3


def test_conf_daily_noamds():
    inputs.start_date = "DAILY"
    inputs.end_date = ""
    inputs.forcing_source = "NOMADS_MEDIUM_RANGE_00_0"
    create_confs(inputs)
    check_paths()

    with open(REALIZATION_RUN, "r") as fp:
        data = json.load(fp)
    start = datetime.strptime(data["time"]["start_time"], "%Y-%m-%d %H:%M:%S")
    end = datetime.strptime(data["time"]["end_time"], "%Y-%m-%d %H:%M:%S")
    assert start.day == datetime.now(timezone.utc).day
    assert end.day == (datetime.now(timezone.utc).replace(hour=1) + timedelta(hours=240 - 1)).day
    assert end.hour == 0

    with open(CONF_NWM, "r") as fp:
        data = json.load(fp)
    assert data["urlbaseinput"] == 1
    assert data["runinput"] == 2


def test_conf_daily_noamds_postprocessed():
    inputs.start_date = "DAILY"
    inputs.end_date = ""
    inputs.forcing_source = "NOMADS_POSTPROCESSED_MEDIUM_RANGE_00_0"
    create_confs(inputs)
    check_paths()

    with open(REALIZATION_RUN, "r") as fp:
        data = json.load(fp)
    start = datetime.strptime(data["time"]["start_time"], "%Y-%m-%d %H:%M:%S")
    assert start.day == datetime.now(timezone.utc).day

    with open(CONF_NWM, "r") as fp:
        data = json.load(fp)
    assert data["urlbaseinput"] == 2
    assert data["runinput"] == 2


def test_conf_daily_assim_split_vpu_s3out():
    inputs.start_date = "DAILY"
    inputs.end_date = ""
    inputs.forcing_source = "NWM_V3_ANALYSIS_ASSIM"
    inputs.forcing_split_vpu = "01,02,03W,16"
    inputs.s3_bucket = "ciroh-community-ngen-datastream"
    inputs.s3_prefix = "test/cicd/datastream/pytest"
    create_confs(inputs)
    check_paths()

    with open(REALIZATION_RUN, "r") as fp:
        data = json.load(fp)
    start = datetime.strptime(data["time"]["start_time"], "%Y-%m-%d %H:%M:%S")
    end = datetime.strptime(data["time"]["end_time"], "%Y-%m-%d %H:%M:%S")
    assert start.hour == 22
    assert (
        start.day == (datetime.now(timezone.utc)).day
        or start.day == (datetime.now(timezone.utc) - timedelta(days=1)).day
    )
    assert (
        end.day == (datetime.now(timezone.utc) + timedelta(days=1)).day
        or end.day == (datetime.now(timezone.utc)).day
    )
    assert end.hour == 1

    with open(CONF_NWM, "r") as fp:
        data = json.load(fp)
    assert data["urlbaseinput"] == 7
    assert data["runinput"] == 5
    assert len(data["lead_time"]) == 3

    with open(CONF_FP, "r") as fp:
        data = json.load(fp)
    assert len(data["forcing"]["gpkg_file"]) == 4
    assert data["storage"]["output_path"].startswith(
        "s3://ciroh-community-ngen-datastream/test/cicd/datastream/pytest"
    )


def test_conf_daily_assim_extend_split_vpu_s3out():
    inputs.start_date = "DAILY"
    inputs.end_date = ""
    inputs.forcing_source = "NWM_V3_ANALYSIS_ASSIM_EXTEND_16"
    inputs.forcing_split_vpu = "01,02,03W,16"
    inputs.s3_bucket = "ciroh-community-ngen-datastream"
    inputs.s3_prefix = "test/cicd/datastream/pytest"
    create_confs(inputs)
    check_paths()

    with open(REALIZATION_RUN, "r") as fp:
        data = json.load(fp)
    start = datetime.strptime(data["time"]["start_time"], "%Y-%m-%d %H:%M:%S")
    end = datetime.strptime(data["time"]["end_time"], "%Y-%m-%d %H:%M:%S")
    assert start.hour == 13
    assert (
        start.day == (datetime.now(timezone.utc)).day
        or start.day == (datetime.now(timezone.utc) - timedelta(days=1)).day
        or start.day == (datetime.now(timezone.utc) - timedelta(days=2)).day
    )
    assert (
        end.day == (datetime.now(timezone.utc) + timedelta(days=1)).day
        or end.day == (datetime.now(timezone.utc)).day
        or end.day == (datetime.now(timezone.utc) - timedelta(days=1)).day
    )
    assert end.hour == 16

    with open(CONF_NWM, "r") as fp:
        data = json.load(fp)
    assert data["urlbaseinput"] == 7
    assert data["runinput"] == 6
    assert data["fcst_cycle"][0] == 16
    assert len(data["lead_time"]) == 28

    with open(CONF_FP, "r") as fp:
        data = json.load(fp)
    assert len(data["forcing"]["gpkg_file"]) == 4
    assert data["storage"]["output_path"].startswith(
        "s3://ciroh-community-ngen-datastream/test/cicd/datastream/pytest"
    )


def test_conf_forcings_provided():
    inputs.start_date = "202410300100"
    inputs.end_date = "202410300400"
    inputs.forcing_source = ""
    inputs.forcings = "test_file.nc"
    inputs.forcing_split_vpu = "01,02,03W,16"
    inputs.s3_bucket = ""
    inputs.s3_prefix = ""
    create_confs(inputs)
    check_paths()

    with open(REALIZATION_RUN, "r") as fp:
        data = json.load(fp)
    start = datetime.strptime(data["time"]["start_time"], "%Y-%m-%d %H:%M:%S")
    end = datetime.strptime(data["time"]["end_time"], "%Y-%m-%d %H:%M:%S")
    assert start.hour == 1
    assert start.day == 30
    assert end.hour == 4
    assert end.day == 30


def test_conf_daily_routingonly():
    inputs.start_date = "DAILY"
    inputs.end_date = ""
    inputs.forcing_source = "NWM_V3_CHRTOUT_SHORT_RANGE_00"
    inputs.forcings = ""
    create_confs(inputs)
    check_paths()

    with open(CONF_NWM, "r") as fp:
        data = json.load(fp)
    assert data["varinput"] == 1
    assert data["urlbaseinput"] == 7

    with open(CONF_FP, "r") as fp:
        data = json.load(fp)
    assert data["storage"]["output_file_type"] == ["csv"]
    assert (
        data["forcing"]["map_file"]
        == "s3://ciroh-community-ngen-datastream/mappings/nwm_to_ngen_map.json"
    )

    with open(REALIZATION_RUN, "r") as fp:
        data = json.load(fp)
    assert data["global"]["forcing"]["path"] == "./config/troute.yaml"


def test_conf_retro_routingonly():
    inputs.start_date = "202406100000"
    inputs.end_date = "202406102300"
    inputs.forcing_source = "NWM_RETRO_V3_CHRTOUT_SHORT_RANGE_00"
    create_confs(inputs)
    check_paths()

    with open(CONF_NWM, "r") as fp:
        data = json.load(fp)
    assert data["selected_object_type"] == [2]
    assert data["selected_var_types"] == [1]


def test_conf_routing_restart():
    inputs.start_date = "202406100000"
    inputs.end_date = "202406100000"
    inputs.forcing_source = "NWM_V3_ANALYSIS_ASSIM_RESTART_CHRT_00"
    create_confs(inputs)
    check_paths()

    with open(CONF_NWM, "r") as fp:
        data = json.load(fp)
    assert data["varinput"] == 1
    assert data["urlbaseinput"] == 7
    assert data["runinput"] == 5
    assert data["fcst_cycle"][0] == 0
    assert len(data["lead_time"]) == 1

    with open(CONF_FP, "r") as fp:
        data = json.load(fp)
    assert data["storage"]["output_file_type"] == ["netcdf"]
    assert (
        data["forcing"]["restart_map_file"]
        == "s3://ciroh-community-ngen-datastream/resources/v2.2_hydrofabric/troute_restart/hf2.2_ref_hf_catchment_map.json"
    )
    assert (
        data["forcing"]["crosswalk_file"]
        == "s3://ciroh-community-ngen-datastream/resources/v2.2_hydrofabric/troute_restart/crosswalk.nc"
    )
    assert (
        data["forcing"]["routelink_file"]
        == "s3://ciroh-community-ngen-datastream/resources/v2.2_hydrofabric/troute_restart/RouteLink_CONUS.nc"
    )


def make_gpkg(ncat, weights=True):
    # just enough geopackage for the auto selector to count divides
    path = DATA_DIR / "palisade.gpkg"
    with sqlite3.connect(path) as con:
        con.execute("create table divides (divide_id text)")
        con.executemany(
            "insert into divides values (?)", [(f"cat-{i}",) for i in range(ncat)]
        )
        if weights:
            con.execute('create table "forcing-weights" (divide_id text)')
    con.close()


@pytest.fixture
def cores8(monkeypatch):
    monkeypatch.setattr("datastreamcli.configure_datastream.os.cpu_count", lambda: 8)


def test_conf_auto_short_retro_uses_forcingprocessor(cores8):
    make_gpkg(2810)
    create_confs(fresh_inputs(nprocs=8))
    check_paths()
    assert not CONF_PP.exists()


def test_conf_auto_long_retro_uses_preprocessor(cores8):
    make_gpkg(2810)
    create_confs(
        fresh_inputs(start_date="202406100000", end_date="202406192300", nprocs=8)
    )
    assert CONF_PP.exists()
    assert not CONF_FP.exists()
    assert not CONF_NWM.exists()

    with open(CONF_PP, "r") as fp:
        data = json.load(fp)
    assert data["gpkg_file"] == "/mounted_dir/datastream-resources/config/palisade.gpkg"
    assert data["start_time"] == "2024-06-10 00:00:00"
    assert data["end_time"] == "2024-06-19 23:00:00"
    assert data["source"] == "nwm"
    assert data["output_file"] == "/mounted_dir/ngen-run/forcings/palisade_forcings.nc"

    with open(REALIZATION_RUN, "r") as fp:
        data = json.load(fp)
    assert data["global"]["forcing"]["provider"] == "NetCDF"
    assert data["global"]["forcing"]["path"] == "./forcings"
    assert data["time"]["end_time"] == "2024-06-19 23:00:00"

    with open(CONF_DATASTREAM, "r") as fp:
        data = json.load(fp)
    assert data["globals"]["forcing_processor"] == "auto"
    assert data["preprocessor"]["source"] == "nwm"


def test_conf_auto_vpu_long_retro_uses_forcingprocessor(cores8):
    make_gpkg(11204)
    create_confs(
        fresh_inputs(start_date="202006200000", end_date="202009172300", nprocs=8)
    )
    assert CONF_FP.exists()
    assert not CONF_PP.exists()


def test_conf_auto_vpu_without_weights_uses_preprocessor(cores8):
    # forcingprocessor would spend ~130 s computing weights for 11204 catchments
    make_gpkg(11204, weights=False)
    create_confs(fresh_inputs(nprocs=8))
    assert CONF_PP.exists()
    assert not CONF_FP.exists()


def test_conf_auto_unreadable_gpkg_uses_forcingprocessor(cores8):
    create_confs(
        fresh_inputs(start_date="202406100000", end_date="202406192300", nprocs=8)
    )
    assert CONF_FP.exists()
    assert not CONF_PP.exists()


# measured winners from the #115 benchmark: (catchments, hourly steps, vCPU, faster tool)
# forcingprocessor times exclude weight calc; VPU_09 x 240 h on 16 vCPU tied and is omitted
BENCHMARK_WINNERS = [
    (ncat, nts, cores, winner)
    for ncat, nts, winners in [
        (50, 24, "FFF"),
        (50, 240, "PPP"),
        (50, 2160, "PPP"),
        (2810, 24, "FFF"),
        (2810, 240, "PPP"),
        (2810, 2160, "PPP"),
        (11204, 24, "FFF"),
        (11204, 240, "F-P"),
        (11204, 2160, "FFF"),
    ]
    for cores, winner in zip((32, 16, 8), winners)
    if winner != "-"
]


@pytest.mark.parametrize("ncat,nts,cores,winner", BENCHMARK_WINNERS)
def test_auto_matches_benchmark(ncat, nts, cores, winner):
    expected = {"F": "forcingprocessor", "P": "preprocessor"}[winner]
    assert (
        choose_forcing_processor(
            "auto", "NWM_RETRO_V3", "", nts, ncat, fp_cores=cores, pp_cores=cores
        )
        == expected
    )


def test_conf_forced_forcingprocessor_long_retro():
    create_confs(
        fresh_inputs(
            start_date="202406100000",
            end_date="202407100000",
            forcing_processor="forcingprocessor",
        )
    )
    check_paths()
    assert not CONF_PP.exists()


def test_conf_forced_preprocessor_short_retro():
    create_confs(fresh_inputs(forcing_processor="preprocessor"))
    assert CONF_PP.exists()
    assert not CONF_FP.exists()


def test_conf_auto_long_operational_uses_forcingprocessor():
    create_confs(
        fresh_inputs(
            start_date="202406100000",
            end_date="202407100000",
            forcing_source="NOMADS_OPERATIONAL",
        )
    )
    assert CONF_FP.exists()
    assert not CONF_PP.exists()


@pytest.mark.parametrize(
    "overrides",
    [
        {"forcing_source": "NWM_V3"},
        {"forcing_source": "NWM_RETRO_V2"},
        {"forcing_source": "NWM_RETRO_V3_CHRTOUT_SHORT_RANGE_00"},
        {"s3_bucket": "some-bucket", "s3_prefix": "prefix"},
        {"forcings": "test_file.nc"},
    ],
)
def test_conf_forced_preprocessor_unsupported(overrides):
    with pytest.raises(ValueError):
        create_confs(fresh_inputs(forcing_processor="preprocessor", **overrides))


def test_conf_auto_aorc_uses_preprocessor():
    make_gpkg(11204)
    create_confs(fresh_inputs(forcing_source="AORC"))
    assert CONF_PP.exists()
    assert not CONF_FP.exists()
    assert not CONF_NWM.exists()
    with open(CONF_PP, "r") as fp:
        data = json.load(fp)
    assert data["source"] == "aorc"
    assert data["start_time"] == "2024-06-10 00:00:00"


@pytest.mark.parametrize(
    "overrides",
    [
        {"forcing_processor": "forcingprocessor"},
        {"s3_bucket": "some-bucket", "s3_prefix": "prefix"},
        {"start_date": "DAILY", "end_date": ""},
    ],
)
def test_conf_aorc_unsupported(overrides):
    with pytest.raises(ValueError):
        create_confs(fresh_inputs(forcing_source="AORC", **overrides))
