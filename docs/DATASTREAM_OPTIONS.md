Below is the output of `./scripts/datastream -h`. A more in depth of each option is given in the table below.

```
Usage: ./scripts/datastream [options]
Either provide a datastream configuration file
  -c, --CONF_FILE           <Path to datastream configuration file>
or run with cli args
  -s, --START_DATE          <YYYYMMDDHHMM or "DAILY">
  -e, --END_DATE            <YYYYMMDDHHMM>
  -C, --FORCING_SOURCE      <Forcing source option>
  -P, --FORCING_PROCESSOR   <auto, forcingprocessor, or preprocessor>
  -d, --DATA_DIR            <Path to write to>
  -R, --REALIZATION         <Path to realization file>
  -g, --GEOPACKAGE          <Path to geopackage file>
  -I, --SUBSET_ID           <Hydrofabric id to subset>
  -i, --SUBSET_ID_TYPE      <Hydrofabric id type>
  -v, --HYDROFABRIC_VERSION <Hydrofabric version>
  -D, --DOMAIN_NAME         <Name for spatial domain>
  -r, --RESOURCE_DIR        <Path to resource directory>
  -f, --NWM_FORCINGS_DIR    <Path to nwm forcings directory>
  -N, --NGEN_BMI_CONFS      <Path to ngen BMI config directory>
  -F, --NGEN_FORCINGS       <Path to ngen forcings directory, tarball, or netcdf>
  -t, --TROUTE_RESTART      <Path to t-route restart file>
  -w, --TROUTE_CROSSWALK    <Path to t-route restart crosswalk file>
  -S, --S3_BUCKET           <s3 bucket to write output to>
  -o, --S3_PREFIX           <File prefix within s3 bucket>
  -n, --NPROCS              <Process limit>
  -y, --DRYRUN              <True to skip calculations>
  -E, --EVAL                <True to run TEEHR evaluation service>
  -L, --LSTM_ENS_MEMBERS    <LSTM ensemble members. 012345>

  ```

### Explanation of cli args (or variables in defined in `CONF_FILE`)
| Field               | Flag | Description              | Required   |
|---------------------|------|--------------------|------|
| START_DATE          | `-s` |Start simulation time (YYYYMMDDHHMM) or "DAILY" | :white_check_mark: | |
| END_DATE            | `-e` |End simulation time  (YYYYMMDDHHMM) | :white_check_mark: |
| FORCING_SOURCE | `-C` |Select the forcings data provider. NWM sources use the format `NWM_$VERSION_$RUN_TYPE_$INIT_CYCLE_$MEMBER`. Options include NWM_RETRO_V2, NWM_RETRO_V3, NWM_V3_SHORT_RANGE_00, NWM_V3_MEDIUM_RANGE_00_0, NWM_V3_ANALYSIS_ASSIM_16, NWM_V3_ANALYSIS_ASSIM_EXTEND, NOMADS, NOMADS_POSTPROCESSED, AORC. Not every source is available in both forcing tools; see [Forcing sources and tools](#forcing-sources-and-tools). | :white_check_mark: |
| FORCING_PROCESSOR | `-P` |Tool that builds ngen forcings from gridded data. `forcingprocessor` is tuned for VPU-scale domains with few time steps. `preprocessor` ([NGIAB_data_preprocess](https://github.com/CIROH-UA/NGIAB_data_preprocess)) is better suited to small domains over long periods, and writes local output only. A source only one tool supports always uses that tool (see [Forcing sources and tools](#forcing-sources-and-tools)); asking for the other tool is an error. For sources both tools support, `auto` (default) estimates each tool's run time from the hourly step count, the geopackage's catchment count and `forcing-weights` layer, and the cores each tool gets (`NPROCS` for forcingprocessor, all host cores for the preprocessor), then picks the faster one. Roughly, the preprocessor wins on runs of 240+ hours over domains up to a few thousand catchments, and forcingprocessor wins on 24-hour runs and on VPU-scale domains. `auto` falls back to `forcingprocessor` if the geopackage can't be read. Ignored when `NGEN_FORCINGS` or `NWM_FORCINGS_DIR` is given. `-P preprocessor` and `-C AORC` need a datastream image newer than 2.0.0; with older images datastreamcli always uses forcingprocessor. | |
| DATA_DIR           | `-d` |Absolute local path to construct the datastream run. | :white_check_mark: |
| REALIZATION         | `-R` |Path to NextGen realization file | Required here or file exists in `RESOURCE_DIR/config` |
| GEOPACKAGE          | `-g` | Path to hydrofabric, can be s3URI, URL, or local file. Generate file with [hfsubset](https://github.com/lynker-spatial/hfsubsetCLI) or use SUBSET args. | Required here or file exists in `RESOURCE_DIR/config` |
| SUBSET_ID_TYPE      | `-i` | id type corresponding to "id" [See hfsubset for options](https://github.com/LynkerIntel/hfsubset?tab=readme-ov-file#cli-option) | Required here if user is not providing GEOPACKAGE and GEOPACKAGE_ATTR. |
| SUBSET_ID           | `-I` | catchment id to subset [See hfsubset for options](https://github.com/LynkerIntel/hfsubset?tab=readme-ov-file#cli-option) | Required here if user is not providing GEOPACKAGE and GEOPACKAGE_ATTR.  |
| HYDROFABRIC_VERSION | `-v` |$\geq$ v20.1 [See hfsubset for options](https://github.com/LynkerIntel/hfsubset?tab=readme-ov-file#cli-option)  | Required here if user is not providing GEOPACKAGE and GEOPACKAGE_ATTR. |
| DOMAIN_NAME         | `-D` | Name for spatial domain in run, stripped from gpkg if not supplied |  |
| RESOURCE_DIR       | `-r` |Path to directory that contains the datastream resources. More explanation [here](#resource_dir-datastream-resources). |  |
| NWM_FORCINGS_DIR | `-f` |Path to local directory containing nwm files. Alternatively, these file could be stored in RESOURCE_DIR as nwm-forcings. |  |
| NGEN_BMI_CONFS | `-N` |Path to local directory containing NextGen BMI configuration files. Alternatively, these files could be stored in RESOURCE_DIR under `config/`.  See here for [directory structure](#configuration-directory-ngen-runconfig). |  |
| NGEN_FORCINGS  | `-F` | Path to local ngen forcings directory holding ngen forcing csv's or parquet's. Also accepts tarball or netcdf. Alternatively, this file(s) could  be stored in RESOURCE_DIR at `ngen-forcings/`. |  |
| TROUTE_RESTART | `-t` | Path to local t-route restart file. Requires `-w` for use. |  |
| TROUTE_CROSSWALK | `-w` | Path to local t-route restart crosswalk file, linking t-route inputs to specific flowpaths. Required for use with `-t`. |  |
| S3_BUCKET           | `-S` | AWS S3 Bucket to write output to |  |
| S3_PREFIX           | `-o` | Path within S3 bucket to write to |
| DRYRUN             | `-y` | Set to "True" to skip all compute steps. |
| NPROCS              | `-n` | Maximum number of processes to use in any step of  `datastreamcli`. Defaults to `nprocs - 2` |  |
| CONF_FILE            | `-c` | Store CLI args as env variables in a file. |  |
| EVAL | `-E` | Set to "True" to run the TEEHR automated evaluation service on NextGen outputs. |  |
| VERBOSE | `-V` | Set to "True" to output all of forcingprocessor and NGIAB outputs |  |
| LSTM_ENS_MEMBERS |`-L` |  List of integers corresponding to the LSTM ens members bewlow, for example 025| |

#### LSTM Enesmble Member Mapping
```
0:"/ngen/ngen/extern/lstm/trained_neuralhydrology_models/nh_AORC_hourly_25yr_1210_112435_7/config.yml",
1:"/ngen/ngen/extern/lstm/trained_neuralhydrology_models/nh_AORC_hourly_25yr_1210_112435_8/config.yml",
2:"/ngen/ngen/extern/lstm/trained_neuralhydrology_models/nh_AORC_hourly_25yr_1210_112435_9/config.yml",
3:"/ngen/ngen/extern/lstm/trained_neuralhydrology_models/nh_AORC_hourly_25yr_seq999_seed101_0701_143442/config.yml",
4:"/ngen/ngen/extern/lstm/trained_neuralhydrology_models/nh_AORC_hourly_25yr_seq999_seed103_2701_171540/config.yml",
5:"/ngen/ngen/extern/lstm/trained_neuralhydrology_models/nh_AORC_hourly_slope_elev_precip_temp_seq999_seed101_2801_191806/config.yml"
```

### Forcing sources and tools

Which tool can build forcings from each `FORCING_SOURCE`:

| FORCING_SOURCE | forcingprocessor | preprocessor | Notes |
|---|---|---|---|
| NWM_RETRO_V3 | :white_check_mark: | :white_check_mark: | `auto` picks the faster tool |
| NWM_RETRO_V2 | :white_check_mark: | | |
| NWM_V3_* operational (short range, medium range, analysis and assimilation) | :white_check_mark: | | |
| NOMADS, NOMADS_POSTPROCESSED | :white_check_mark: | | |
| AORC | | :white_check_mark: | AORC v1.1 1 km (`s3://noaa-nws-aorc-v1-1-1km`), 1979 onward. Needs explicit `-s`/`-e` (no `DAILY`) and local output (no `-S`). |

The preprocessor writes local output only, so `-S` (S3 output) always uses forcingprocessor.

### Note for supplying file(s) paths
DataStreamCLI is designed to pick up files or folder whether they are local, public, or in AWS s3 object storage.

DataStreamCLI can accept local or non-local paths. The following are all allowed.
```
For file like paths (i.e. providing explicit geopackage path)
1. A local absolute (or relative) path : /home/user/data/nextgen_VPU_09.gpkg
2. A URL : https://ciroh-community-ngen-datastream.s3.us-east-1.amazonaws.com/resources/v2.2_hydrofabric/datastream-resources/VPU_09/config/nextgen_VPU_09.gpkg
3. A s3 URI: s3://ciroh-community-ngen-datastream/resources/v2.2_hydrofabric/datastream-resources/VPU_09/config/nextgen_VPU_09.gpkg

For folder like paths (i.e. providing a resource directory)
1. A local absolute (or relative) folder : /home/user/data/resources/v2.2_hydrofabric/datastream-resources/VPU_09
2. A s3 URI prefix : s3://ciroh-community-ngen-datastream/resources/v2.2_hydrofabric/datastream-resources/VPU_09
```

Note here that DataStreamCLI will treat a s3 URI prefix like a directory.

### Environment variables
DataStreamCLI can find run options in the form of environment variables. These can be set in the `CONF_FILE`. An example file here from the NextGen Research DataStream.

In addition to the run options documented in the table above, the following environment variables can also be set.
| Environment Variable  | Description         |
|---------------------|--------------------|
| NGIAB_TAG | Sets the NextGen In A Box Docker container tag |
| DS_TAG | Sets the datastream Docker container tag |
| FP_TAG | Sets the forcing processor Docker container tag |
| PP_TAG | Sets the preprocessor (`awiciroh/preprocessor`) Docker container tag |
| SKIP_VALIDATION | Set to "True" to bypass DataStreamCLI's built-in input directory validation. |
| SAVE_NGENRUN | Set to "True" to tar the `ngen-run` directory and upload `ngen-run.tar.gz` to S3 (requires `S3_BUCKET`). Defaults to "False". |
