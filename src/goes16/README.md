## 📥 GOES-16 ABI Downloader and Cropper

The script `goes16_download_crop.py` allows you to:

- Download GOES-16 ABI data from AWS (`noaa-goes16` S3 bucket)
- Select a specific ABI channel (e.g., C08)
- Define a date range for download
- Crop and resample data to a specific geographic bounding box
- Save one NetCDF file per day of imagery

### ⚙️ Usage with Makefile

You can execute the downloader/cropper using the provided `Makefile`. An example:

```bash
make goes16-download-crop START=2024-01-01 END=2024-01-01 CHANNEL=08 DIR=./data/goes16/CMI/2024/C08
```

This will create daily NetCDF files (reprojected and cropped) in:

```
data/goes16/CMI/2024/C08/
```

Make sure to set up AWS CLI credentials and install dependencies like `s3fs`, `xarray`, and `pyproj`.

---

## GLM-L2-LCFA: aquisição reutilizável de flashes

`src.goes16.glm_lcfa` oferece a parte de aquisição e leitura dos produtos de
lightning do GOES, sem impor recorte geográfico, janelas de radar ou agregação.
Assim, um projeto consumidor decide a seleção causal e espacial depois de ler
os flashes.

O intervalo é UTC, *timezone-aware* e semiaberto (`[início, fim)`). A listagem
retorna os instantes de início e fim que constam no nome oficial do produto.
O cache padrão fica em `$ATMOSEER_DATA_DIR/goes16/GLM/lcfa` (ou
`./data/goes16/GLM/lcfa`); também pode ser passado explicitamente. Downloads
terminam em arquivo temporário e são promovidos atomicamente, portanto uma
execução interrompida pode ser repetida sem limpar diretórios. A cada chamada,
`provenance.jsonl` registra produto, satélite, caminho NOAA, caminho local,
cobertura e se o arquivo já veio do cache.

```python
from datetime import datetime, timezone

from src.goes16.glm_lcfa import (
    download_lcfa_files,
    list_lcfa_files,
    read_lcfa_flashes,
)

utc = timezone.utc
begin = datetime(2022, 1, 1, 0, 0, tzinfo=utc)
end = datetime(2022, 1, 1, 1, 0, tzinfo=utc)

# G16, G17, G18 e G19 são aceitos conforme seus buckets NOAA públicos.
remote_files = list_lcfa_files(begin, end, satellite="G16")
cached_files = download_lcfa_files(remote_files, max_workers=8)

flashes = read_lcfa_flashes(cached_files[0].local_path)
# Uma linha por flash: flash_lat, flash_lon, flash_energy,
# flash_quality_flag e os demais campos flash_* disponíveis no produto.
# Os offsets de tempo são convertidos para timestamps UTC quando têm unidades CF.
```

O dataframe preserva os metadados do arquivo em `flashes.attrs`, incluindo
`time_coverage_start`, `time_coverage_end` e `source_file`. O consumidor deve
filtrar `flash_quality_flag`, associar os flashes aos instantes do radar e
agregá-los nas janelas/estações que lhe forem adequadas.

Para usar a biblioteca de um checkout do AtmoSeer em outro projeto, instale ou
inclua esse checkout no ambiente Python e mantenha `src` importável. Por
exemplo, a partir da raiz do AtmoSeer: `PYTHONPATH=. python seu_script.py`.
Defina `ATMOSEER_DATA_DIR=/home/ebezerra/ailab/rionowcast_data` se quiser que
o cache compartilhado seja mantido fora do repositório.

## 📦 GOES-16 Feature Extractor

This module provides feature engineering routines to extract physically meaningful variables from GOES-16 ABI satellite imagery. These features can be used to support precipitation nowcasting models.

### 📁 Location

All scripts are contained in:

```
src/goes16/
├── features.py                  # All feature extraction functions
├── main_goes16_features.py     # Command-line script for feature generation
```

### ⚙️ Available Features

| Flag         | Description                                                |
|--------------|------------------------------------------------------------|
| `--pn`       | Cloud depth: difference between channels C09 and C13       |
| `--gtn`      | Glaciation top of clouds: tri-spectral difference (C11,C14,C15) |
| `--fa`       | Temporal derivative of upward flux (based on C13)          |
| `--wv_grad`  | Water vapor gradient: difference C09 - C08                 |
| `--li_proxy` | Stability proxy: difference C14 - C13                      |
| `--toct`     | Cloud Top Temperature (C13 raw)                            |
| `--pn_std`   | Spatial texture (std) of cloud depth (PN)                  |
| `--verbose`  | Print progress messages by year and file count             |

### 🚀 How to Run

Use the Makefile to extract selected features. An example:

```bash
make goes16-features FEATS="--pn --gtn --fa --wv_grad --li_proxy --toct --pn_std --verbose"
```


### 📂 Expected Input Structure

GOES-16 ABI data must be organized as follows:

```
data/
├── goes16/
│   ├── CMI/
│   │   └── <year>/
│   │       ├── C09/
│   │       ├── C13/
│   │       └── ...
│   └── features/
│       └── <feature_name>/
│           └── <year>/
```

Each channel directory contains files named like:

```
C13_2020_01_01_00_00.nc
C13_2020_01_01_00_10.nc
...
```

### 💾 Output

Features are saved to:

```
features/CMI/{feature_name}/{year}/FEATURE_TIMESTAMP.nc
```

Where `feature_name` is one of the extracted variables (e.g., `temperatura_topo_nuvem`, `proxy_estabilidade`, etc.).

## Feature Validation and Logging

### Validating Generated Features

You can validate whether the generated features are consistent with the source channels:

make validate-feature FEAT=pn CANAIS="C09 C13"

### Log Analysis

Each feature module generates a `.log` file (e.g. pn.log, gtn.log, ...) in `src/goes16/features/`.

To summarize warnings and errors across all logs:

make analyze-logs
