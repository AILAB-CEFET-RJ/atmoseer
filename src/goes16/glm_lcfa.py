"""Small, reusable access layer for NOAA GOES GLM-L2-LCFA files.

This module deliberately does not crop or aggregate lightning observations.  It
only discovers products, maintains a resumable local cache, records their
origin, and reads per-flash fields.  Spatial and causal selection belongs to a
consumer of this API.
"""

from __future__ import annotations

import json
import os
import re
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable, Optional, Protocol, Sequence

import numpy as np
import pandas as pd

try:  # Supports both ``python -m src...`` and legacy ``PYTHONPATH=src`` scripts.
    from src.config import globals
except ModuleNotFoundError:  # pragma: no cover - exercised by legacy script use
    from config import globals

PRODUCT = "GLM-L2-LCFA"
BUCKETS = {
    "G16": "noaa-goes16",
    "G17": "noaa-goes17",
    "G18": "noaa-goes18",
    "G19": "noaa-goes19",
}
_FILENAME = re.compile(
    r"(?:^|/)OR_GLM-L2-LCFA_(G\d\d)_s(\d{14})_e(\d{14})_c\d+\.nc$"
)


class Filesystem(Protocol):
    """Subset of the s3fs interface used here (also convenient for tests)."""

    def ls(self, path: str) -> list[str]: ...

    def get(self, remote_path: str, local_path: str) -> None: ...


@dataclass(frozen=True)
class LCFAFile:
    """One remote LCFA product and the temporal coverage advertised in its name."""

    satellite: str
    bucket: str
    key: str
    start: datetime
    end: datetime

    @property
    def remote_path(self) -> str:
        return f"{self.bucket}/{self.key}"

    @property
    def filename(self) -> str:
        return Path(self.key).name


@dataclass(frozen=True)
class DownloadedLCFA:
    """Local cache result; ``cached`` says whether an existing complete file was used."""

    file: LCFAFile
    local_path: Path
    cached: bool


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        raise ValueError("start and end must be timezone-aware UTC datetimes")
    return value.astimezone(timezone.utc)


def _satellite(value: str) -> str:
    normalized = value.upper().replace("GOES-", "G").replace("GOES", "G")
    if normalized not in BUCKETS:
        supported = ", ".join(BUCKETS)
        raise ValueError(
            f"Unsupported satellite {value!r}; supported values: {supported}"
        )
    return normalized


def _filename_time(value: str) -> datetime:
    # NOAA timestamp: YYYY + Julian day + HHMMSS + a tenth-of-second digit.
    return datetime.strptime(value[:13], "%Y%j%H%M%S").replace(tzinfo=timezone.utc)


def parse_lcfa_path(path: str, *, bucket: Optional[str] = None) -> LCFAFile:
    """Parse a NOAA LCFA path into an object with UTC start/end metadata."""
    match = _FILENAME.search(path)
    if not match:
        raise ValueError(f"Not a GLM-L2-LCFA filename: {path!r}")
    satellite, start, end = match.groups()
    return LCFAFile(
        satellite=satellite,
        bucket=bucket or BUCKETS[_satellite(satellite)],
        key=path.split("/", 1)[-1] if path.startswith((bucket or "") + "/") else path,
        start=_filename_time(start),
        end=_filename_time(end),
    )


def _hour_paths(start: datetime, end: datetime, bucket: str) -> Iterable[str]:
    current = start.replace(minute=0, second=0, microsecond=0)
    while current < end:
        yield (
            f"{bucket}/{PRODUCT}/{current.year}/"
            f"{current.timetuple().tm_yday:03d}/{current:%H}/"
        )
        current += timedelta(hours=1)


def _anonymous_s3() -> Filesystem:
    import s3fs

    return s3fs.S3FileSystem(anon=True)


def list_lcfa_files(
    start: datetime,
    end: datetime,
    *,
    satellite: str = "G16",
    filesystem: Optional[Filesystem] = None,
) -> list[LCFAFile]:
    """List LCFA files overlapping the half-open UTC interval ``[start, end)``.

    Listing is hour-scoped, rather than a broad bucket scan.  ``filesystem``
    accepts an s3fs-compatible object so callers can test without the network.
    """
    start, end = _utc(start), _utc(end)
    if end <= start:
        raise ValueError("end must be later than start")
    satellite = _satellite(satellite)
    bucket = BUCKETS[satellite]
    fs = filesystem or _anonymous_s3()
    result: list[LCFAFile] = []
    seen: set[str] = set()
    for hour_path in _hour_paths(start, end, bucket):
        try:
            paths = fs.ls(hour_path)
        except FileNotFoundError:
            continue
        for path in paths:
            try:
                item = parse_lcfa_path(path, bucket=bucket)
            except ValueError:
                continue
            if item.satellite == satellite and item.start < end and item.end > start:
                if item.key not in seen:
                    seen.add(item.key)
                    result.append(item)
    return sorted(result, key=lambda item: (item.start, item.key))


def _default_cache_dir() -> Path:
    return Path(globals.data_path("goes16", "GLM", "lcfa"))


def _download_one(file: LCFAFile, cache_dir: Path, fs: Filesystem) -> DownloadedLCFA:
    destination = (
        cache_dir
        / file.satellite
        / f"{file.start:%Y}"
        / f"{file.start:%j}"
        / file.filename
    )
    if destination.is_file() and destination.stat().st_size > 0:
        return DownloadedLCFA(file, destination, cached=True)
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(f".{destination.name}.{uuid.uuid4().hex}.part")
    try:
        fs.get(file.remote_path, str(temporary))
        if not temporary.is_file() or temporary.stat().st_size == 0:
            raise IOError(f"Empty download for {file.remote_path}")
        os.replace(temporary, destination)
    finally:
        temporary.unlink(missing_ok=True)
    return DownloadedLCFA(file, destination, cached=False)


def _record_provenance(records: Sequence[DownloadedLCFA], cache_dir: Path) -> None:
    manifest = cache_dir / "provenance.jsonl"
    with manifest.open("a", encoding="utf-8") as stream:
        for item in records:
            stream.write(
                json.dumps(
                    {
                        "product": PRODUCT,
                        "satellite": item.file.satellite,
                        "remote_path": item.file.remote_path,
                        "local_path": str(item.local_path),
                        "start": item.file.start.isoformat(),
                        "end": item.file.end.isoformat(),
                        "cached": item.cached,
                    },
                    sort_keys=True,
                )
                + "\n"
            )


def download_lcfa_files(
    files: Iterable[LCFAFile],
    *,
    cache_dir: Optional[os.PathLike[str] | str] = None,
    max_workers: int = 4,
    filesystem: Optional[Filesystem] = None,
) -> list[DownloadedLCFA]:
    """Cache LCFA files concurrently and append their provenance to JSONL.

    Existing non-empty files are retained (resumable cache).  Each new download
    is placed with ``os.replace`` only after it completes; this function never
    deletes a directory or an existing cached product.
    """
    if max_workers < 1:
        raise ValueError("max_workers must be at least 1")
    requested = list(files)
    target = Path(cache_dir) if cache_dir is not None else _default_cache_dir()
    target.mkdir(parents=True, exist_ok=True)
    fs = filesystem or _anonymous_s3()
    results: list[DownloadedLCFA] = []
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [
            executor.submit(_download_one, item, target, fs) for item in requested
        ]
        for future in as_completed(futures):
            results.append(future.result())
    results.sort(key=lambda item: (item.file.start, item.file.key))
    _record_provenance(results, target)
    return results


def _variable_values(variable) -> np.ndarray:
    values = variable[:]
    if np.ma.isMaskedArray(values):
        if np.issubdtype(values.dtype, np.floating):
            return values.filled(np.nan)
        return values.filled(None)
    return np.asarray(values)


def read_lcfa_flashes(path: os.PathLike[str] | str) -> pd.DataFrame:
    """Read every per-flash LCFA field, preserving quality flags and metadata.

    The returned dataframe has one row per flash and includes all variables
    whose first dimension is the flash dimension (normally ``number_of_flashes``).
    Time offset variables with CF units are decoded to UTC timestamps.  File
    coverage metadata is available in ``frame.attrs['time_coverage_start']``
    and ``frame.attrs['time_coverage_end']``.
    """
    from netCDF4 import Dataset, num2date

    source = Path(path)
    with Dataset(source) as dataset:
        if "flash_lat" not in dataset.variables:
            raise ValueError(f"{source} has no flash_lat variable")
        flash_dimension = dataset.variables["flash_lat"].dimensions[0]
        columns: dict[str, np.ndarray] = {}
        for name, variable in dataset.variables.items():
            if not name.startswith("flash_") or not variable.dimensions:
                continue
            if variable.dimensions[0] != flash_dimension:
                continue
            values = _variable_values(variable)
            if values.ndim != 1:
                continue
            if "time_offset" in name and hasattr(variable, "units"):
                dates = num2date(
                    values, variable.units, only_use_cftime_datetimes=False
                )
                columns[name] = pd.to_datetime(dates, utc=True).to_numpy()
            else:
                columns[name] = values
        frame = pd.DataFrame(columns)
        frame.attrs.update(
            {
                "source_file": str(source),
                "time_coverage_start": getattr(dataset, "time_coverage_start", None),
                "time_coverage_end": getattr(dataset, "time_coverage_end", None),
            }
        )
    return frame
