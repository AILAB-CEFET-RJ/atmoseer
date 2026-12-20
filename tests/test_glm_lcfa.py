import json
import shutil
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from netCDF4 import Dataset

from src.goes16.glm_lcfa import (
    LCFAFile,
    download_lcfa_files,
    list_lcfa_files,
    read_lcfa_flashes,
)


def utc(value):
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)


class FakeS3:
    def __init__(self, paths):
        self.paths = paths
        self.downloads = []

    def ls(self, directory):
        return [path for path in self.paths if path.startswith(directory)]

    def get(self, remote_path, local_path):
        self.downloads.append(remote_path)
        shutil.copyfile(self.paths[remote_path], local_path)


class GLMLCFAInterfaceTest(unittest.TestCase):
    filename = (
        "OR_GLM-L2-LCFA_G16_s20220010000000_e20220010000200_"
        "c20220010000300.nc"
    )

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.fixture = self.root / self.filename
        with Dataset(self.fixture, "w") as dataset:
            dataset.createDimension("number_of_flashes", 2)
            dataset.time_coverage_start = "2022-01-01T00:00:00.0Z"
            dataset.time_coverage_end = "2022-01-01T00:00:20.0Z"
            for name, values in {
                "flash_lat": [-22.9, -23.0],
                "flash_lon": [-43.2, -43.3],
                "flash_energy": [1.2, 3.4],
                "flash_quality_flag": [0, 1],
            }.items():
                dtype = "f8" if name != "flash_quality_flag" else "i1"
                variable = dataset.createVariable(
                    name, dtype, ("number_of_flashes",)
                )
                variable[:] = values
            time = dataset.createVariable(
                "flash_time_offset_of_first_event", "f8", ("number_of_flashes",)
            )
            time.units = "seconds since 2022-01-01 00:00:00"
            time[:] = [2, 12]
        self.remote = f"noaa-goes16/GLM-L2-LCFA/2022/001/00/{self.filename}"
        self.fs = FakeS3({self.remote: self.fixture})

    def tearDown(self):
        self.temp.cleanup()

    def test_listing_filters_interval_and_satellite(self):
        files = list_lcfa_files(
            utc("2022-01-01T00:00:05"),
            utc("2022-01-01T00:00:10"),
            filesystem=self.fs,
        )
        self.assertEqual([item.remote_path for item in files], [self.remote])
        self.assertEqual(files[0].start, utc("2022-01-01T00:00:00"))
        self.assertEqual(files[0].end, utc("2022-01-01T00:00:20"))
        with self.assertRaises(ValueError):
            list_lcfa_files(
                utc("2022-01-01T00:00:10"),
                utc("2022-01-01T00:00:10"),
                filesystem=self.fs,
            )

    def test_download_is_resumable_and_records_provenance(self):
        file = LCFAFile(
            "G16",
            "noaa-goes16",
            self.remote.split("/", 1)[1],
            utc("2022-01-01T00:00:00"),
            utc("2022-01-01T00:00:20"),
        )
        cache = self.root / "cache"
        first = download_lcfa_files([file], cache_dir=cache, filesystem=self.fs)
        second = download_lcfa_files([file], cache_dir=cache, filesystem=self.fs)
        self.assertFalse(first[0].cached)
        self.assertTrue(second[0].cached)
        self.assertEqual(self.fs.downloads, [self.remote])
        rows = [
            json.loads(line)
            for line in (cache / "provenance.jsonl").read_text().splitlines()
        ]
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["remote_path"], self.remote)
        self.assertTrue(Path(rows[0]["local_path"]).is_file())

    def test_reader_returns_flash_fields_flags_and_metadata(self):
        flashes = read_lcfa_flashes(self.fixture)
        self.assertEqual(list(flashes["flash_quality_flag"]), [0, 1])
        self.assertEqual(list(flashes["flash_energy"]), [1.2, 3.4])
        self.assertEqual(
            str(flashes["flash_time_offset_of_first_event"].dtype),
            "datetime64[ns, UTC]",
        )
        self.assertEqual(
            flashes.attrs["time_coverage_end"], "2022-01-01T00:00:20.0Z"
        )


if __name__ == "__main__":
    unittest.main()
