import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class DataPathsTest(unittest.TestCase):
    def read_paths(self, **overrides):
        env = {k: v for k, v in os.environ.items() if k not in {
            "ATMOSEER_DATA_DIR", "ATMOSEER_DOWNLOADS_DIR", "SUMARE_DATA_DIR",
            "GOES16_DATA_DIR", "NWP_DATA_DIR", "CEMADEN_DATA_DIR",
        }}
        env.update(overrides)
        code = (
            "import json; from src.config import globals as g; "
            "print(json.dumps([g.DATA_ROOT, g.SUMARE_DATA_DIR, g.GOES16_DATA_DIR, "
            "g.NWP_DATA_DIR, g.DOWNLOADS_DIR, g.data_path('goes16', 'GLM')]))"
        )
        return json.loads(subprocess.check_output([sys.executable, "-c", code], env=env))

    def test_default_paths(self):
        root, radar, goes, nwp, downloads, glm = self.read_paths()
        self.assertEqual(root, "./data")
        self.assertEqual(radar, "./data/radar_sumare/")
        self.assertEqual(goes, "./data/goes16/CMI/")
        self.assertEqual(nwp, "./data/NWP/")
        self.assertEqual(downloads, "./downloads")
        self.assertEqual(glm, "./data/goes16/GLM")

    def test_external_root_and_specific_override(self):
        root, radar, goes, nwp, downloads, glm = self.read_paths(
            ATMOSEER_DATA_DIR="/tmp/outside data", SUMARE_DATA_DIR="/tmp/radar",
            ATMOSEER_DOWNLOADS_DIR="/tmp/dl",
        )
        self.assertEqual(root, "/tmp/outside data")
        self.assertEqual(radar, "/tmp/radar/")
        self.assertEqual(goes, "/tmp/outside data/goes16/CMI/")
        self.assertEqual(nwp, "/tmp/outside data/NWP/")
        self.assertEqual(downloads, "/tmp/dl")
        self.assertEqual(glm, "/tmp/outside data/goes16/GLM")

    def test_websirene_export_reads_and_writes_external_root(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            input_dir = root / "ws/full/station_id=15/year=2022"
            input_dir.mkdir(parents=True)
            (input_dir / "data.csv").write_text(
                "observation_datetime,request_datetime,rain\n"
                "2022-01-01T00:00:00Z,2022-01-01T00:05:00Z,2.5\n"
            )
            env = dict(os.environ, ATMOSEER_DATA_DIR=str(root), PYTHONDONTWRITEBYTECODE="1")
            subprocess.run(
                [sys.executable, "src/surface_stations/export_station_series.py",
                 "--station-id", "15", "--start-date", "01/01/2022 00:00",
                 "--end-date", "01/01/2022 00:00", "--format", "csv"],
                env=env, check=True, capture_output=True, text=True,
            )
            output = root / "ws/export/station_15_202201010000_202201010000.csv"
            self.assertTrue(output.is_file())
            self.assertIn("2.5", output.read_text())


if __name__ == "__main__":
    unittest.main()
