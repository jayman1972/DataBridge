"""The archive must preserve final report bytes and never replace older reports."""

import base64
import hashlib
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from flask import Flask

from sggg.morningstar_archive import (
    register_morningstar_archive_routes,
    save_morningstar_report,
)

HEADERS = ["PORTFOLIO AS OF DATE", "UNIQUE PORTFOLIO IDENTIFIER", "FUND NAME"]
HEADERS += [f"COLUMN {i}" for i in range(19)]
CONTENT = (",".join(HEADERS) + "\r\n" + ",".join(
    ["10/30/2026", "FS0000KHJB", '"EHP, Montréal"'] + [""] * 19
)).encode("utf-8")
PAYLOAD = {
    "filename": "morningstar_2026-10-30.csv",
    "file_base64": base64.b64encode(CONTENT).decode(),
}


class MorningstarArchiveTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.target = Path(self.temp.name)
        app = Flask(__name__)
        register_morningstar_archive_routes(app, service_key="test-secret", target_dir=self.target)
        self.client = app.test_client()

    def post(self, payload=None, authenticated=True):
        headers = {"Authorization": "Bearer test-secret"} if authenticated else {}
        return self.client.post("/sggg/morningstar-archive", json=payload or PAYLOAD, headers=headers)

    def test_exact_bytes_and_repeated_concurrent_saves(self):
        old = self.target / PAYLOAD["filename"]
        old.write_bytes(b"previous report")
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: save_morningstar_report(**PAYLOAD, target_dir=self.target), range(8)))
        self.assertEqual(len({result["path"] for result in results}), 8)
        self.assertEqual(old.read_bytes(), b"previous report")
        for result in results:
            self.assertEqual(Path(result["path"]).read_bytes(), CONTENT)
            self.assertEqual(result["sha256"], hashlib.sha256(CONTENT).hexdigest())
            self.assertEqual(result["rows"], 1)

    def test_route_is_authenticated_and_ignores_client_destination(self):
        self.assertEqual(self.post(authenticated=False).status_code, 401)
        self.assertEqual(list(self.target.iterdir()), [])
        response = self.post({**PAYLOAD, "target_dir": r"C:\unrelated"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(Path(response.json["path"]).parent, self.target)

    def test_rejects_path_traversal_bad_dates_and_invalid_csv(self):
        invalid = [
            {"filename": "../morningstar_2026-10-30.csv"},
            {"filename": "morningstar_2026-02-30.csv"},
            {"file_base64": "not base64"},
            {"file_base64": base64.b64encode(b"not,a,report").decode()},
            {"filename": "morningstar_2026-10-31.csv"},
        ]
        for changes in invalid:
            with self.subTest(changes=changes):
                self.assertEqual(self.post({**PAYLOAD, **changes}).status_code, 400)
        self.assertEqual(list(self.target.iterdir()), [])

    def test_unavailable_share_returns_failure(self):
        with patch("sggg.morningstar_archive.save_morningstar_report", side_effect=OSError("share unavailable")):
            response = self.post()
        self.assertEqual(response.status_code, 503)
        self.assertNotIn("path", response.json)

    def test_failed_write_removes_partial_file(self):
        with patch("os.fsync", side_effect=OSError("disk full")), self.assertRaises(OSError):
            save_morningstar_report(**PAYLOAD, target_dir=self.target)
        self.assertEqual(list(self.target.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
