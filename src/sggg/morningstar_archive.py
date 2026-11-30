"""Save the reviewed Morningstar CSV to its fixed shared-drive archive."""

from __future__ import annotations

import base64
import binascii
import csv
import hashlib
import io
import logging
import os
import re
import secrets
from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

from flask import Flask, jsonify, request

ARCHIVE_DIR = Path(
    r"\\ehp04\workgroups\James Park\EHP Funds\Morningstar\Portfolio Files"
)
MAX_REPORT_BYTES = 4 * 1024 * 1024
_LOGGER = logging.getLogger("data_bridge.morningstar.archive")


def save_morningstar_report(
    filename: str, file_base64: str, *, target_dir: Path = ARCHIVE_DIR
) -> dict:
    """Keep exact UTF-8 bytes and retain every version without overwriting."""
    match = re.fullmatch(r"morningstar_(\d{4}-\d{2}-\d{2})\.csv", filename)
    if not match:
        raise ValueError("Expected a Morningstar CSV filename with its as-of date.")
    as_of = date.fromisoformat(match[1])
    try:
        content = base64.b64decode(file_base64, validate=True)
        text = content.decode("utf-8-sig")
    except (binascii.Error, UnicodeError) as exc:
        raise ValueError("The report must be a base64-encoded UTF-8 CSV.") from exc
    if not content or len(content) > MAX_REPORT_BYTES:
        raise ValueError("The report must contain between 1 byte and 4 MB.")
    reader = csv.reader(io.StringIO(text, newline=""), strict=True)
    try:
        headers = next(reader)
        if len(headers) != 22 or headers[:3] != [
            "PORTFOLIO AS OF DATE",
            "UNIQUE PORTFOLIO IDENTIFIER",
            "FUND NAME",
        ]:
            raise ValueError("The report does not use the Morningstar template.")
        count = 0
        for row in reader:
            if len(row) != 22 or row[0] != as_of.strftime("%m/%d/%Y"):
                raise ValueError("Report rows must match the template and as-of date.")
            count += 1
        if not count:
            raise ValueError("The report has no holdings to archive.")
    except (StopIteration, csv.Error) as exc:
        raise ValueError("The Morningstar CSV is incomplete or invalid.") from exc
    if not target_dir.is_dir():
        raise OSError("The Morningstar archive directory is unavailable.")
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    archived = target_dir / f"{Path(filename).stem}_{stamp}_{uuid4().hex[:12]}.csv"
    # Exclusive creation protects previous versions, including concurrent saves.
    with archived.open("xb") as handle:
        try:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        except OSError:
            handle.close()
            archived.unlink(missing_ok=True)
            raise
    digest = hashlib.sha256(content).hexdigest()
    if hashlib.sha256(archived.read_bytes()).hexdigest() != digest:
        archived.unlink()
        raise OSError("The archived report could not be verified.")
    return {
        "status": "saved",
        "filename": archived.name,
        "path": str(archived),
        "bytes": len(content),
        "sha256": digest,
        "rows": count,
    }


def register_morningstar_archive_routes(
    app: Flask, *, service_key: str, target_dir: Path = ARCHIVE_DIR
) -> None:
    """Only the user-authenticated cloud function may request an archive."""

    @app.route("/sggg/morningstar-archive", methods=["POST"])
    def morningstar_archive():
        supplied = request.headers.get("Authorization", "")
        if not service_key or not secrets.compare_digest(
            supplied, f"Bearer {service_key}"
        ):
            return jsonify({"error": "Unauthorized"}), 401
        if request.content_length and request.content_length > 6 * 1024 * 1024:
            return jsonify({"error": "Report request exceeds 6 MB."}), 413
        data = request.get_json(silent=True)
        if not isinstance(data, dict) or not all(
            isinstance(data.get(key), str) for key in ("filename", "file_base64")
        ):
            return jsonify({"error": "filename and file_base64 are required."}), 400
        try:
            result = save_morningstar_report(
                data["filename"], data["file_base64"], target_dir=target_dir
            )
            _LOGGER.info(
                "Morningstar report archived filename=%s bytes=%s sha256=%s",
                result["filename"], result["bytes"], result["sha256"],
            )
            return jsonify(result)
        except (TypeError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400
        except OSError:
            _LOGGER.exception("Morningstar shared-drive archive failed")
            return jsonify({
                "error": "The Morningstar archive could not be saved. Check the shared-drive connection and retry."
            }), 503
