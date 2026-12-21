# SPDX-License-Identifier: CC-BY-NC-SA-4.0
"""Canonical paths for published result documents."""

from datetime import UTC, datetime
from pathlib import Path

from ingest_bench.collect.schema import ResultDocument
from ingest_bench.specs import engines
from ingest_bench.specs.derive import STAMP_FORMAT
from ingest_bench.workloads import canonical_workload_name


def _path_component(value: str, field: str) -> str:
    if not value or value in {".", ".."} or "/" in value or "\\" in value:
        raise ValueError(f"{field}: must be a single path component")
    return value


def run_timestamp(run_id: str) -> datetime:
    """Return the UTC staging timestamp encoded in a canonical run ID."""
    try:
        return datetime.strptime(run_id.rsplit("-", 1)[-1], STAMP_FORMAT).replace(tzinfo=UTC)
    except ValueError as err:
        raise ValueError("run.run_id: must end with a UTC timestamp in YYYYMMDDTHHMMSSZ format") from err


def engine_directory(document: ResultDocument) -> str:
    """The engine's results directory: a managed engine's name, or an external engine's product name, the last word of
    the name it declares, lowercased (``Eon Yukon`` publishes under ``yukon``)."""
    run = document["run"]
    if run["engine"] != "external":
        return _path_component(run["engine"], "run.engine")
    words = (run["engine_versions"] or {}).get("name", "").split()
    if not words:
        raise ValueError("run.engine_versions.name: an external engine's results directory is its declared name")
    directory = _path_component(words[-1].lower(), "run.engine_versions.name")
    if directory in engines.MANAGED:
        raise ValueError(f"run.engine_versions.name: {directory!r} is a managed engine's results directory")
    return directory


def result_relative_path(document: ResultDocument) -> Path:
    """Return the canonical path for a parsed result document."""
    run = document["run"]
    corpus = run["corpus"]
    if corpus is None:
        raise ValueError("run.corpus: is null; fetch corpus.json into the run directory to derive a result path")

    staged_at = run_timestamp(run["run_id"])
    engine = engine_directory(document)
    preset = _path_component(canonical_workload_name(corpus["name"]), "run.corpus.name")
    return Path(engine) / preset / staged_at.date().isoformat() / staged_at.strftime("%H-%M-%SZ") / "result.json"
