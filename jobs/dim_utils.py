# -*- coding: utf-8 -*-
"""Small dimension-table loader shared by full and incremental ETL.

The three dimension tables are small snapshots. A manifest of source CSV
SHA-256 values lets the incremental job reuse ODS dimensions without
re-scanning every CSV, but still refresh them when a source file changes.
"""
import hashlib
import json
from pathlib import Path

DIMS = [("users", "users.csv"), ("products", "products.csv"), ("region", "region.csv")]


def _sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _manifest_path(warehouse_dir):
    return Path(warehouse_dir) / "_dim_manifest.json"


def current_hashes(raw_dir):
    return {name: _sha256(Path(raw_dir) / filename) for name, filename in DIMS}


def read_manifest(warehouse_dir):
    path = _manifest_path(warehouse_dir)
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {}


def load_dims(spark, raw_dir, warehouse_dir, refresh=False):
    """Return dimension DataFrames; refresh ODS snapshots only when needed."""
    raw_hashes = current_hashes(raw_dir)
    ods_paths = {name: Path(warehouse_dir) / f"ods_{name}" for name, _ in DIMS}
    all_ods_exist = all(path.exists() for path in ods_paths.values())
    current_manifest = read_manifest(warehouse_dir)

    if not refresh and all_ods_exist and current_manifest == raw_hashes:
        print("[维度] 复用 ODS 维度快照（源 CSV 未变）")
        return {name: spark.read.parquet(str(ods_paths[name])) for name, _ in DIMS}

    reason = "强制刷新" if refresh else ("ODS 缺失" if not all_ods_exist else "维度源 CSV 已变化")
    print(f"[维度] 重新加载 users/products/region：{reason}")
    dims = {
        name: spark.read.csv(str(Path(raw_dir) / filename), header=True, inferSchema=True)
        for name, filename in DIMS
    }
    for name, df in dims.items():
        df.write.mode("overwrite").parquet(str(ods_paths[name]))
    _manifest_path(warehouse_dir).write_text(
        json.dumps(raw_hashes, ensure_ascii=False, indent=2, sort_keys=True),
        encoding="utf-8",
    )
    return dims
