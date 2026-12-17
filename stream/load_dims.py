#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""把离线维表 parquet 灌入 MySQL demo_db，供 Flink CDC 实时同步到 rt_dw。

链路：
    离线 parquet（warehouse_star/ods_users、ods_products、ods_region）
        │  本脚本：DuckDB 读 parquet + DuckDB MySQL 扩展写 MySQL
        ▼
    demo_db.ods_users / ods_products / ods_region      ← MySQL binlog 源
        │  stream/dim_cdc.sql（Flink CDC → JDBC sink）
        ▼
    rt_dw.ods_users / ods_products / ods_region        ← 实时维表（供 Text2SQL 查询）

为什么这样设计：
  * 离线维表目前只在 parquet，实时链路要“改一行维表也能同步”，必须让维表先落到
    有 binlog 的 MySQL 源库（demo_db），再由 Flink CDC 搬进 rt_dw。
  * 本脚本负责“全量初始化 + 可重复刷新”，不负责增量；增量由 CDC 自动完成。
  * 幂等：DDL 全部 IF NOT EXISTS；每张表在一个 MySQL 事务里 DELETE 全表 + INSERT
    全量，重复执行结果一致。
  * 用 DELETE 而不是 TRUNCATE：DELETE 是行级 DML，会写 row binlog，CDC 能收到删除
    事件；TRUNCATE 是 DDL，不产生行级 binlog，CDC 目标表会残留旧数据。
  * 先校验 parquet 再动 MySQL：行数必须为 20,000 / 200 / 6，主键唯一且非空；不合格
    直接退出，不会清空已有维表。
  * price 在 MySQL 里是 DECIMAL(10,2)，灌数统一 CAST(price AS DECIMAL(10,2))；
    离线 200 行 price 全部只有两位小数（已核对 CAST 无误差）。

依赖：
  * 只需要 DuckDB（含 mysql 扩展），不需要 pymysql / pandas / pyarrow。
  * VM 上请用 ~/projects/text2sql/.venv/bin/python 运行（duckdb 2.0.1 + mysql 扩展）。
  * 如果扩展没装：先执行 `INSTALL mysql;`（需要网络/已有扩展包），本脚本会自动尝试。

用法（VM 上，仓库根目录）：
  ~/projects/text2sql/.venv/bin/python stream/load_dims.py
  ~/projects/text2sql/.venv/bin/python stream/load_dims.py \\
      --parquet-root /home/data/bigdata/jobs/warehouse_star \\
      --host localhost --port 3306 --user root --password 123456

常用选项：
  --skip-ddl    只灌数，不执行 rt_dims_ddl.sql（表已存在时）
  --ddl-file    指定 DDL 文件（默认同目录 rt_dims_ddl.sql）
  --debug       出错时打印完整 traceback
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
from dataclasses import dataclass
from pathlib import Path

DEFAULT_PARQUET_ROOT = "/home/data/bigdata/jobs/warehouse_star"
DDL_FILE = Path(__file__).resolve().with_name("rt_dims_ddl.sql")


@dataclass(frozen=True)
class DimSpec:
    """一张维表：parquet 目录 / MySQL 表同名，主键与列映射集中在这里。"""

    table: str                    # parquet 目录名 & MySQL 表名（demo_db / rt_dw 同名）
    pk: str                       # 主键列
    expected_rows: int            # 离线维表应有行数
    columns: tuple[str, ...]      # MySQL 表列（顺序与 DDL 一致）
    select_exprs: tuple[str, ...]  # 从 parquet 读取时按 DDL 类型显式 CAST

    @property
    def column_list(self) -> str:
        return ", ".join(self.columns)

    @property
    def select_list(self) -> str:
        return ", ".join(self.select_exprs)


SPECS: tuple[DimSpec, ...] = (
    DimSpec(
        table="ods_users",
        pk="user_id",
        expected_rows=20_000,
        columns=("user_id", "user_name", "gender", "age", "region_id", "reg_date"),
        select_exprs=(
            "CAST(user_id AS INTEGER)",
            "CAST(user_name AS VARCHAR)",
            "CAST(gender AS VARCHAR)",
            "CAST(age AS INTEGER)",
            "CAST(region_id AS INTEGER)",
            "CAST(reg_date AS DATE)",
        ),
    ),
    DimSpec(
        table="ods_products",
        pk="product_id",
        expected_rows=200,
        columns=("product_id", "product_name", "category", "price"),
        select_exprs=(
            "CAST(product_id AS INTEGER)",
            "CAST(product_name AS VARCHAR)",
            "CAST(category AS VARCHAR)",
            "CAST(price AS DECIMAL(10, 2))",
        ),
    ),
    DimSpec(
        table="ods_region",
        pk="region_id",
        expected_rows=6,
        columns=("region_id", "region_name"),
        select_exprs=("CAST(region_id AS INTEGER)", "CAST(region_name AS VARCHAR)"),
    ),
)


# --------------------------------------------------------------------------- #
# 参数 / 通用工具
# --------------------------------------------------------------------------- #
def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="把离线维表 parquet 灌入 MySQL demo_db（幂等，可重复执行）",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--parquet-root", default=os.environ.get("DIM_PARQUET_ROOT", DEFAULT_PARQUET_ROOT),
                   help="离线维表 parquet 根目录（其下为 ods_users/、ods_products/、ods_region/）")
    p.add_argument("--ddl-file", default=str(DDL_FILE), help="建表 DDL 文件（rt_dims_ddl.sql）")
    p.add_argument("--skip-ddl", action="store_true", help="跳过 DDL，只灌数据（表已存在时）")
    p.add_argument("--host", default=os.environ.get("MYSQL_HOST", "localhost"))
    p.add_argument("--port", type=int, default=int(os.environ.get("MYSQL_PORT", "3306")))
    p.add_argument("--user", default=os.environ.get("MYSQL_USER", "root"))
    p.add_argument("--password", default=os.environ.get("MYSQL_PASSWORD", "123456"))
    p.add_argument("--debug", action="store_true", help="出错时打印完整 traceback")
    return p.parse_args(argv)


def sql_literal(value: str) -> str:
    """把字符串安全地嵌进 DuckDB SQL（单引号翻倍）。"""
    return "'" + value.replace("'", "''") + "'"


def read_ddl_statements(path: Path) -> list[str]:
    """读取 DDL 文件，去掉 -- 行注释后按 ; 切成单条语句。

    约定：DDL 字符串常量里不含 -- 和 ;，因此可以安全地先剥注释再切分。
    """
    if not path.is_file():
        raise RuntimeError(f"找不到 DDL 文件：{path}")
    kept: list[str] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        idx = line.find("--")
        if idx >= 0:
            line = line[:idx]
        kept.append(line)
    statements = [s.strip() for s in "\n".join(kept).split(";") if s.strip()]
    if not statements:
        raise RuntimeError(f"DDL 文件里没有可执行语句：{path}")
    return statements


def attach_mysql(con, alias: str, database: str, args: argparse.Namespace) -> None:
    """用 DuckDB MySQL 扩展挂载一个 MySQL 库（读写都走它，不依赖 pymysql）。"""
    conn = (
        f"host={args.host} port={args.port} user={args.user} "
        f"password={args.password} database={database}"
    )
    con.execute(f"ATTACH {sql_literal(conn)} AS {alias} (TYPE mysql)")


def parquet_glob(parquet_root: str, table: str) -> str:
    return f"{parquet_root.rstrip('/')}/{table}/*.parquet"


# --------------------------------------------------------------------------- #
# 1) 校验 parquet
# --------------------------------------------------------------------------- #
def validate_parquet(con, parquet_root: str) -> dict[str, str]:
    print("[1/4] 校验离线 parquet（行数 / 主键唯一性 / 列可映射）")
    globs: dict[str, str] = {}
    problems: list[str] = []
    for spec in SPECS:
        glob = parquet_glob(parquet_root, spec.table)
        globs[spec.table] = glob
        if not list(Path(glob).parent.glob("*.parquet")):
            problems.append(f"{spec.table}: 目录下没有 parquet 文件：{Path(glob).parent}")
            continue
        # 列映射预检：SELECT ... LIMIT 0 会解析全部 select_exprs，列缺失/类型不可转会立刻报错
        con.execute(f"SELECT {spec.select_list} FROM read_parquet({sql_literal(glob)}) LIMIT 0")
        rows, distinct_pk, null_pk, min_pk, max_pk = con.execute(
            f"SELECT COUNT(*), COUNT(DISTINCT {spec.pk}), "
            f"COUNT(*) FILTER (WHERE {spec.pk} IS NULL), MIN({spec.pk}), MAX({spec.pk}) "
            f"FROM read_parquet({sql_literal(glob)})"
        ).fetchone()
        ok = True
        if rows != spec.expected_rows:
            problems.append(f"{spec.table}: 行数 {rows} != 期望 {spec.expected_rows}")
            ok = False
        if distinct_pk != rows or null_pk != 0:
            problems.append(
                f"{spec.table}: 主键 {spec.pk} 不唯一或为空 "
                f"(rows={rows}, distinct={distinct_pk}, nulls={null_pk})"
            )
            ok = False
        print(
            f"  {spec.table:<13} rows={rows:>6,}  distinct_pk={distinct_pk:>6,}  "
            f"null_pk={null_pk}  pk_range={min_pk}~{max_pk}  {'OK' if ok else 'FAIL'}"
        )
    if problems:
        raise RuntimeError("离线 parquet 校验失败，未改动 MySQL：\n  - " + "\n  - ".join(problems))
    return globs


# --------------------------------------------------------------------------- #
# 2) 建库建表（执行 rt_dims_ddl.sql）
# --------------------------------------------------------------------------- #
def apply_ddl(con, ddl_path: Path, args: argparse.Namespace) -> int:
    statements = read_ddl_statements(ddl_path)
    attach_mysql(con, "bootstrap", "mysql", args)
    executed = 0
    try:
        for stmt in statements:
            # USE 在 MySQL 预处理协议里不支持；DDL 全部写成 demo_db.xxx / rt_dw.xxx 全限定名
            if re.match(r"^\s*USE\b", stmt, re.IGNORECASE):
                continue
            # mysql_execute 走 MySQL 预处理协议，直接执行原始 MySQL DDL（保留 ENGINE/CHARSET/KEY/COMMENT）
            con.execute(f"SELECT * FROM mysql_execute('bootstrap', {sql_literal(stmt)})").fetchall()
            executed += 1
    finally:
        con.execute("DETACH DATABASE bootstrap")
    return executed


# --------------------------------------------------------------------------- #
# 3) 灌数（逐表事务：DELETE + INSERT）
# --------------------------------------------------------------------------- #
def load_tables(con, globs: dict[str, str]) -> dict[str, float]:
    elapsed: dict[str, float] = {}
    for spec in SPECS:
        t0 = time.time()
        try:
            con.execute("BEGIN TRANSACTION")
            con.execute(f"DELETE FROM demo.{spec.table}")
            con.execute(
                f"INSERT INTO demo.{spec.table} ({spec.column_list}) "
                f"SELECT {spec.select_list} FROM read_parquet({sql_literal(globs[spec.table])})"
            )
            con.execute("COMMIT")
        except Exception:
            try:
                con.execute("ROLLBACK")
            except Exception:
                pass
            raise
        elapsed[spec.table] = time.time() - t0
        print(f"  {spec.table:<13} {spec.expected_rows:>6,} 行  ({elapsed[spec.table]:.1f}s)")
    return elapsed


# --------------------------------------------------------------------------- #
# 4) 复核：行数 + 双向 EXCEPT 逐行逐列对比
# --------------------------------------------------------------------------- #
def verify_tables(con, globs: dict[str, str]) -> list[tuple[str, int, int, int, int]]:
    results: list[tuple[str, int, int, int, int]] = []
    for spec in SPECS:
        glob = sql_literal(globs[spec.table])
        src_count, dst_count = con.execute(
            f"SELECT (SELECT COUNT(*) FROM read_parquet({glob})), "
            f"(SELECT COUNT(*) FROM demo.{spec.table})"
        ).fetchone()
        only_in_parquet = con.execute(
            f"SELECT COUNT(*) FROM ("
            f"SELECT {spec.select_list} FROM read_parquet({glob}) "
            f"EXCEPT SELECT {spec.column_list} FROM demo.{spec.table})"
        ).fetchone()[0]
        only_in_mysql = con.execute(
            f"SELECT COUNT(*) FROM ("
            f"SELECT {spec.column_list} FROM demo.{spec.table} "
            f"EXCEPT SELECT {spec.select_list} FROM read_parquet({glob}))"
        ).fetchone()[0]
        results.append((spec.table, src_count, dst_count, only_in_parquet, only_in_mysql))
    return results


# --------------------------------------------------------------------------- #
# 主流程
# --------------------------------------------------------------------------- #
def run(args: argparse.Namespace) -> int:
    try:
        import duckdb
    except ImportError as exc:  # pragma: no cover - 环境问题
        raise RuntimeError(
            "缺少 duckdb。请用 VM 上的 ~/projects/text2sql/.venv/bin/python 运行本脚本；"
            "当前解释器：" + sys.executable
        ) from exc

    print(f"目标 MySQL：{args.user}@{args.host}:{args.port}（库 demo_db，由 rt_dims_ddl.sql 创建）")
    print(f"离线 parquet 根目录：{args.parquet_root}")
    print()

    con = duckdb.connect()
    try:
        try:
            con.execute("LOAD mysql")
        except Exception:
            # 扩展若未安装则尝试安装；已安装时会直接 LOAD 成功
            con.execute("INSTALL mysql")
            con.execute("LOAD mysql")

        # 1) 先校验 parquet，不通过就退出（此时还没碰 MySQL）
        globs = validate_parquet(con, args.parquet_root)
        print()

        # 2) DDL
        ddl_path = Path(args.ddl_file).expanduser()
        if args.skip_ddl:
            print(f"[2/4] 跳过 DDL（--skip-ddl）：{ddl_path}")
        else:
            print(f"[2/4] 执行 DDL：{ddl_path}")
            executed = apply_ddl(con, ddl_path, args)
            print(f"  已执行 {executed} 条语句（CREATE ... IF NOT EXISTS，可重复执行）")
        print()

        # 3) 灌数
        attach_mysql(con, "demo", "demo_db", args)
        print("[3/4] 灌入 MySQL demo_db（逐表事务：DELETE 全表 + INSERT 全量；重复运行幂等）")
        load_tables(con, globs)
        print()

        # 4) 复核
        print("[4/4] 复核 parquet ↔ demo_db（行数 + 双向 EXCEPT 逐行逐列）")
        results = verify_tables(con, globs)
        print(f"  {'table':<13} {'parquet':>8} {'demo_db':>8} {'only_parquet':>12} {'only_mysql':>11}  status")
        bad = False
        for table, src_count, dst_count, only_src, only_dst in results:
            ok = (src_count == dst_count) and (only_src == 0) and (only_dst == 0)
            bad = bad or not ok
            print(
                f"  {table:<13} {src_count:>8,} {dst_count:>8,} {only_src:>12,} {only_dst:>11,}  "
                f"{'OK' if ok else 'FAIL'}"
            )
        if bad:
            raise RuntimeError("灌数后复核不一致：parquet 与 demo_db 存在差异，请检查上面的 only_* 列")
        total = sum(r[2] for r in results)
        print()
        print(f"完成：{len(results)} 张维表共 {total:,} 行已灌入 demo_db，内容与离线 parquet 逐行一致。")
        print("下一步：~/flink-1.20.6/bin/sql-client.sh -f stream/dim_cdc.sql（先确认 flink list 中没有同名作业）")
        print("复核：docker exec -i mysql8 mysql --default-character-set=utf8mb4 -uroot -p123456 < stream/verify_dims.sql")
        return 0
    finally:
        con.close()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        return run(args)
    except SystemExit:
        raise
    except Exception as exc:
        print(f"\n[ERROR] {type(exc).__name__}: {exc}", file=sys.stderr)
        if args.debug:
            raise
        return 1


if __name__ == "__main__":
    sys.exit(main())
