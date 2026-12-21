# 离线数仓修复与验证记录（2026-12-21）

环境：VM `data@192.168.143.128`，Spark 3.5.3，数据 `/home/data/bigdata/jobs`（90 天，2026-01-01 ~ 2026-03-31）。

目标：处理 12/18 检查里截图第 4–11 条离线问题；能修代码的修代码，修不了的明确写成边界，不冒充已解决。

## 1. 逐项处理

| # | 原问题 | 处理 | 验证 / 剩余边界 |
|---|---|---|---|
| 4 | 增量仍读全部 5 张 CSV、不更新维表、不校验目标日期、依赖全量先建 ODS 维表、动态覆盖只保护本次写入分区 | 新增 `dim_utils.py`：维度 CSV 的 SHA-256 写入 `warehouse_v2/_dim_manifest.json`；默认复用 ODS 维度，源 CSV 变化/缺失/`--refresh-dims` 才重载；目标日期必须在 `orders.csv` 中存在；缺维度时自动从 CSV 建；`etl_incr.py` 只读两张事实 CSV（维度未变时） | 2026-01-15：7.4 秒，日志显示 `复用 ODS 维度快照`；`--refresh-dims` 显示强制重载；`2030-01-01` 被拒绝（rc=1）。**仍保留**：事实 CSV 必须全文件扫描；动态覆盖只保护本次写入分区；不自动修复未写入分区 |
| 5 | 质量门时效性只判空分区、完整性只看 orders、有效性不查 NULL、故障注入另写一套检查 | 新增 `quality_checks.py` 5 条共享断言；完整性覆盖 5 张 ODS 表；有效性补空值、非 paid、数量/单价/金额；时效性从源 `orders.csv` 取预期日期集合并检查分区目录；`check_quality.py` 与 `inject_faults.py` 都调用同一组函数；新增空值故障 | 正常 5/5 PASS（6.9 秒）；故障注入 7/7 拦截；`inject_faults` 报告已改为真实调用共享函数。边界：只能验证这 5 类断言和 7 类注入，不等于覆盖所有坏数据 |
| 6 | 注释/文档与代码不一致 | `gen_data.py` 明细注释改为约 20 万（实测 200,008）；`etl_incr.py` 不再写“增量独有 age_group”；数据字典写明 `ads_daily_gmv` 按日分区、其他 ADS 不分区；README 改为 3 张主链路 ADS（RFM 属辅助分支）；RFM 行改为实际固定阈值、F 未参与分群 | 文档按实测代码更新；RFM 简化版仍保留，不冒充分位数三维打分 |
| 7 | ADS GMV 未在 ETL 打印，931,323,579.76 来自文档 | `etl_full_v2.py` 打印并断言 DWD GMV = ADS 日表 GMV = 预期 931,323,579.76；`etl_incr.py` 打印当天 DWD/ADS GMV 并核对；`chk_v2.py` 也核对 DWD/ADS 合计 | 全量：DWD=ADS=931,323,579.76，差 0.00；增量 01-15：DWD=ADS=10,240,186.20，差 0.00；`chk_v2` 通过 |
| 8 | 倾斜实验只数分区、未完整两阶段聚合、`timed_write` 未调用、91.2→37.0 被误解成耗时降幅 | 加完整两阶段 COUNT（直接聚合 vs 加盐两阶段），核对每个用户订单数一致；实际调用 `timed_write`；文档/输出明确 91.2%→37.0% 是“最大分区行数占比”，不是耗时倍数 | 两阶段结果不一致用户 0；最大分区占比 91.2%→37.0%；写盘耗时 0.4s vs 0.3s（100k 行小数据，仅参考，不宣称加速） |
| 9 | 零售分支写成 UCI 真实数据；54.8/52.96 万与主链路 120,322 没有数量关系 | `etl_real.py`、`gen_realistic.py` 注释改为 UCI schema 同分布合成数据；README、dashboard、数据字典同步标注；`etl_real.py` 明确“不是 UCI 原始文件” | 代码只改注释/标签，未改变零售分支数据；54.8 万/52.96 万仍与 90 天主链路无关；以后不把 RFM 结果当真实市场结论 |
| 10 | 仓库缺 `wf_run_incr.sh` / `run_quality.sh`；`run_daily.sh` 不跑质量校验、不传播退出码 | 新增 `scripts/wf_run_incr.sh`、`scripts/run_quality.sh`；`scripts/run_daily.sh` 改为 ETL→质量校验并 exit rc；同步调度文档，明确 DS 部署路径与仓库路径 | 12/21 直接执行：`wf_run_incr.sh` rc=0、`run_quality.sh` rc=0；`run_daily.sh` 正常日期 rc=0、非法日期 rc=1 且跳过质量；**DS 容器本轮处于 Exited，没有重启 DS 重跑工作流**；24 秒 SUCCESS 仅作 12/18 历史证据 |
| 11 | Docker Compose 使用演示密码、MinIO latest、无健康检查/备份/监控、MinIO 未被主链路调用、MySQL 密码首次初始化后不随 env 变化 | MySQL 固定 8.0.46、MinIO 固定 `RELEASE.2025-09-07T16-13-09Z`；加 healthcheck；MinIO 改可选 profile；新增 `.env.example`；离线脚本支持 `MYSQL_*`；新增演示级备份脚本和 `docs/infrastructure.md` | Compose config 通过；MySQL/MinIO 健康命令返回 0；备份脚本导出 `dw_ads` 成功；**没有重建运行中的容器**，也没有 Prometheus/生产监控；演示密码和初始化后改 env 不自动生效的边界仍在文档中 |

## 2. 实测命令与关键输出

```text
# 全量（12/21）
[维度] 重新加载 users/products/region：强制刷新
[DWD] 行数 = 120322
[核验] DWD GMV = 931323579.76；ADS 日表 GMV = 931323579.76；差值 = 0.00
[完成] 全量构建耗时 18.5 秒

# 增量 2026-01-15
[增量] 目标日期 = 2026-01-15，当天订单数 = 1102
[维度] 复用 ODS 维度快照（源 CSV 未变）
[DWD] 当天明细行数 = 1383
[核验] 当天 DWD GMV = 10240186.20；ADS 日表 GMV = 10240186.20；差值 = 0.00
[完成] 耗时 7.4 秒

# 质量门
校验结果：5/5 通过，耗时 6.9 秒
[PASS] 完整性 5 张 ODS 表分别对源 CSV
[PASS] 有效性 空值 0 行；非 paid 0 行；数量<=0 0 行；单价<=0 0 行；金额<=0 0 行；金额算错 0 行
[PASS] 时效性 源日期 90 天，DWD 90 天；缺失 0 天，多出 0 天，缺分区目录 0 个，空分区 0 个

# 故障注入
故障注入结果：7 类故障，7 类被断言拦截
报告：docs/quality_report.md

# 调度入口（仓库脚本，DW_APP_DIR 指向 repo）
wf_run_incr.sh 2026-01-15 -> RC=0
run_quality.sh -> RC=0
run_daily.sh 2026-01-15 -> VALID_RC=0
run_daily.sh 2030-01-01 -> INVALID_RC=1（跳过质量校验）
# 部署路径（/home/data/bigdata/jobs，DS 任务实际引用的路径）
bash /home/data/bigdata/jobs/wf_run_incr.sh 2026-01-15 -> 完成，6.7 秒
bash /home/data/bigdata/jobs/run_quality.sh -> 5/5 PASS

# 倾斜
两阶段结果与直接聚合不一致的用户数：0
最大分区占比 91.2% -> 37.0%
```

## 3. 明确没有完成/不能宣称的部分

- DolphinScheduler 工作流没有在 12/21 重新启动并重跑；只验证了其调用入口脚本和兜底脚本。历史 24 秒实例不能当成本轮复跑。
- Docker healthcheck 的配置已校验、手动健康命令已通过，但没有用新 compose 重建容器验证 Docker 的 healthcheck 调度。
- 质量门仍只覆盖 5 条断言和 7 类故障；不是数学上证明“任何坏数据都能发现”。
- 事实 CSV 不能按日期裁剪，所以增量仍会全扫事实文件；这是数据源格式的边界，不是脚本能消除的。
- 动态分区覆盖只保护本次写入分区，仍不会主动清理缺失/多余的历史分区。
- 零售分支是合成的 UCI schema 数据；RFM 是固定阈值简化版、F 未参与分群、91% 不能当真实市场结论。
- MySQL 默认密码、MinIO 未接入主链路、没有生产备份/监控/K8s，仍是已知边界。
