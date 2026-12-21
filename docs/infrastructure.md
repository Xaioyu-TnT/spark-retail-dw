# 基础设施与边界（Docker Compose）

## 1. 当前 compose 做什么

- `mysql`：`mysql:8.0.46`，BI / MySQL 连接需要；默认 `MYSQL_ROOT_PASSWORD=123456`（**演示值**）。
- `minio`：`minio/minio:RELEASE.2025-09-07T16-13-09Z`，**可选 profile `object-storage`**。
  `docker compose up -d` 默认只启动 MySQL；只有 `docker compose --profile object-storage up -d`
  才会启动 MinIO。当前离线主链路和 Streamlit BI **不调用 MinIO**，它只是保留的实验性对象存储服务。
- 两个服务都配置了 healthcheck：
  - MySQL：`mysqladmin ping`（读取容器内 `MYSQL_ROOT_PASSWORD`）
  - MinIO：`curl http://127.0.0.1:9000/minio/health/live`
- `.env.example` 给出可覆盖的变量；`.env` 已在 `.gitignore` 中，不要提交。

```bash
cp .env.example .env      # 可选：先在 .env 里改密码/账号
docker compose up -d      # 只启动 MySQL
docker compose --profile object-storage up -d   # 需要实验 MinIO 时
```

## 2. 两个重要边界

1. **MySQL 演示密码**
   - 默认值仍是 `123456`，只适合本地/演示环境，任何共享或生产环境都必须改。
   - `MYSQL_ROOT_PASSWORD` 只在**数据目录为空、首次初始化**时生效；`mysql-data/` 已有数据后，
     改 env 不会自动改数据库里已有的密码，需要 `ALTER USER`/重建数据目录。
   - 离线脚本 `jobs/prep_bi.py`、`jobs/dashboard.py` 已支持 `MYSQL_HOST / MYSQL_PORT /
     MYSQL_USER / MYSQL_PASSWORD`；其他服务也按各自 README 读取 `MYSQL_*`。
   - 这是演示级方案，没有密钥管理、只读账号分离和定期轮换。

2. **MinIO 未被主链路调用**
   - 当前离线 ODS 落本地 Parquet，BI 读 MySQL `dw_ads`；`etl_real` 也是本地 CSV/Parquet。
   - 所以把 MinIO 放进默认启动会误导“主链路依赖对象存储”；现在改为 profile。
   - 如果后续要把 ODS/备份放到 S3，需要另做适配，当前没有做。

## 3. 备份与监控

- 新增 `scripts/backup_mysql.sh`：用 `mysqldump --single-transaction --routines --events`
  导出指定库到 `$HOME/bigdata/backups/`，保留 14 天；只做了本地演示级备份，不替代生产备份、
  binlog 归档、异地副本和恢复演练。
- 没有 Prometheus/Grafana、告警、容器重启监控；healthcheck 只表示 Docker 能判断服务存活，
  不等于生产可观测性。
- 12/21 验证：`docker compose config` 通过；MySQL 健康命令返回 `mysqld is alive`；
  MinIO 健康检查 `curl` 返回 0；备份脚本导出 `dw_ads` 成功（11 KB 测试样本）。
  但**没有重新创建运行中的 MySQL/MinIO 容器**：没有验证 compose healthcheck 被 Docker 实际调度，
  也没有验证新 image tag 的重启路径；需要重启/重建时再按新 compose 执行。

## 4. 生产前还要做什么

- MySQL 换专用账号/强密码，初始化后验证旧卷；不要用 root；
- 加集中日志、指标、告警、备份恢复演练；
- 真用 MinIO 才保留 profile，否则不要在生产 compose 里启用；
- 把 `mysql-data/` 纳入明确的备份/加密策略。
