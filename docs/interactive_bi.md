# 交互式 BI 看板 · 验证记录（2026-12-18，含口径同步重截图）

本文记录 `stream/interactive_bi.py` 在 VM 上的实际验证过程与证据；使用说明、口径与风险见 [`stream/BI_README.md`](../stream/BI_README.md)。

> **本轮口径同步（2026-12-18 20:54）**：主链路完成真实事件时间改造——Flink 6 个作业在运行（CDC 订单 / CDC 明细 / DWD / DWS-ADS / 事件时间窗口 / 维表 CDC）；`rt_dw.dws_daily_gmv_window` 已改为读取 DWD 的 `event_time`（95 天 watermark bootstrap + 0 元哨兵，1 天 TUMBLE）。本看板只更新页面 / 文档文案并重截，校验逻辑与指标口径未变；本轮复跑核心对账 5/5 与 AppTest 关键用例均通过。

![交互式 BI 看板截图](interactive_bi.png)

## 1. 环境与数据快照

| 项 | 值 |
|---|---|
| 时间 | 2026-12-18 20:47 ~ 20:57（Asia/Shanghai；首轮验证 + 20:54 口径同步复核与重截） |
| VM | `data@192.168.143.128`（ubuntu-data） |
| 仓库 | `/home/data/spark-retail-dw`，HEAD `76b3d4f`；主链路事件时间改造改动尚未提交（与本看板无关，未触碰） |
| 看板 venv | `/home/data/bi_env`（独立 venv；Python 3.12.3；不污染 `ai/` 的 venv） |
| 依赖 | `streamlit 1.68.0` / `plotly 7.2.0` / `pandas 3.1.2` / `SQLAlchemy 2.1.10` / `PyMySQL 1.2.4`（`stream/requirements_bi.txt`） |
| MySQL | 容器 `mysql8`，`root@127.0.0.1:3306` |
| 数据窗口 | **2026-01-01 ~ 2026-03-31（90 天历史快照）** |
| 数据边界 | **非实时生产**：页面只读 MySQL 已落库结果；刷新只重查 MySQL；主链路 Flink 作业状态（是否运行 / 是否在消费）不作为页面数据实时性的承诺 |
| 主链路状态（验证时） | Flink **6 个作业 RUNNING**（`18.12.2026` 启动）：CDC 订单 / CDC 明细 / DWD / DWS-ADS / 事件时间窗口 / 维表 CDC；本看板不读取作业状态，仍只展示 MySQL 已落库的 90 天快照 |

### 1.1 事件时间与窗口口径（本轮同步）

- **`event_time` 来源**：源表 `demo_db.ods_orders.event_time`（`stream/backfill_event_time.py` 回填：`order_date + ((order_id * 7919) % 86400)` 秒），随 DWD 写入 upsert topic 并落 `rt_dw.dwd_order_detail`。
  - 实测：DWD 120,322 行，`event_time` 空值 0 行；范围 `2026-01-01 00:01:11` ~ `2026-03-31 23:57:53`；`DATE(event_time) = order_date`（90 个日期）；源表 100,000 行同样满足 `DATE(event_time) = order_date`。
  - **它是源表补充的日内时间，不是线上埋点 / 在线行为时间**。
- **事件时间窗口 DWS**（`stream/dws_daily_gmv_window.sql`）：直接读 DWD upsert topic `dwd_order_detail`；`ts = TO_TIMESTAMP(event_time)`，`WATERMARK FOR ts AS ts - INTERVAL '95' DAY`；1 天 TUMBLE；末尾追加 `event_time = 2026-07-15` 的 0 元哨兵（`stream/event_time_flush.py`，watermark ≈ 2026-04-11）关闭 03-31 窗口；SQL 过滤 `dt < 2026-04-01`；写 `rt_dw.dws_daily_gmv_window`。
- **连续聚合 ADS**（`stream/dws_ads_daily_gmv.sql`）：读 DWD upsert topic，按 `order_date` GROUP BY（过滤 `order_id > 0`），写 Kafka DWS + print ADS + `rt_dw.ads_daily_gmv`；**是历史快照批量计算 / 按日连续聚合**，不是事件时间窗口。
- **对账结果**：窗口 DWS ↔ 连续聚合 ADS 逐日最大差 **0.00e+00**；两者 ↔ 离线 ADS 逐日最大差均为 **2.98e-08 元**；差异天数 0。
- **真实边界**：`event_time` 为补充的日内时间、90 天为历史快照；真实线上增量流需使用真实事件时间、把 95 天 watermark delay 调小到分钟级，并处理乱序/迟到与状态后端。

### 1.2 MySQL 表状态（只读查询）

| 表 | 行数 | 总额 / 说明 |
|---|---|---|
| `dw_ads.daily_gmv` | 90 | 931,323,579.76 元；订单 60,200；日期连续无缺口 |
| `dw_ads.category_rank` / `age_dist` | 6 / 4 | 均为 90 天全量；合计 931,323,579.76 元；年龄订单合计 60,200 |
| `rt_dw.ads_daily_gmv` | 90 | 931,323,579.76 元；历史快照按日连续聚合 |
| `rt_dw.dws_daily_gmv_window` | 90 | 931,323,579.76 元；读取 DWD `event_time`；95 天 watermark bootstrap + 0 元哨兵；1 天 TUMBLE |
| `rt_dw.dwd_order_detail` | 120,322 | 60,200 单；931,323,579.76 元；含 `event_time`、`category`、`region_name`、`age_group` |
| `rt_dw.ods_products` / `ods_users` | 200 / 20,000 | DWD 无维表字段时的回退 join 维表 |

> 主链路侧质量门 29/29 通过（lead 通知）；本看板独立再做 5 项对账（见下）。

## 2. 启动与运行

```bash
# 依赖安装（仅首次；pypi.org 在 VM 上超时，用清华镜像）
python3 -m venv /home/data/bi_env
/home/data/bi_env/bin/pip install -i https://pypi.tuna.tsinghua.edu.cn/simple -r stream/requirements_bi.txt

# 启动
cd /home/data/spark-retail-dw
/home/data/bi_env/bin/streamlit run stream/interactive_bi.py \
  --server.port 8501 --server.address 0.0.0.0 --server.headless true \
  --browser.gatherUsageStats false \
  --theme.primaryColor "#3C8C8C" --theme.backgroundColor "#F4F8F8" \
  --theme.secondaryBackgroundColor "#FFFFFF" --theme.textColor "#1F4E4E"
```

- 实测进程：本次口径同步后于 `2026-12-18 20:54` 重启，PID **54867**（`/tmp/interactive_bi.pid`，日志 `/tmp/interactive_bi.log`）。
- 健康检查：`curl http://127.0.0.1:8501/_stcore/health` → `ok`；监听 `0.0.0.0:8501`。
- Windows 直连 `http://192.168.143.128:8501/_stcore/health` → HTTP 200；同网段可直接访问，无需隧道。
- 停止：`kill "$(cat /tmp/interactive_bi.pid)"` 或 `pkill -f "streamlit run stream/interactive_bi.py"`。

## 3. 脚本内置对账（5 项，真实库实测；本轮 20:54:37 复核）

启动时自动执行；核心 3 项必过，增强 2 项通过才启用。验证时主链路 6 个作业在运行，但看板不读取作业状态、只读 MySQL 已落库结果；实测查询 + 校验 778 ms、90 行：

| 级别 | 校验项 | 结果 | 实测输出 |
|---|---|---|---|
| 必过 | 离线 ADS 日表 | **PASS** | 90 天（2026-01-01 ~ 2026-03-31，连续无缺口）· 订单 60,200 单 · 总额 931,323,579.76 元 |
| 必过 | 实时 ADS 逐日对账 | **PASS** | 90 天对齐 · 总额 931,323,579.76 元 · 最大日差 **2.98e-08 元**（2026-01-29，实时 − 离线 = -2.98e-08 元）· 差异天数 **0**（\|差\| > 0.01 元）· 差值恰为 0 共 8 天 |
| 必过 | ADS 结构表自洽 | **PASS** | 品类 6 类合计 931,323,579.76 元（存储占比 vs 重算最大差 0.0044 pct）· 年龄 4 组合计 931,323,579.76 元 / 60,200 单（与离线订单一致） |
| 增强 | 实时窗口 DWS 逐日对账 | **PASS** | 90 天对齐 · 总额 931,323,579.76 元 · 与离线最大日差 2.98e-08 元（2026-01-29）· 与实时 ADS 最大差 **0.00e+00 元** · 差异天数 0 天 |
| 增强 | DWD 明细 ↔ ADS / 结构 | **PASS** | 120,322 行 / 60,200 单 / 931,323,579.76 元；按日订单数 90/90 一致、按日金额最大差 1.86e-09 元；品类 6 类与年龄 4 组全量重算与 ADS 一致（最大差 0.00 元、年龄订单差 0 单） |

页面显示：`数据健康 PASS · 5/5 项对账通过`；头部徽章 `✓ 对账 PASS · 5/5`。指标数值与首轮一致（数据未变）。

补充数字：

- 区间对账差（Decimal 精确和）：**-2.70e-08 元**（页面 KPI 显示 `0.00 元`，副标题给精确值）。
- 累计绝对日差合计：**8.36e-07 元**；最大绝对日差：2.98e-08 元；差异天数 0；差值恰为 0：8 天。
- 日均 GMV 1,034.80 万元；客单价 15,470.49 元；日均 UV 658.3（各日 UV 算术平均，非区间去重）。
- 品类：电脑 18.97%、服饰 18.95%、手机 18.70%、家电 15.34%、食品 14.21%、图书 13.83%；年龄：18-25 19.1%、26-35 23.0%、36-45 23.4%、46+ 34.5%（订单 11,473 / 13,829 / 14,198 / 20,700）。

## 4. 筛选 / 口径 / 刷新 / 文案（AppTest，本轮关键用例）

用 `streamlit.testing.v1.AppTest` 在真实库上驱动页面（无需浏览器）；本轮全部 `exception=[]`、4 个 Plotly 图表正常生成：

| 用例 | 断言结果 |
|---|---|
| 默认（全部 90 天 / 连续聚合 ADS / 当前区间结构） | 侧栏 3 组控件、4 图、31 段 markdown；`9.3132 亿元`、`931,323,579.76`、`2.98e-08`、`60,200`、`15,470.49`、`1,034.80`、`658.3`、`数据健康 PASS · 5/5` 全部命中；趋势/差值 x 长度 90；品类/年龄合计均 931,323,579.76 元；年龄中心 `9.3132 亿元`；趋势 trace 名 `离线 ADS · dw_ads.daily_gmv` / `实时 连续聚合 ADS · rt_dw.ads_daily_gmv` |
| **本轮文案断言** | 页面全部文本（markdown + caption）**不含**旧口径表述（作业运行状态硬编码、窗口旧语义、连续聚合旧描述）；**包含**「主链路 Flink 作业状态（是否运行/是否在消费）不作为页面数据实时性的承诺」「页面只读 MySQL 中已落库的离线 ADS 与实时 ADS/DWS 结果，刷新只重新查询 MySQL」「连续聚合：历史快照批量计算 / 按日连续聚合（GROUP BY order_date）」「窗口：读取 DWD event_time，95 天 watermark bootstrap + 0 元哨兵，1 天 TUMBLE」「非线上埋点」 |
| 最近 30 天 | 区间 `2026-03-02 ~ 2026-03-31`、30 天；GMV 309,109,159.44、订单 19,983；趋势 x 长度 30 |
| 最近 14 天 | 区间 `2026-03-18 ~ 2026-03-31`、14 天；GMV 143,310,984.29、订单 9,286；趋势 x 长度 14 |
| 自定义单日 2026-01-29 | 1 天；GMV 10,468,047.29、订单 679；趋势 x 长度 1、实时线切 `lines+markers` |
| 实时口径切「事件时间窗口 DWS」 | 趋势图第二条 trace 名变为 `实时 事件时间窗口 DWS · rt_dw.dws_daily_gmv_window`；`与实时 ADS 最大差 0.00e+00 元` 仍命中；最大日差仍 2.98e-08 元 |
| 结构口径切「ADS 全量 90 天」 | 页面标注「ADS 全量 90 天（不随日期筛选变化）」；合计 931,323,579.76 元 / 60,200 单 |
| 刷新按钮 | 点击后最近刷新时间由 `2026-12-18 20:54:38` → `2026-12-18 20:54:41`（清缓存重查生效）；无异常 |

> 首轮还验证了自定义 2026-02（28 天：GMV 292,152,609.69、订单 18,817、UV 661.8）以及 mock 库降级/失败路径（见第 5 节）；本轮仅文案同步、校验与筛选逻辑未改，因此只重跑上述关键用例 + 核心对账。

筛选区间实测指标（独立复算，与页面一致）：

| 筛选 | 天数 | 离线 GMV（元） | 订单数 | 客单价（元） | 日均 UV | 最大日差（元） |
|---|---|---|---|---|---|---|
| 全部 90 天 | 90 | 931,323,579.76 | 60,200 | 15,470.49 | 658.3 | 2.98e-08（01-29） |
| 最近 30 天 | 30 | 309,109,159.44 | 19,983 | 15,468.61 | 655.4 | 2.24e-08（03-21） |
| 最近 14 天 | 14 | 143,310,984.29 | 9,286 | 15,433.02 | 651.9 | 2.24e-08（03-21） |
| 自定义 2026-02 | 28 | 292,152,609.69 | 18,817 | 15,525.99 | 661.8 | 2.24e-08（02-05） |
| 自定义 2026-01-29 | 1 | 10,468,047.29 | 679 | 15,416.86 | 672.0 | 2.98e-08（01-29） |

所有区间差异天数均为 0；区间结构合计与离线 ADS 区间合计一致。

## 5. 降级 / 失败路径（首轮 mock 库验证，本轮未重跑）

以下为首轮（20:47 前）在独立 mock 库（`bi_mock_*`，不改动 `dw_ads` / `rt_dw`）上的验证记录；本轮只改文案、校验逻辑未变，未重跑 mock，测试库已全部清理：

| 场景 | 构造 | 结果 |
|---|---|---|
| 只有离线 + 实时 ADS，无窗口/DWD/维表 | `bi_mock_degraded` | 核心 PASS（3/3）；增强 0/2 自动降级；侧栏只剩日期范围；页面显示「核心对账 PASS · 增强口径 0/2」「已降级为连续聚合 ADS」「已降级为 ADS 全量 90 天」；4 图仍正常出图 |
| 实时 ADS 为空 | `bi_mock_empty` | 核心 FAIL；**0 图**；健康区列出「实时 ADS 存在空值/非法行或为空；天数 0 ≠ 90；日期缺失 90 天；总额 0.00 ≠ 目标…」；错误提示停止出图并提示 rt_dw 重建完成后刷新 |
| 旧版 DWD（无 `category`/`age_group` 字段） | `bi_mock_old` | 回退 join `ods_products` / `ods_users`，5/5 PASS（DWD 120,322 行 / 60,200 单、按日订单 90/90、品类/年龄全量一致） |
| 窗口表缺失 | 同上降级库 | 窗口项显示「不可用（已降级为连续聚合 ADS）」 |

## 6. 浏览器截图（本轮重截）

| 项 | 值 |
|---|---|
| 截图 | [`docs/interactive_bi.png`](interactive_bi.png) |
| 尺寸 / 大小 | **2000 × 2823 px**，**739,600 字节** |
| SHA256 | `c7d3febb876bfbad10bcaa14c6f255cbe06c7c8affecf6263d5a06809ecd34e1` |
| 采集时间 | 2026-12-18 **20:54:52**（Asia/Shanghai，页面内最近刷新时间同） |
| 方式 | Playwright 1.66.0 + 本机 Edge 159.0.4402.55（headless）；视口 1600 CSS px、DPR 1.25；等 4 个 Plotly 图与「数据健康 PASS」渲染完成后，将视口高度调到内容高度（2258 CSS px）再 full-page 截图 |
| 数据视角 | 默认：全部 90 天 / 连续聚合 ADS / 当前日期区间结构 |
| 画面口径 | 快照条显示「页面只读 MySQL … 主链路 Flink 作业状态（是否运行/是否在消费）不作为页面数据实时性的承诺」；侧栏 caption 显示「连续聚合：历史快照批量计算 / 按日连续聚合（GROUP BY order_date）；窗口：读取 DWD event_time，95 天 watermark bootstrap + 0 元哨兵，1 天 TUMBLE」；侧栏快照卡与页脚同步使用新口径（页面只读已落库结果 + 快照边界） |
| 内容 | 标题 + 快照说明 + 8 KPI + 4 图（趋势 / 逐日差异 / 品类 / 年龄）+ 5 项对账 + 侧栏（日期/实时口径/结构口径/刷新）+ 页脚 |
| 页面校验 | 无 pageerror；4 个 `.js-plotly-plot` 渲染；趋势图 y 轴 950–1,150 万元、差值图 -4~4；页面内容高 2258 CSS px；5/5 PASS 不变 |

截图由 VM 上运行中的 `http://192.168.143.128:8501` 采集；本地 `docs/interactive_bi.png` 与 VM 仓库同名文件 SHA256 一致（`c7d3febb…34e1`）。

## 7. 文件与仓库状态

| 文件 | 状态 | SHA256 / 备注 |
|---|---|---|
| `stream/interactive_bi.py` | 本轮修改（文案 + 重跑/重截） | `9ac7813214d8612633975b5a7732a807521ea77a7e04f3cc428751a62fe68879`；1824 行 / 94,731 字节 |
| `stream/requirements_bi.txt` | 未变 | `d1380d1bc552a2e8abb198c0ae90a9933517c33ef1cd83618e29a57ef4aa864c` |
| `stream/BI_README.md` | 本轮修改 | `35a3991c0fb49d380793d30c3602419a20303a247052a39d26e85833a89ff152` |
| `docs/interactive_bi.png` | 本轮重截 | 见第 6 节 |
| `docs/interactive_bi.md` | 本轮修改 | 本文件（自身哈希不在此列出，避免自引用） |

本轮变更文件：`stream/interactive_bi.py`、`stream/BI_README.md`、`docs/interactive_bi.md`、`docs/interactive_bi.png`（`requirements_bi.txt` 未变）。

- 仅这些新增文件；**未修改** DWD/DWS SQL、`ai/`、根 README、`stream/README.md`、既有 docs 文件。
- 未 `git commit`、未 push；由 lead 统一提交。
- VM 仓库中另有主链路事件时间改造带来的既有改动（`stream/*.sql` 等）与新增脚本，与本看板无关，未触碰。
- 运行环境 `/home/data/bi_env`、`/tmp/interactive_bi.{pid,log}` 在仓库外，不进 Git。
- 测试用 `bi_mock_*` 库已清理；`dw_ads` / `rt_dw` 数据未被本看板写入或修改。
- 本地与 VM 的 `interactive_bi.py` / `interactive_bi.png` / `BI_README.md` / `interactive_bi.md` 哈希一致。

## 8. 未完成 / 风险（摘要）

完整列表见 [`stream/BI_README.md`](../stream/BI_README.md) 第 10 节。关键边界：

1. **非实时生产**：90 天历史快照（2026-01-01 ~ 2026-03-31）；页面只读 MySQL 已落库结果，刷新只重查 MySQL；主链路 Flink 作业状态（是否运行/是否在消费）不作为页面数据实时性的承诺。
2. **实时口径只有 GMV**：订单数 / 客单价 / UV 来自离线 ADS（页面已标注），不可当实时指标。
3. **窗口口径的边界**：`dws_daily_gmv_window` 读取 DWD `event_time`（源表补充的日内时间，**非线上埋点**），用 95 天 watermark bootstrap + 0 元哨兵在 90 天历史快照上推进 watermark，再按 1 天 TUMBLE 聚合；当前与连续聚合 ADS 逐日差 **0.00**。它验证了事件时间窗口语义与结果正确性，但输入仍是历史快照；真实线上增量流需要真实事件时间、把 95 天 delay 调小到分钟级，并处理乱序/迟到数据与状态后端。
4. **品类/年龄区间结构依赖 DWD**：DWD 不可用/对账不过时降级为 ADS 全量 90 天（不随日期变化）；ADS 结构表本身无日期维度。
5. **演示级部署**：Streamlit 单进程 nohup、无认证/HTTPS/监控；生产应加反代 + 只读账号，或迁移到正式 BI 平台。
6. **UV 为日均值**，不是区间去重用户数。
7. **数据基线变化需同步常量**：若 `dw_ads` / `rt_dw` 的 90 天 / 931,323,579.76 基线改变，核心校验会 FAIL 并停止出图（有意设计），需更新 `interactive_bi.py` 顶部常量与文档。
8. **未做**：登录/权限、导出 PNG、告警、国家/月度/RFM 等 18 个月零售数仓视图（与 90 天流批对账不同源，避免口径混淆）。
