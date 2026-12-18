# 交互式 BI 看板（Streamlit + Plotly）

> 在现有离线 ADS（`dw_ads`）与实时 ADS / DWS（`rt_dw`）之上新增的交互式经营看板。
> 不新建项目、不改 DWD/DWS SQL、不改 `ai/`、不改根 README；只新增 `stream/interactive_bi.py`、`stream/requirements_bi.txt`、`stream/BI_README.md`、`docs/interactive_bi.png`、`docs/interactive_bi.md`。

![交互式 BI 看板截图](../docs/interactive_bi.png)

## 1. 一句话

把已经对好账的 90 天 ADS 数据，变成**能点日期、能切口径、能悬停看明细、每次刷新都能复算对账**的页面；页面上的每个数字都来自 MySQL 现有表，没有写死的业务数字。

## 2. 数据快照与非实时生产边界（先看这里）

- **数据窗口**：`2026-01-01 ~ 2026-03-31`，90 天历史快照，**非实时生产数据**。
- **页面只读 MySQL**：页面读取 MySQL 中已落库的离线 ADS 与实时 ADS/DWS 结果；「最近刷新」只是**本次重新查询 MySQL 的时间**，不代表有新数据写入，也不代表主链路消费进度。
- **不依赖主链路运行状态**：**主链路 Flink 作业状态（是否运行 / 是否在消费）不作为页面数据实时性的承诺**——即使作业正在运行，页面展示的仍是已落库的 90 天历史快照，不会自动变成在线实时数据。
- **实时 ADS / DWS 的语义**：
  - **连续聚合 ADS**：`rt_dw.ads_daily_gmv` 是历史 90 天快照的批量计算 / 按日连续聚合结果（按 `order_date` GROUP BY，过滤 `order_id > 0`），写入 Kafka DWS 与 MySQL ADS。
  - **事件时间窗口 DWS**：`rt_dw.dws_daily_gmv_window` 读取 DWD 的 `event_time`；为在 90 天历史快照上推进 watermark，使用 **95 天 watermark bootstrap + 0 元哨兵**（哨兵 `event_time = 2026-07-15`，watermark ≈ 2026-04-11），按 **1 天 TUMBLE** 聚合，SQL 过滤 `dt < 2026-04-01`，落库 90 行。
  - **`event_time` 是源表补充的日内时间**（`order_date` + 源表按 `order_id` 生成的日内秒，**非线上埋点/在线行为时间**）；真实线上增量流仍需使用真实事件时间，把 95 天 watermark delay 调小到分钟级，并处理乱序/迟到数据。
  - 当前窗口 DWS 与连续聚合 ADS 逐日差 **0.00**；两者与离线 ADS 的逐日最大差均为 2.98e-08 元（浮点精度）。
- **本看板只读**：启动时对 MySQL 做只读查询 + 对账，不写库、不改任何 SQL 或现有文件；rt_dw 重建（`event_time`、DWD 维表字段等）由主链路负责。

## 3. 快速开始（VM 实测）

依赖装在**独立 venv** `/home/data/bi_env`，与 `ai/` 的虚拟环境隔离；依赖清单在 `stream/requirements_bi.txt`。

```bash
# 1) 首次：创建独立 venv 并安装依赖
#    注意：VM 上 pypi.org 直连超时，使用清华/阿里云镜像
python3 -m venv /home/data/bi_env
/home/data/bi_env/bin/pip install -i https://pypi.tuna.tsinghua.edu.cn/simple -r stream/requirements_bi.txt

# 2) 启动（在 VM 仓库根目录 /home/data/spark-retail-dw）
/home/data/bi_env/bin/streamlit run stream/interactive_bi.py \
  --server.port 8501 --server.address 0.0.0.0 --server.headless true \
  --browser.gatherUsageStats false \
  --theme.primaryColor "#3C8C8C" --theme.backgroundColor "#F4F8F8" \
  --theme.secondaryBackgroundColor "#FFFFFF" --theme.textColor "#1F4E4E"
```

访问方式：

- VM 本机：`http://127.0.0.1:8501`
- 同网段（Windows 已实测直连）：`http://192.168.143.128:8501`
- 或 SSH 隧道：`ssh -L 18501:127.0.0.1:8501 data@192.168.143.128`，再开 `http://127.0.0.1:18501`

当前 VM 上已用 `nohup` 后台运行（本次口径同步后于 2026-12-18 20:54 重启，PID **54867**；以 `/tmp/interactive_bi.pid` 为准）：

```bash
cat /tmp/interactive_bi.pid      # 进程号（本次验收时为 54867）
tail -f /tmp/interactive_bi.log  # 启动日志
# 停止：
kill "$(cat /tmp/interactive_bi.pid)" 2>/dev/null || pkill -f "streamlit run stream/interactive_bi.py"
```

> 后台进程不是 systemd/supervisor 托管，VM 重启后需按上面命令重新启动；8501 没有登录认证，建议只在内网 / SSH 隧道内访问。

环境：VM Python 3.12.3；`streamlit 1.68.0`、`plotly 7.2.0`、`pandas 3.1.2`、`SQLAlchemy 2.1.10`、`PyMySQL 1.2.4`（见 `requirements_bi.txt`）。

### 可选环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `MYSQL_HOST` / `MYSQL_PORT` | `127.0.0.1` / `3306` | MySQL 连接 |
| `MYSQL_USER` / `MYSQL_PASSWORD` | `root` / `123456` | 与项目现有环境一致；生产建议改只读账号 |
| `MYSQL_DB_OFFLINE` / `MYSQL_DB_REALTIME` | `dw_ads` / `rt_dw` | 默认读现有库；测试时可指向快照副本（本次验证降级/旧 schema 时用过 `bi_mock_*`，已清理） |

## 4. 页面功能

### 4.1 筛选与口径（左侧栏）

| 控件 | 选项 | 行为 |
|---|---|---|
| 日期范围 | 全部 90 天 / 最近 30 天 / 最近 14 天 / 自定义 | 影响 KPI、趋势图、差值图、对账摘要；结构口径为「当前日期区间」时也影响品类/年龄图 |
| 实时口径 | 连续聚合 ADS（`rt_dw.ads_daily_gmv`，历史快照批量计算/按日连续聚合）/ 事件时间窗口 DWS（`rt_dw.dws_daily_gmv_window`，读取 DWD `event_time`；95 天 watermark bootstrap + 0 元哨兵；1 天 TUMBLE） | 决定「实时」序列与实时 KPI、日差图、摘要。两个口径启动时都与离线 ADS 逐日对账，未通过/不可用会自动降级 |
| 品类 / 年龄结构口径 | 当前日期区间（明细重算）/ ADS 全量 90 天 | 前者由 `rt_dw.dwd_order_detail` 按日期筛选后重算（优先用 DWD 自带 `category` / `age_group`，缺失回退 join `ods_products` / `ods_users`）；后者读 `dw_ads.category_rank` / `age_dist`，**不随日期筛选变化**并在页面明确标注 |
| 刷新数据 | 按钮 | 清空 60s 缓存并重新查询 MySQL；刷新时间、查询耗时同步更新 |

当前区间以 chip 形式显示在侧栏；右上角显示「快照 · 非实时生产」和「对账 PASS · 5/5」。

### 4.2 KPI（8 张卡）

- 离线 GMV、实时 GMV、区间对账差（实时 − 离线；接近 0 显示 `0.00 元`，副标题给精确科学计数法）、最大绝对日差（含峰值日与超阈值天数）
- 订单数（离线 ADS `order_cnt` 合计，仅 paid）、客单价（区间 GMV ÷ 区间订单数）、日均 GMV、日均 UV（按日去重 UV 的日均，**非区间去重**）

### 4.3 图表（4 个 Plotly 交互图）

1. **日 GMV 趋势（万元）**：离线实线 + 实时虚线，悬停同时显示离线/实时/日差/订单数/UV；峰值与均值写在图上方说明。
2. **逐日差异（实时 − 离线）**：柱状图，青绿=实时高于离线、暖橙=实时低于离线；纵轴单位 1e-8 元（差异只有浮点精度量级）。容差 0.01 元 = 1,000,000 × 1e-8 元，远大于图示范围，因此不画容差线，并在图下说明。
3. **品类 GMV 排行**：横向条形，标签为 GMV（亿元）与占比；悬停显示元级 GMV 与占比。
4. **年龄结构**：环形图，中心为合计 GMV 与天数/订单数；悬停显示分年龄 GMV、占比、订单数。

右侧「对账摘要」卡汇总当前区间的对账差、最大日差、超阈值天数、累计绝对日差、当前实时口径与 PASS/FAIL。

### 4.4 数据健康与明细

- 5 项校验：**必过 3 项**（离线 ADS 日表 / 实时 ADS 逐日对账 / ADS 结构表自洽）+ **增强 2 项**（实时窗口 DWS / DWD 明细 ↔ ADS / 结构）。
- 「按日对账明细（当前区间）」展开可看逐日表并下载 CSV（含实时口径、日差、订单、UV、是否在容差内）。
- 「口径说明与字段字典」写清 GMV/订单/UV/客单价/结构口径/快照语义与常见口径陷阱。

## 5. 数据源与口径

| 用途 | 表 | 说明 |
|---|---|---|
| 离线日 GMV / 订单 / UV | `dw_ads.daily_gmv` | `gmv` 为 TEXT，读取时同时用 Decimal 求和；`order_cnt` 为 paid 订单数 |
| 离线品类 / 年龄 | `dw_ads.category_rank`、`dw_ads.age_dist` | 90 天全量，无日期维度 |
| 实时日 GMV（连续聚合） | `rt_dw.ads_daily_gmv` | 历史快照批量计算 / 按日连续聚合（按 `order_date` GROUP BY，过滤 `order_id > 0`）；`(dt, gmv)`，90 行 |
| 实时日 GMV（事件时间窗口） | `rt_dw.dws_daily_gmv_window` | 读取 DWD `event_time`；95 天 watermark bootstrap + 0 元哨兵；1 天 TUMBLE；90 行；当前与 ADS 逐日差 0.00 |
| 区间品类 / 年龄重算 | `rt_dw.dwd_order_detail`（+ `ods_products` / `ods_users` 回退） | DWD 现有 120,322 行，含 `event_time`（源表补充日内时间，非线上埋点）、`category`、`region_name`、`age_group`；旧 schema 只 join 维表的回退路径也已测试 |

统一口径：仅 `paid` 订单；GMV = `Σ(quantity × unit_price)` 四舍五入 2 位；订单数 = `COUNT(DISTINCT order_id)`；UV 按日去重；日差 = 实时 − 离线；容差 0.01 元。

## 6. 对账与校验结果（2026-12-18 20:54 口径同步后复核；真实 `dw_ads` / `rt_dw`）

> 验证时主链路 6 个 Flink 作业（CDC 订单 / CDC 明细 / DWD / DWS-ADS / 事件时间窗口 / 维表 CDC）在运行；本看板不读取作业状态，仍只展示 MySQL 已落库的 90 天历史快照。

| 级别 | 校验项 | 结果 | 实测 |
|---|---|---|---|
| 必过 | 离线 ADS 日表 | PASS | 90 天（2026-01-01 ~ 2026-03-31，连续无缺口）· 60,200 单 · 931,323,579.76 元 |
| 必过 | 实时 ADS 逐日对账 | PASS | 90 天对齐 · 总额 931,323,579.76 元 · 最大日差 **2.98e-08 元**（2026-01-29，实时 − 离线 = -2.98e-08）· 差异天数 **0** · 差值恰为 0 共 8 天 |
| 必过 | ADS 结构表自洽 | PASS | 品类 6 类合计 931,323,579.76 元（存储占比 vs 重算最大差 0.0044 pct）；年龄 4 组合计 931,323,579.76 元 / 60,200 单 |
| 增强 | 实时窗口 DWS 逐日对账 | PASS | 90 天对齐 · 总额 931,323,579.76 元 · 与离线最大日差 2.98e-08 元 · 与实时 ADS 最大差 0.00e+00 元 · 差异 0 天 |
| 增强 | DWD 明细 ↔ ADS / 结构 | PASS | 120,322 行 / 60,200 单 / 931,323,579.76 元；按日订单数 90/90 一致、按日金额最大差 1.86e-09 元；品类/年龄全量重算最大差 0.00 元、年龄订单差 0 单 |

补充指标：区间对账差（Decimal 精确和）= **-2.70e-08 元**；累计绝对日差合计 = **8.36e-07 元**；日均 GMV = 1,034.80 万元；客单价 = 15,470.49 元；日均 UV = 658.3（各日 UV 算术平均）。

> 说明：逐日差用 float64（MySQL DOUBLE 口径）计算；离线 TEXT 的 Decimal 精确和与实时 DOUBLE 的精确和相差 -2.70e-08 元。两者都远小于 0.01 元容差，属于浮点精度量级。

### 筛选区间实测（页面 + AppTest 验证）

| 筛选 | 天数 | 离线 GMV（元） | 订单数 | 客单价（元） | 日均 UV | 最大日差（元） |
|---|---|---|---|---|---|---|
| 全部 90 天 | 90 | 931,323,579.76 | 60,200 | 15,470.49 | 658.3 | 2.98e-08（01-29） |
| 最近 30 天（03-02 ~ 03-31） | 30 | 309,109,159.44 | 19,983 | 15,468.61 | 655.4 | 2.24e-08（03-21） |
| 最近 14 天（03-18 ~ 03-31） | 14 | 143,310,984.29 | 9,286 | 15,433.02 | 651.9 | 2.24e-08（03-21） |
| 自定义 2026-02（28 天） | 28 | 292,152,609.69 | 18,817 | 15,525.99 | 661.8 | 2.24e-08（02-05） |
| 自定义 2026-01-29（单日） | 1 | 10,468,047.29 | 679 | 15,416.86 | 672.0 | 2.98e-08（01-29） |

所有区间差异天数均为 0；区间结构合计与离线 ADS 区间合计一致（AppTest 校验通过）。

## 7. 验证方式（摘要）

- **Streamlit AppTest**（真实库，无浏览器）：
  - 初始页：3 个侧栏控件（日期范围 / 实时口径 / 结构口径）、4 个 Plotly 图、31 段 markdown、无异常；5/5 校验 PASS。
  - 筛选：最近 30 天 / 最近 14 天 / 自定义 2 月 / 单日 2026-01-29 的 KPI、结构合计、图表 x 长度（90/30/14/1）全部随筛选变化；单日实时线自动切 `lines+markers`。
  - 口径：窗口 DWS 切换后趋势图第二条 trace 变为 `rt_dw.dws_daily_gmv_window`；ADS 全量结构在 30 天筛选下仍显示 90 天全量（合计 931,323,579.76 / 60,200 单）并明确标注。
  - 刷新：点击「刷新数据」后最近刷新时间从 `20:54:38` 变为 `20:54:41`（清缓存重查生效）。
  - 口径同步文案检查：页面全部文本（markdown + caption）已统一为新口径——事件时间窗口读 DWD `event_time`（95 天 watermark bootstrap + 0 元哨兵，1 天 TUMBLE）、连续聚合为历史快照批量计算 / 按日连续聚合、快照边界不依赖作业运行状态、`event_time` 非线上埋点；旧口径关键词已清除。
  - 降级（上一轮 mock 库验证，本轮仅做文案同步、校验逻辑未改，未重跑 mock；`bi_mock_*` 已清理）：只有离线 + ADS 的 mock 库 → 核心 PASS、增强 0/2、窗口/结构自动降级、4 图仍可看；ADS 为空的 mock 库 → 核心 FAIL、0 图、显示原因与刷新提示；旧版 DWD（无 `category` / `age_group` 字段）mock 库 → 回退 join 维表，5/5 PASS。
- **浏览器实测**：VM 上运行 `http://192.168.143.128:8501`，用 Edge headless（Playwright，1600 CSS px @1.25x，full-page）截图；页面无 JS 报错，4 个 Plotly 图渲染完成，内容高度 2258 CSS px。截图见 `docs/interactive_bi.png`（**2000×2823 px，739,600 字节**，2026-12-18 20:54:52 重截，画面已使用新口径文案）。
- **无仓库污染**：只读查询 MySQL；未修改 DWD/DWS SQL、`ai/`、根 README；未 commit/push。测试用的 `bi_mock_*` 库已清理；主链路重建的既有改动未触碰。

## 8. 文件清单

| 文件 | 作用 |
|---|---|
| `stream/interactive_bi.py` | Streamlit 单文件应用（数据读取、5 项校验、筛选/KPI/结构计算、Plotly 图表、CSS） |
| `stream/requirements_bi.txt` | 独立依赖清单（streamlit / plotly / pandas / SQLAlchemy / PyMySQL），装在 `/home/data/bi_env` |
| `stream/BI_README.md` | 本文件：启动、口径、验证、风险 |
| `docs/interactive_bi.png` | 运行中页面的 full-page 截图（2000×2823，2026-12-18 20:54:52 口径同步后重截） |
| `docs/interactive_bi.md` | 本次验证记录：命令、数字、AppTest 结果、截图信息、降级测试 |

运行环境 `/home/data/bi_env` 与 `/tmp/interactive_bi.{pid,log}` 在仓库外，不进入 Git。

## 9. 降级与故障处理

| 情况 | 行为 |
|---|---|
| 实时 ADS 为空 / 行数变化 / 对账失败 | 核心 FAIL：页面显示失败原因 + 检查清单，**停止输出 KPI 与图表**，避免展示未对账数字；保留侧栏刷新按钮 |
| 窗口 DWS 表缺失 / 为空 / 对账未通过 | 增强项显示「降级」；隐藏窗口口径选项，强制使用连续聚合 ADS；页面提示已降级；核心 3 项仍可用 |
| DWD 或维表缺失 / 为空 / 对账未通过 | 增强项显示「降级」；隐藏「当前日期区间」结构选项，结构改用 ADS 全量 90 天并明确标注 |
| MySQL 连不上 / 库表不存在 | 显示错误页 + 连接信息 + 重试按钮；不展示任何数字 |
| 只读查询偶发失败 | 可选表读取失败只影响增强项（降级）；核心表失败走核心 FAIL / 错误页 |

核心 3 项任何一项未通过都会阻断出图；增强项永远只做「通过才启用」。

## 10. 已知边界 / 风险 / 未完成

1. **非实时生产**：90 天历史快照（2026-01-01 ~ 2026-03-31）；页面只读 MySQL 已落库结果，刷新只重查 MySQL，不是流式实时；无增量/新数据接入。**主链路 Flink 作业状态（是否运行/是否在消费）不作为页面数据实时性的承诺**。
2. **实时口径只覆盖 GMV**：实时 ADS/DWS 只有日 GMV；订单数、客单价、UV 来自离线 ADS（KPI 副标题已注明「离线 ADS」）。不能把订单数/UV 当作实时指标。
3. **窗口口径的边界**：`dws_daily_gmv_window` 读取 DWD `event_time`，用 **95 天 watermark bootstrap + 0 元哨兵** 在 90 天历史快照上推进 watermark，再按 **1 天 TUMBLE** 聚合（SQL 过滤 `dt < 2026-04-01`）；当前与连续聚合 ADS 逐日差 0.00。`event_time` 是**源表补充的日内时间（非线上埋点）**：它验证了事件时间窗口语义与结果正确性，但输入仍是历史快照；真实线上增量流需要真实事件时间、把 95 天 delay 调小到分钟级，并处理乱序/迟到数据与状态后端。
4. **品类/年龄的区间结构依赖 DWD**：若 DWD 或维表不可用/对账不过，会自动降级为 ADS 全量 90 天（不随日期变化）；ADS 的 `category_rank` / `age_dist` 本身没有日期维度。
5. **UV 口径**：页面只给各日 UV 的算术平均，不做跨日去重；不能当作区间去重用户数。
6. **单进程演示级部署**：Streamlit 单进程 + nohup，无认证、无 HTTPS、无多租户/权限/审计/监控；仅建议内网/SSH 隧道演示；生产应放反向代理 + SSO/只读 DB 账号，并考虑 Metabase/Superset 等正式 BI 平台或把本页作为原型。
7. **刷新机制**：60s 缓存 + 手动刷新；无自动轮询、无 WebSocket 推送、无快照版本对比；要「真实时」需接在线事件时间流 + 轮询/推送与数据新鲜度 SLA；主链路作业运行状态本身不构成页面数据实时性承诺。
8. **性能**：启动时读 120,322 行 DWD 做结构重算与对账（实测查询+校验 < 1s，缓存 60s）；数据量增大后应改为 SQL 聚合/预计算表。筛选在内存 DataFrame 上完成，当前 90 行很快。
9. **数据快照变更后**：若主链路重跑导致 `dw_ads` 或 `rt_dw` 行数/总额变化，核心校验会 FAIL 并停止出图（这是有意设计）；需要按新基线更新常量 `EXPECTED_DAYS` / `EXPECTED_TOTAL`（`interactive_bi.py` 顶部）并同步口径文档。
10. **安全**：默认 MySQL 账号沿用项目现有 `root/123456`；页面不显示密码；生产请改为只读专用账号与密钥管理。
11. **兼容性**：依赖已 pin；在 VM Python 3.12 + Edge/Chromium 实测；中文字体由浏览器端系统字体（Microsoft YaHei / PingFang SC）渲染，服务器无需中文字体。未做移动端/窄屏专门适配（1600–1920 宽最佳）。
12. **未做**：登录/权限、导出 PNG、邮件/IM 告警、多页面路由、国家/月度/RFM 等独立零售数据集视图（`dw_ads` 中这些表属于 18 个月零售数仓，与 90 天流批对账不同源，故意未混入主看板，避免口径混淆）。

## 11. 自检 / 复跑要点

- 打开页面先看右上角徽章与「数据健康」：应为 `对账 PASS · 5/5`；顶部/侧栏/页脚都有「快照 · 非实时生产」提示。
- 改日期范围：KPI、趋势、差值、摘要（以及「当前日期区间」结构）应同步变化；切「ADS 全量 90 天」后结构图保持 931,323,579.76 / 60,200 单并标注不随筛选变化。
- 切实时口径：趋势图图例/摘要/当前口径应变为 `事件时间窗口 DWS · rt_dw.dws_daily_gmv_window`；数值差异仍为浮点精度量级。
- 点「刷新数据」：最近刷新时间与查询耗时更新。
- 即使主链路 Flink 作业在运行，页面展示的仍是 MySQL 已落库的 90 天快照；不要期待页面自动变成在线实时数据。
- 若 `rt_dw` 正在重建（ADS 为空）：页面会显示核心 FAIL + 原因，不会展示旧数字或假数字；待写入完成后点刷新即可恢复。
