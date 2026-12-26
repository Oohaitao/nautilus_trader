# Home-Intel Nautilus Trader v2 模拟实盘与历史回测服务开发与验收记录

> **仓库 / 分支**：`Oohaitao/nautilus_trader` · `feat/home-intel-sim-service`（基于 `develop` `32da20f`）  
> **部署目录**：`/app/nautilus-sim/`（源码：`source-code/deploy/home-intel-sim/`；运行态 `.env` 与 `data/` 不入 Git）  
> **镜像与版本**：`python:3.13-slim-bookworm` + `nautilus-trader==2.0.0rc12`（`--only-binary=nautilus-trader` 预编译 wheel，零 Rust 编译）  
> **安全边界**：零实盘凭据；仅映射 `127.0.0.1:30090:30090`；ClickHouse 严格只读 `SELECT`；GBrain 写入严格隔离在 `sim-nautilus-account-1`（`account_private`）。

---

## 一、架构与模块清单

| 模块 | 职责说明 |
| :--- | :--- |
| `deploy/home-intel-sim/Dockerfile` | `python:3.13-slim-bookworm` 安装 `nautilus-trader==2.0.0rc12` 预编译 wheel 与 FastAPI / ClickHouse / Parquet / Redis 依赖 |
| `deploy/home-intel-sim/docker-compose.yml` | `nautilus-redis`（`redis:7-alpine`, AOF, `1gb`, 仅内部 `nautilus-net`）+ `nautilus-sim`（`127.0.0.1:30090:30090`, `host.docker.internal:host-gateway`, 健康检查） |
| `sim_service/config.py` | 环境变量加载、启动自检拒接实盘凭据（`SIM_LIVE_CREDENTIALS_FORBIDDEN`）、默认 `5x` / 区间 `5x–10x` / 硬上限 `10x`、Nautilus v2 `CryptoPerpetual` 构造 |
| `sim_service/security.py` | `PrivateNetworkGuardMiddleware`（拦截 `CF-Connecting-IP`、`True-Client-IP` 与公网 `X-Forwarded-For` -> `403 private_network_only`）；`require_investment_chief`（仅放行 `investment_chief` -> 其余 `403 sim_write_denied`） |
| `sim_service/ledger.py` | SQLite WAL 账本（`/data/ledger/sim_ledger.sqlite`），全量 `Decimal` 字符串落库；`classify_attribution` 五桶归因；`python -m sim_service.ledger reset` 清理入口 |
| `sim_service/sandbox_runner.py` | 币安 USD-M `BTCUSDT-PERP.BINANCE` 公开 REST 预热 + WebSocket 实时盘口/成交/1m·3m·15m K 线/Mark/Funding；前置硬风控（必填止损 + 2% 止损风险上限 + 5x–10x 杠杆）；L2 深度 VWAP 滑点成交；自动挂 `reduce_only` 保护止损/止盈；实时 MAE/MFE 与 8h 资金费率核算；幂等下单与撤单 |
| `sim_service/ch_catalog_sync.py` | 只读连接 `alpha_market`（`192.168.2.110:18123`），`is_closed = 1` + `argMax(..., version)` 去重，写入 Nautilus v2 `ParquetDataCatalog`（1m `Bar` + `QuoteTick`）及对齐特征表 `btcusdt_1m_features.parquet` |
| `sim_service/backtest_runner.py` | 基于 Nautilus v2 `BacktestNode`（`NautilusDataType.Bar`、`MakerTakerFeeModel`、`OneTickSlippageFillModel`）+ `PortfolioAnalyzer` 事件驱动回测；内置 `ema_cross_atr_stop`、`breakout_volume_stop`、`mean_reversion_band` 三个模板 |
| `sim_service/gbrain_sink.py` | 直连 `:30083/internal/v1/memories/write`（确定性 `request_id`、`reconcile: false`、纯英文复盘）；严格锁定模拟域 `sim-nautilus-account-1`；止损亏损或坏归因标 `is_counterexample: true` 并上报 `refuted`；故障降级为 `pending` 不阻塞下单/平仓 |
| `sim_service/app.py` | FastAPI 控制面（`/health`、`/sim/sandbox/state`、`/sim/sandbox/fills`、`POST/DELETE /sim/sandbox/order`、`/sim/catalog/sync`、`/sim/backtest`） |

### GBrain 5D 范围对齐说明（真实联调发现并已修复）

联调首次写入 `:30083` 时，GBrain 返回 `403 scope_denied`：其 `accountPrivateRefMatchesScope` 正则要求当 `entity` 为 `sim-nautilus-account-1`（含 `account-1`）时，`scope.account_id` 必须同为 `sim-nautilus-account-1`（不能是 `sim-nautilus-1`）。调整 `GBRAIN_SIM_ACCOUNT_ID=sim-nautilus-account-1`（保留本地交易账户 `SIM_ACCOUNT_ID=sim-nautilus-1`）后，其 `scope_tag` 为 `gbrain-scope:v1:account_private:sim-nautilus-account-1`，与生产 `alpha-adaptive-account-1`（`...:1`）及 `shared_knowledge` 完全隔离，且无需改动 GBrain 源码。

---

## 二、6 项集中真实验收结果（脱敏）

| 序号 | 验收项 | 实测结果 | 结论 |
| :--- | :--- | :--- | :--- |
| **1** | **单元测全绿** | `docker compose run --rm --no-deps nautilus-sim python -m pytest -v tests/`：**11 passed, 0 failed**（`0.81s`），覆盖 `test_security_and_risk.py`、`test_backtest_and_catalog.py`、`test_gbrain_sink.py` | `PASS` |
| **2** | **容器健康** | `nautilus-redis` 与 `nautilus-sim` 均 `healthy`；`GET /health` 返回 `HTTP 200`，`nautilus_version: "2.0.0rc12"`，`ws_connected: true`，`feed_age_sec: 0.443s`（`< 5s`），`balance_usdt: "10000.00000000"`，`default_leverage: 5.0`，`max_leverage: 10.0`，`clickhouse.ok: true`（`26.8.23.6` / `alpha_market`），`gbrain.ok: true`（`0.60.802.0`），`live_credentials_present: false` | `PASS` |
| **3** | **安全与风控红线** | • `CF-Connecting-IP: 1.1.1.1` 调 `/health` -> `403 private_network_only`<br>• `X-Sim-Caller-Role: market_scout` 下单 -> `403 sim_write_denied`<br>• 无 `stop_price` 开仓 -> `400 stop_loss_required`<br>• `leverage: 12` 开仓 -> `400 risk_limit_exceeded` | `PASS` |
| **4** | **实时盘口下单 / 撤单 / 开平仓** | • 远端限价单 `acc-lim-4afb0fa0`（`24553.45`）挂单 `OPEN` 后 `DELETE` 成功 `CANCELED`<br>• 市价 `BUY 0.002 BTC`（默认 `5.0x` 杠杆，保证金 `19.64608000`，自动挂止损 `sl-tr-b9ce18517048` @ `48615.83`，实时浮亏与 MAE `0.0169%`）<br>• 平仓记录 `tr-b9ce18517048`：开 `49115.20` / 平 `49117.40`，滑点 `0.0000 bps`，手续费 `0.09823260`，毛盈亏 `0.00440000`，净盈亏 `-0.09383260`，MAE `0.0169%` / MFE `0.0045%`，归因 `cost_drag`，`gbrain_sync_status: "synced"`，`gbrain_fact_id: "64"` | `PASS` |
| **5** | **ClickHouse 真实同步与回测** | • `POST /sim/catalog/sync`（16 天）：耗时 `0.833s`，写入 **23,041** 根 1m `Bar`、**22,728** 条 `QuoteTick`、**23,041** 条对齐特征行<br>• `POST /sim/backtest`（`ema_cross_atr_stop`，`5.0x`，`10,000 USDT`）：耗时 `0.123s`，成交 **96** 笔，毛盈亏 `-2622.06`，手续费 `1200.34`，资金费 `-1.87`，估算滑点 `120.06`，净盈亏 `-3820.52`（`-38.21%`），Sharpe `-2.7379`，Omega `0.5583`，Ulcer `24.48`，VaR95 `-0.0178`，ES95 `-0.0182`，TailRatio `1.5936`，最大回撤 `39.79%`，胜率 `23.96%`，PF `0.5303`，止损率 `75.00%`，归因 `{direction_wrong: 43, stop_too_tight: 30, clean_win: 23}` | `PASS` |
| **6** | **GBrain 模拟域回流、隔离与清理** | • `sim-nautilus-account-1` `recall` 命中 **1** 条（`fact_id: 64`）<br>• `alpha-adaptive-account-1` 泄漏 **0** 条；`shared_knowledge` 泄漏 **0** 条<br>• 调用 `/internal/v1/memories/withdraw` 撤回测试记录成功（`expired: true`, `INTERNAL_FORGET_COMMITTED`）<br>• 执行 `python -m sim_service.ledger reset` 并重启 `nautilus-sim`，复核回到干净 `10,000.00000000 USDT`、0 持仓、0 挂单 | `PASS` |
