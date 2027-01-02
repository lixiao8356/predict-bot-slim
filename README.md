# Predict.fun 多周期折价低吸机器人

面向 Predict.fun BTC `Up or Down` 预测市场的本地自动交易机器人：在周期前半段用 **Maker 限价买单（`isPostOnly=True`）** 折价低吸，在持仓后按 **TP1 分批止盈 → TP2 全平 / 尾盘止损** 管理仓位，并带 **UTC 日内亏损熔断锁**。后端使用 Python `asyncio` + `aiohttp`，本地控制台使用 FastAPI + 单文件暗黑量化 Web UI。

> 默认 `DRY_RUN=true`：不读取私钥、不做真实签名、不发送真实订单。实盘涉及真实资金，请先在测试网/小额资金充分验证，并自行承担风险。

---

## 1. 功能总览

- **多周期市场发现**：`5m / 15m / 1h / 4h / 24h`，自动识别 BTC Up or Down 活跃轮次，提取 `market_id`、`conditionId`、YES/NO token、起止时间。
- **切换清理**：切换新周期或旧市场到期时，先撤销上一场未成交挂单；撤单失败则保留旧市场等待重试，不带着旧单切走。
- **折价 Maker 入场**：仅当 `elapsed_ratio <= entry_window_ratio`、卖一 `<= max_entry_price` 且卖一深度达标时挂买单；限价低于卖一且强制 `isPostOnly=True`。
- **分批止盈与尾盘止损**：`OPEN` 时买一 `>= tp1_price` 平 `tp1_ratio` 转 `TP1_DONE`；剩余仓位买一 `>= tp2_price` 全平转 `FLAT`；尾盘窗口内买一 `<= stop_price` 全平。
- **5m 专属止损窗**：`5m` 周期止损窗口强制为最后 **1.0 分钟**（`60s`，占周期 20%）；其他周期取 `stop_minutes_left` 且不超过周期长度。
- **UTC 日亏损熔断**：当日实现盈亏 `<= -max_daily_loss_usdt` 时原子锁存；引擎撤销 **所有市场** 挂单并禁止开仓，允许减仓离场，锁存至 UTC 次日自动解除。
- **双协议与安全鉴权**：LEGACY（`/v1`）与 PREDICT（`/v2`）两套 EIP-712 订单；实盘使用 `GET /v1/auth/message` → EIP-191 签名 → `POST /v1/auth` 换 JWT 并定时刷新。
- **网络韧性**：HTTP 429 / 5xx / 超时指数退避并尊重 `Retry-After`；401 强制刷新 JWT 后重放一次；4xx 明确拒绝不重试。
- **本地控制台**：暗黑量化终端风，三段式时间轴、实时保本胜率、盘口、持仓/订单/盈亏流水、操作日志流、统一启停按钮、策略参数热更新。
- **模拟盘**：无 API Key 的 `DRY_RUN` 使用明确标注的本地模拟行情（6 周期确定性场景），不冒充官方数据。

---

## 2. 目录结构

```text
predict/
├─ server.py              # FastAPI 服务、REST API、lifespan 装配
├─ engine.py              # 交易引擎：时间轴/入场/出场/熔断/快照/日志
├─ market_discovery.py    # 官方行情发现、盘口归一化、模拟行情、周期切换撤单
├─ broker.py              # PaperBroker（影子盘撮合） / LiveBroker（实盘对账）
├─ api_client.py          # aiohttp REST 客户端：重试退避、JWT 刷新、v1/v2 下单撤单
├─ auth_signer.py         # EIP-191 登录、EIP-712（LEGACY/PREDICT）签名与请求构造
├─ state_store.py         # SQLite：positions / orders / daily_stats
├─ config.py              # Settings（.env）与 StrategyConfig / ConfigManager 热更新
├─ models.py              # 数据模型（Market / OrderBook / OrderRequest / Position 等）
├─ selftest.py            # 自检脚本（临时目录、强制 DRY_RUN、网络只读探测）
├─ requirements.txt
├─ .env.example           # 环境变量模板（复制为 .env 使用）
├─ .gitignore
├─ runtime_config.json    # 策略参数（默认值，可由控制台热更新）
├─ pytest.ini
├─ static/
│  └─ index.html          # 单文件暗黑控制台（无外部 CDN）
└─ tests/                 # pytest 自动化测试
   ├─ test_config.py
   ├─ test_state_store.py
   ├─ test_signer.py
   ├─ test_api_client.py
   ├─ test_market_discovery.py
   ├─ test_engine.py
   └─ test_server.py
```

---

## 3. 快速开始

环境要求：Python 3.11+（开发与验证环境为 Python 3.14.3），Node 仅用于前端脚本语法检查，不是运行依赖。

```powershell
# 1) 安装依赖（建议使用虚拟环境）
python -m pip install -r requirements.txt

# 2) 准备环境变量（默认 DRY_RUN=true，无 Key 自动使用本地模拟行情）
Copy-Item .env.example .env
#    编辑 .env 填写 PREDICT_API_KEY / PREDICT_PRIVATE_KEY 等（.env 已被 .gitignore 忽略）

# 3) 启动服务
python server.py
```

打开 <http://127.0.0.1:8000>：

- 首次启动会在项目根目录自动生成 `runtime_config.json`（若不存在）与 SQLite `predict_bot.db`（三张表）。
- 默认 `AUTO_START=false`：先展示模拟/官方只读行情与时间轴，点击控制台 **「启动自动交易」** 后才开始下模拟单。
- 也可以直接用 uvicorn 启动：`python -m uvicorn server:app --host 127.0.0.1 --port 8000`。

> 控制台与本地 API **没有登录鉴权**，默认只绑定 `127.0.0.1`。不要将端口暴露到公网或不可信网络。

---

## 4. 配置说明

### 4.1 环境变量（`.env`）

密钥仅从 `.env` / 环境变量读取，代码中没有任何硬编码密钥。

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PREDICT_API_KEY` | 空 | 官方 API Key；无 Key 的 `DRY_RUN` 自动使用本地模拟行情 |
| `PREDICT_PRIVATE_KEY` | 空 | 钱包私钥，仅 `DRY_RUN=false` 时读取；`DRY_RUN=true` 绝不读取/签名 |
| `PREDICT_WALLET_ADDRESS` | 空 | 可选钱包地址；实盘模式下必须与私钥推导地址一致，否则拒绝启动 |
| `PREDICT_CHAIN_ID` | `56` | `56`=BNB Mainnet，`97`=BNB Testnet |
| `PREDICT_API_BASE` | `https://api.predict.fun` | REST 基址 |
| `PREDICT_WS_BASE` | `wss://ws.predict.fun/ws` | WebSocket 基址（当前版本行情轮询 REST，WS 仅用于连通性自检） |
| `DRY_RUN` | `true` | `true`=影子盘（本地模拟撮合）；`false`=实盘真实签名发单 |
| `AUTO_START` | `false` | 启动后是否自动开启交易；`false` 等待控制台按钮 |
| `ALLOW_SYNTHETIC_FALLBACK` | `true` | `DRY_RUN` 下官方接口失败且无未过期旧 live 市场时是否回退模拟行情；实盘模式永远不回退 |
| `HOST` / `PORT` | `127.0.0.1` / `8000` | 本地服务地址 |
| `LOG_LEVEL` | `INFO` | 日志级别 |
| `PREDICT_DB_PATH` | `predict_bot.db` | SQLite 文件路径 |
| `RUNTIME_CONFIG_PATH` | `runtime_config.json` | 热更新策略配置文件 |
| `REQUEST_TIMEOUT` | `10` | 单次 HTTP 请求超时（秒） |
| `MAX_RETRIES` | `4` | 429/5xx/超时/网络异常最大重试次数 |
| `RETRY_BASE_DELAY` / `RETRY_MAX_DELAY` | `0.5` / `8` | 指数退避起始/上限（秒），优先遵守 `Retry-After` |
| `POLL_INTERVAL` | `1.0` | 引擎轮询间隔（秒） |
| `DISCOVERY_INTERVAL` | `5.0` | 市场发现刷新间隔（秒） |
| `HTTP_MAX_PAGES` | `8` | 旧版市场列表分页上限 |
| `STRATEGY_*` | 见下表 | 策略默认值（会被 `runtime_config.json` 覆盖） |

### 4.2 策略参数与优先级

优先级：**`runtime_config.json` > `.env` 的 `STRATEGY_*` > 代码默认值**。

- `runtime_config.json` 支持**部分字段**：只写需要的字段，其余字段沿用 `.env` / 默认值。
- `ConfigManager` 每次 `get()` 会比对磁盘原文实现外部编辑热加载；非法 JSON / 非法关系保留上一份有效配置并记录错误。
- 控制台 `POST /api/config` 只提交变化字段，校验通过后原子写入 `runtime_config.json` 并立即生效。

| 字段 | 默认值 | 约束 / 说明 |
| --- | --- | --- |
| `timeframe` | `5m` | `5m / 15m / 1h / 4h / 24h` |
| `entry_window_ratio` | `0.50` | `0.10 ~ 0.50`；`<=` 该比例才允许建仓，后半期硬禁止开仓 |
| `max_entry_price` | `0.32` | `0.10 ~ 0.45`；允许挂单的卖一折价上限 |
| `min_depth_usdt` | `10.0` | 卖一价 × 卖一数量必须达到的最小深度（USDT） |
| `order_usdt` | `5.0` | 单次入场预算（USDT），用于计算份数 |
| `tp1_price` | `0.45` | 买一 `>=` 时平 `tp1_ratio`，必须 `< tp2_price` |
| `tp1_ratio` | `0.50` | 兼容保留字段（分批止盈已移除） |
| `tp2_price` | `0.60` | 买一 `>=` 时全平剩余仓位 |
| `stop_price` | `0.20` | 尾盘买一 `<=` 时全平，必须 `< tp1_price` |
| `stop_minutes_left` | `10.0` | `0.5 ~ 1440` 分钟；`5m` 周期实际固定为 `1.0` 分钟 |
| `max_daily_loss_usdt` | `20.0` | `>= 0.1`；UTC 当日实现亏损达到该值即熔断锁存 |

> `5m` 周期的 `stop_minutes_left` 原始输入仍会保存，但生效止损窗始终是 `1.0` 分钟；`15m` 默认 `10` 分钟会与建仓窗后半段（33.3%~50%）重叠，控制台时间轴会明确标出「建仓/止损重叠区」。`1h` 及以上默认不会重叠。

---

## 5. 策略硬规则

### 5.1 时间轴与入场

一个周期的三个阶段（按周期比例）：

1. **允许建仓区**：`0 ~ entry_window_ratio`（最多到 50%），可挂折价 Maker 买单。
2. **持仓管理区**：`entry_window_ratio ~ (1 - stop_window / duration)`，禁止开仓，仅管理持仓。
3. **尾盘止损区**：最后 `effective_stop_seconds`，禁止开仓，仅管理持仓与止损。
4. 当止损窗起点早于建仓窗终点时为 **重叠区**（`segments[].key = "entry+stop"`）。

入场必须同时满足：

- `elapsed_ratio <= entry_window_ratio`（恰好等于 50% 仍允许，超过一个 tick 的极小步长即禁止；未成交入场单会被撤销）。
- 方向（YES / NO）的卖一价 `<= max_entry_price` 且卖一价 × 卖一数量 `>= min_depth_usdt`。
- YES / NO 两侧都检查，选择卖一更便宜且满足深度的一侧（同价优先 YES）。
- 限价计算：

  ```text
  tick  = 10^(-decimal_precision)                # 通常 0.01
  limit = min(ask - tick, max_entry_price, best_bid + tick)
  qty   = floor(order_usdt / limit, 0.01 份)     # 向下取整到 0.01 份
  ```

- 入场委托固定 `isPostOnly=True`（引擎与签名器双重强制，非 PostOnly 直接拒绝）。
- **Maker 成交语义**：影子盘中，后续某 tick 卖一 `<= limit` 时按挂单价整单成交；不会主动吃单。
- 若挂单未成交前时间越过 `entry_window_ratio`、已有持仓、市场到期或 `limit >` 最新上限，挂单自动撤销；撤销失败下一 tick 重试。

### 5.2 出场规则

出场卖单为主动限价单 `isPostOnly=False`，价格取当前买一价（按 `decimal_precision` 向下取整）。每个 tick 最多触发一次出场动作：

- `OPEN` 状态：
  - 买一 `>= tp1_price` → 平掉 `floor(total_qty × tp1_ratio, 0.01)` 份，状态转 `TP1_DONE`；
  - 否则若处于尾盘止损窗内且买一 `<= stop_price` → 全平 `remaining_qty`，状态转 `FLAT`。
- `TP1_DONE` 状态：
  - 处于尾盘止损窗内且买一 `<= stop_price` → 止损全平，状态转 `FLAT`；
  - 否则买一 `>= tp2_price` → 全平 `remaining_qty`，状态转 `FLAT`。
- 若买一一次性跳到 `>= tp2_price`（例如 0.62）：本 tick 只执行 TP1，下一 tick 才执行 TP2（不会在同一 tick 既 TP1 又 TP2）。
- 实盘出场挂单由 `LiveBroker` 逐 tick 查单对账；若挂单仍在且目标/价格变化，撤单后下一 tick 按最新买一重新报价。

状态机：`FLAT → OPEN → TP1_DONE → FLAT`。

### 5.3 日内亏损熔断

- 记账时（`apply_fill`）若新日盈亏 `<= -max_daily_loss_usdt`，在同一 SQLite 事务中把 `daily_stats.circuit_breaker` 置 1。
- 引擎每 tick 检查：熔断生效后立即 `cancel_all_open` 撤销 **所有市场** 未成交挂单（撤单失败或异常下一 tick 重试，直到确认）；禁止新开仓；允许对已有持仓执行 TP1/TP2/止损减仓。
- 锁存期内即使后续盈利使日盈亏转正，也不会解除；到下一个 UTC 日期自动使用新统计行并解除锁存，日志记录「进入新 UTC 交易日」。
- 手动停止（ `POST /api/toggle` / `set_running(False)` ）会撤销全部未成交挂单并停止发送新单；服务关闭 `shutdown` 同样清理未成交挂单。

---

## 6. 数据源与模拟盘

### 6.1 官方行情（配置了可用 API Key 或实盘模式）

1. 优先请求周期系列轮次：
   `GET /v1/series/{slug}/rounds?first=10`
   - slug 映射：`5m → btc-updown-5m`、`15m → btc-updown-15m`、`1h → btc-updown-1h / btc-updown-60m`、`4h → btc-updown-4h`、`24h → btc-updown-24h / btc-updown-1d`。
   - 从轮次的 `startsAt / endsAt / protocol / markets[]` 提取市场字段，选择当前活跃（`start <= now < end`、开放交易、BTC Up or Down）的市场。
2. 系列接口无活跃候选或失败时回退：
   `GET /v1/markets?status=OPEN&first=100` 分页筛选 + `GET /v1/categories/{slug}` 获取起止时间等（类别缓存 300 秒）。
3. 官方盘口 REST 只返回 YES 轴，自动归一化：
   - YES：`ask = asks[0]`、`bid = bids[0]`；
   - NO：`ask = 1 - YES bid`、`bid = 1 - YES ask`，数量不变，按 `decimal_precision` 取整。
4. 盘口来源标记 `source="live"`，前端显示「Predict 官方只读行情」。

官方接口失败时：

- 若当前是 `DRY_RUN` 且有 API Key：旧 live 市场未过期则保留旧市场继续重试，**绝不混用模拟盘口**；只有旧市场已过期或不存在且 `ALLOW_SYNTHETIC_FALLBACK=true` 时才回退模拟行情，并在状态与日志中标注 `fallback_reason` / `feed_error`。
- 若 `DRY_RUN=false`（实盘）：**不回退模拟行情**；旧市场到期时先撤单清理再等待下一次发现。

### 6.2 本地模拟行情（无 Key 的 `DRY_RUN`）

以首次需要模拟行情的时刻为 `origin`，每个周期轮换 6 个确定性场景（`protocol="PREDICT"`、数字 token ID、`source="synthetic"`、`market_id = SYN-{tf}-{int(origin)}-{cycle}`）：

| cycle % 6 | 场景 | 入场价 / 过程 | 结果 |
| --- | --- | --- | --- |
| 0 | YES 胜 | 卖一 0.30 → Maker 0.27 成交（卖一 0.26）；买一 0.45 → TP1；0.60 → TP2 | `+4.7208 USDT` |
| 1 | NO 亏 | NO 侧折价入场 0.27；尾盘买一 0.15 | 止损 `-2.2212 USDT` |
| 2 | 无入场 · 横盘 | 卖一 0.52 > 上限 0.32 | 0 笔成交 |
| 3 | YES 亏 | YES 侧折价入场 0.27；尾盘买一 0.15 | 止损 `-2.2212 USDT` |
| 4 | NO 胜 | 同 cycle 0（NO 侧） | `+4.7208 USDT` |
| 5 | 无入场 · 横盘 | 卖一 0.52 > 上限 0.32 | 0 笔成交 |

盘口：方向侧 `ask = fair + 0.02`、`bid = fair - 0.02`，三档数量 `150 / 220 / 300` 份。6 周期合计 10 笔订单、4 笔完整交易、净盈亏约 `+4.9992 USDT`。

---

## 7. 实盘、签名与协议

### 7.1 DRY_RUN 与实盘边界

| 项目 | `DRY_RUN=true`（默认） | `DRY_RUN=false` |
| --- | --- | --- |
| 私钥读取 | **绝不读取**（即使 `.env` 写了无效值） | 启动时必须提供有效 `PREDICT_PRIVATE_KEY` |
| EIP-712 / EIP-191 签名 | 不签名；订单带占位签名 `0x00…00`，`simulated=True` | 真实签名 |
| 认证接口 `/v1/auth/*` | 不调用 | 登录换 JWT 并后台定时刷新 |
| 下单 / 撤单接口 | 不调用；本地 `PaperBroker` 撮合 | 调用官方 `/v1` 或 `/v2` 下单/撤单 |
| 行情 | 有 Key 用官方只读；无 Key 用本地模拟行情 | 官方行情，不回退模拟 |
| 钱包地址校验 | 仅作为展示名，非法时回退占位地址 | `PREDICT_WALLET_ADDRESS` 若填写必须与私钥推导地址一致 |
| 启动要求 | 无 | 可用 API Key + 可用私钥，缺一启动失败 |

`paper` 影子盘下，入场 Maker 单不会立即成交；只有后续盘口卖一 `<=` 挂单限价才按挂单价整单成交。出场主动卖单立即按当前买一模拟成交。所有订单/成交同样写入 SQLite，便于完整验证状态机。

### 7.2 签名与鉴权

- **登录**：`GET /v1/auth/message` 获取待签消息 → `eth_account` EIP-191 `personal_sign` → `POST /v1/auth` 提交 `{signer, message, signature}` 换取 JWT；`AuthSigner` 读取 JWT `exp` 并在到期前自动刷新（后台循环 + 401 强制刷新）。
- **LEGACY EIP-712**：domain `predict.fun CTF Exchange` / version `1`，`POST /v1/orders`，请求体 `{data: {order, pricePerShare, strategy: "LIMIT", isPostOnly, selfTradePrevention: "CANCEL_MAKER"}}`；撤单 `/v1/orders/remove`、`/v1/orders/remove-by-hash`（请求体均用 `data` 包装）。
- **PREDICT EIP-712**：domain `predict.fun Exchange` / version `1`，`POST /v2/orders`，请求体 `{order, price, timeInForce: "GTD", isPostOnly, selfTradePrevention: "CANCEL_MAKER"}`；order 含 `builder`、`signature`、`hash` 等字段；撤单 `/v2/orders/remove`、`/v2/orders/remove-by-hash`（顶层 `ids` / `hashes`）。
- **链与合约**：`PREDICT_CHAIN_ID` 支持 `56`（BNB Mainnet）与 `97`（BNB Testnet）；LEGACY 按 `negRisk / yieldBearing` 区分 4 个 CTF Exchange 合约，PREDICT 使用对应链的 Exchange 合约。
- **精度**：价格按 `decimal_precision` 向下取整，份数向下取整到 `0.01`；整数金额以 18 位小数换算（`price_wei`、`shares_wei`）。
- **入场保护**：`isPostOnly=True` 同时由引擎和签名器强制；任何路径尝试以非 PostOnly 提交入场单都会被拒绝。

EIP-712 实现已通过官方文档向量验证（`tests/test_signer.py` 与 `selftest.py`）：

- LEGACY type hash `0xa852566c…f9767c`、domain separator `0x61e5a410…3bac8b`、完整订单 hash `0xe6a0edf2…5ee4fd34`。
- PREDICT type hash `0x9ab1ba8d…a7a531`、struct hash `0x77e55d84…15330473`。

### 7.3 订单生命周期与网络错误

- **下单前落库**：实盘先写 `PENDING` 本地订单，再提交交易所；4xx 明确拒绝转 `REJECTED`；5xx / 网络超时保留 `PENDING`，下一 tick 按同一 `orderHash` 查单对账，**不自动重发新单**，避免重启或丢包导致重复下单。
- **重试策略**：HTTP `429 / 500 / 502 / 503 / 504`、网络异常、超时指数退避重试；`Retry-After` 支持秒数与 HTTP-date；4xx（除 401）不重试。
- **401**：强制刷新一次 JWT 并重放一次；再次 401 直接报错，不无限循环。
- **全量撤单**：`cancel_all_open` 同时扫描 LEGACY 与 PREDICT 两个协议的未成交挂单；单个协议失败仍会继续清理另一个协议，最后抛出 `cancel_all_incomplete` 供上层重试/告警。
- **成交记账**：`state_store.apply_fill` 目前只支持整单成交（`fill_qty == order.qty`），所有仓位/订单/日统计更新在单个 `BEGIN IMMEDIATE` 事务内完成；实盘部分成交会保持挂单，不会提前记账。
- **实盘对账**：`LiveBroker.process_tick` 逐笔查询本地未成交订单的交易所状态，`FILLED` 记账、`CANCELLED/EXPIRED/INVALIDATED` 同步本地状态。

> **验证边界（重要）**：本仓库在无真实主网 API Key / 私钥的环境下开发与验证。已实际验证：EIP-712 官方向量、EIP-191 登录消息签名与地址恢复（使用公开 Hardhat 测试私钥）、本地模拟撮合、本地 aiohttp 模拟交易所的协议路径、真实 uvicorn 随机端口 REST 冒烟，以及主网无 Key 401 门禁 / Testnet 公共只读接口 / WS 握手可达性。**尚未使用真实主网凭据完成真实下单、撤单、JWT 登录与资金结算验证**；切换实盘前请在测试网（`PREDICT_CHAIN_ID=97`、`DRY_RUN=false`）或极小资金下逐项核对官方最新接口字段与合约地址。

---

## 8. SQLite 数据表

数据库文件默认 `predict_bot.db`（已在 `.gitignore` 中忽略 `*.db*`）。

| 表 | 关键列 | 说明 |
| --- | --- | --- |
| `positions` | `market_id`(PK), `market_title`, `timeframe`, `outcome`, `state`, `entry_price`, `total_qty`, `remaining_qty`, `realized_pnl`, `end_ts`, `opened_at`, `updated_at` | `state` 受 `CHECK` 约束只能为 `FLAT / OPEN / TP1_DONE` |
| `orders` | `local_order_id`(PK), `exchange_order_hash`, `exchange_order_id`, `market_id`, `side`, `outcome`, `purpose`, `price`, `qty`, `status`, `is_post_only`, `protocol`, `dry_run`, `filled_qty`, `avg_fill_price`, `realized_pnl`, `created_at`, `updated_at`, `raw_json` | 本地订单 ID 与 `orderHash` 持久化，重启后防重复发单；`status` 含 `PENDING / OPEN / FILLED / CANCELLED / REJECTED / EXPIRED / INVALIDATED` |
| `daily_stats` | `trade_date`(PK, UTC `YYYY-MM-DD`), `realized_pnl`, `trades`, `circuit_breaker`, `updated_at` | 按 UTC 日期累计已实现盈亏/成交笔数/熔断锁存 |

- 同一市场已有持仓时拒绝第二笔 BUY 成交；重复 `apply_fill` 同一订单被拒绝；成交数量不等于订单数量被拒绝；卖出超过剩余持仓、方向不一致、TP2/STOP 未全平都会被拒绝并回滚事务。
- `orders` 中同一 `local_order_id` 主键唯一，重启后已有未成交入场单会被引擎重新读取并继续管理，不会重复发新单。

---

## 9. Web 控制台与 REST API

### 9.1 控制台

`static/index.html` 单文件实现（无外部 CDN、无前端构建步骤），每秒防重叠轮询 `GET /api/status`，包含：

- 顶栏：模式徽标（`DRY_RUN` / `LIVE`）、数据源徽标（模拟行情 / 官方只读）、UTC 时钟、**统一启停按钮**（`启动自动交易` / `停止自动交易`）。
- 市场卡与三段式时间轴：建仓区 / 持仓管理区 / 尾盘止损区；15m 等重叠周期显示「建仓/止损重叠区」；实时进度标记、倒计时、阶段标签与最后决策原因。
- 实时盘口与保本胜率：YES/NO 买一卖一、深度（USDT）、保本胜率≈买入价（未计手续费）、折价空间、是否满足价格/深度条件；高亮更便宜方向；展示当前持仓成本、TP1/TP2/止损价与相对入场价的盈亏百分比。
- 指标条：当日已实现盈亏、成交笔数、日亏损缓冲/熔断进度、当前持仓。
- 持仓与止盈阶梯、订单/挂单表、已实现盈亏流水（含建仓/TP1/TP2/尾盘止损标签）。
- 策略参数热更新表单：脏字段标记，仅提交发生变化的字段；后端校验失败展示 422 `detail`；实盘启动前有 `confirm()` 二次确认。
- 操作日志流：UTC 时间倒序展示，所有动态文本经 `esc()` 转义。
- 安全头中间件：`X-Content-Type-Options: nosniff`、`X-Frame-Options: DENY`、`Referrer-Policy: no-referrer`、CSP（`default-src 'self'` 等）。

### 9.2 REST API

| 方法与路径 | 说明 |
| --- | --- |
| `GET /` | 控制台页面（`Cache-Control: no-store`） |
| `GET /api/status` | 完整快照：`market / timeline / orderbook / breakeven / position / positions / orders / pnl_log / daily / daily_history / breaker / auth / logs / stats` 等 |
| `POST /api/config` | 热更新策略参数；所有字段可选，未知字段 / 空 patch / 非法值返回 422 并保留原配置 |
| `POST /api/toggle` | 单一启停：`{"running": true/false}` 显式；`{"running": null}`、`{}` 或缺省 Body 表示反转；停止时撤销全部未成交挂单 |
| `POST /api/history_cleanup` | 安全清理历史结算生命周期记录：默认 `dry_run=true` 只预览；`dry_run=false` 必须 `confirm=true`；支持 `source=LIVE/SIM/ALL`、`keep_days` 与时间范围；变更前强制备份，备份失败中止；清理后重置 STAIR 第 1 档 |
| `POST /api/history_pnl/reset` | 重置历史盈亏显示基线（`client_request_id` 幂等、`confirm=true`，变更前强制备份）；可带 `cleanup=true` 附带安全清理；不影响今日盈亏；重置 STAIR 第 1 档 |
| `GET /api/health` | `{"ok": true, "running": bool, "dry_run": bool}` |
| `GET /api/docs` | FastAPI Swagger 文档 |
| `GET /api/openapi.json` | OpenAPI 描述 |

示例：

```powershell
# 查看状态
curl.exe http://127.0.0.1:8000/api/status

# 热更新参数（只提交需要改的字段）
curl.exe -X POST http://127.0.0.1:8000/api/config -H "Content-Type: application/json" -d "{\"max_entry_price\":0.30,\"tp1_price\":0.46}"

# 启动 / 停止（反转）
curl.exe -X POST http://127.0.0.1:8000/api/toggle -H "Content-Type: application/json" -d "{}"
curl.exe -X POST http://127.0.0.1:8000/api/toggle -H "Content-Type: application/json" -d "{\"running\":false}"
```

`/api/status` 关键字段：

- `timeline`：`valid / start_ts / end_ts / duration_seconds / elapsed_seconds / remaining_seconds / elapsed_ratio / progress_ratio / entry_end_ratio / stop_start_ratio / stop_zone_seconds / stop_zone_minutes / overlap / in_entry_window / in_stop_window / phase / phase_label / zones / segments[] / stop_is_scaled_for_5m`。
- `segments[].key ∈ entry / manage / stop / entry+stop`。
- `breakeven.yes / breakeven.no`：`ask / bid / ask_size / bid_size / depth_usdt / breakeven_pct / discount_pct / meets_price / meets_depth / eligible`；`position` 为当前持仓的入场/TP/止损与百分比。
- `breaker`：`{active, latched, trade_date, handled, max_daily_loss_usdt, realized_pnl}`；`daily` 额外含 `loss_used_usdt / loss_used_pct / buffer_usdt`。

### 9.3 历史清理 / 重置（安全约束）

1. **默认安全行为**
   - `POST /api/history_cleanup` 缺省 `dry_run=true`：只返回匹配计划（`matched / would_prune / matched_market_ids`），不写库、不建备份、不改 STAIR。
   - `dry_run=false` 必须显式 `confirm=true`；否则返回 `400`。
   - `source` 仅允许 `LIVE / SIM / ALL`；`keep_days` 必须为非负数；可用 `start_ts/end_ts`（别名 `from_ts/to_ts/after_ts/before_ts`）限定时间范围。
2. **强制备份与失败中止**
   - `reset_history_pnl` 与正式 `cleanup_history_data` 在 ANY 写操作前生成时间戳 ZIP 备份（默认 `<db_dir>/backups/aux-backup-YYYYMMDD-HHMMSS.zip`），包含一致的 aux SQLite 快照（`*.aux.db`）与 sidecar meta。
   - 备份失败直接返回 `backup_failed` / 抛出 `RuntimeError`，不删除任何记录、不重置任何状态。
3. **清理范围与保留项**
   - 只删除 `settlement_positions`（aux 库）中匹配来源、匹配时间且早于 `keep_days` 的 `SETTLED / MANUAL_CLOSED / CLOSED` 或 `EXPIRED_UNRESOLVED` 展示行。
   - 始终保留：活跃持仓（`OPEN` 等）、未成交挂单、`orders`、结算账本、`daily_stats`、`state_store.py` 三表、历史盈亏/分来源重置基线、`.env` 与数据库结构；不修改 `state_store.py`。
   - 清理完成后将 `stair_state` 重置为 `level=1, index=0, multiplier=ladder[0]`（清空 `last_market_id / last_settlement_key`，`last_pnl=0`）。
   - 清理**不改变今日盈亏**，也**不改变历史盈亏重置基线**；返回体 `impact` 会明确给出前后对比。
4. **历史盈亏重置**
   - 只更新历史累计盈亏显示基线（`baseline_cumulative_pnl` 与分来源基线），不删除订单/成交/结算账本/日统计；今日 LIVE/SIM 盈亏保持不变。
   - 重置后同样执行 STAIR 第 1 档复位；`client_request_id` 相同视为幂等重放，不重复备份或修改。
5. **操作示例**

```powershell
# dry-run 预览（默认，不修改数据）
curl.exe -X POST http://127.0.0.1:8000/api/history_cleanup -H "Content-Type: application/json" -d "{\"source\":\"LIVE\",\"keep_days\":7}"

# 正式清理（必须 confirm=true；执行前自动备份）
curl.exe -X POST http://127.0.0.1:8000/api/history_cleanup -H "Content-Type: application/json" -d "{\"dry_run\":false,\"confirm\":true,\"source\":\"SIM\",\"keep_days\":7}"

# 重置历史盈亏基线（幂等；自动备份并重置 STAIR；可附带清理）
curl.exe -X POST http://127.0.0.1:8000/api/history_pnl/reset -H "Content-Type: application/json" -d "{\"confirm\":true,\"client_request_id\":\"manual-001\",\"cleanup\":true,\"source\":\"ALL\",\"keep_days\":7}"
```

### 9.4 控制台 5 个核心字段数据来源

| 界面字段 | 数据来源（`/api/status`） | 展示规则 |
| --- | --- | --- |
| 当前投入（USDT） | 活跃仓位 `positions[]` 中未结算/未终态的 `remaining_qty × avg_price`（或 `cost_usdt`）；分来源另由 `live/sim_settlement_positions[]` 活跃项核对 | 无活跃持仓严格显示 `0.0000 USDT`，已结算历史不计入 |
| 开仓价格 | 活跃仓位 `avg_price / entry_price` | 4 位价格格式，无持仓显示 `--` |
| 方向（买涨/买跌） | 活跃仓位 `outcome ∈ YES / NO` | `YES → 买涨 YES`，`NO → 买跌 NO` |
| 当期最终盈亏 | 已结算仓位的 `net_pnl`（含 settlement 视图 `net_pnl`） | 未结算/待结算固定显示 `持仓中` 或 `持仓中（待结算）`，绝不以 0 冒充最终盈亏 |
| 今日 LIVE / SIM 盈亏 | `live_today_realized_pnl` / `sim_today_realized_pnl`（后端按 `record_source` 严格分桶） | 分来源独立展示，互不串源 |

---

## 10. 测试与自检

```powershell
# 全部 pytest（配置、持久化、签名向量、API 客户端、市场发现、引擎、服务）
python -m pytest -q

# 自检（本地功能 + 只读网络探测，强制 DRY_RUN=true、使用临时目录、不读取 .env/私钥）
python selftest.py

# 离线环境或 CI：跳过网络探测
python selftest.py --skip-network
```

当前自动化测试覆盖（`tests/`）：

- `test_config.py`：`.env.example` 必填项、默认值与全部边界校验、5m/15m/1h/4h/24h 止损窗、`runtime > env > default` 部分字段覆盖、非法配置保留上一份有效配置并可恢复、原子更新/持久化/非法 patch、`.gitignore` 规则。
- `test_state_store.py`：三表与列/CHECK、`FLAT→OPEN→TP1_DONE→FLAT` 记账、TP1/TP2 数值、重复 BUY/重复 apply/部分成交/非法价格/超卖回滚、重启持久化防重复、熔断锁存及 UTC 次日解除。
- `test_signer.py`：LEGACY/PREDICT 官方 EIP-712 向量（type hash / domain separator / struct hash / 完整 hash）、DRY_RUN 不读私钥且不调网络、两协议订单体与 `isPostOnly`、非 PostOnly 入场拒绝、live 私钥地址恢复、可选钱包地址一致性校验、JWT 缓存/刷新/错误不泄密。
- `test_api_client.py`：本地 aiohttp 服务器验证 429/503 重试与 `Retry-After`、超时重试/耗尽、4xx 不重试、非法 JSON、401 刷新 JWT 后重放一次、两协议下单/撤单/查单路径与请求体、撤单分块、分页查询、`cancel_all_open` 单协议失败仍清另一协议并抛 `cancel_all_incomplete`。
- `test_market_discovery.py`：时间戳/周期识别、YES 轴与 NO 互补盘口、synthetic 6 场景、series 活跃轮次选择、旧版市场与类别缓存回退、无 Key 模拟盘、DRY_RUN 回退/保留未过期 live、旧市场到期先撤单、切换前撤旧挂单且撤单失败不切换。
- `test_engine.py`：ratio 恰好 0.5 可开仓与超过后撤单禁止、价格上限与深度过滤（含两侧深度不足）、Maker 限价/份数/PostOnly、TP1→TP2 每 tick 只做一步（一次性跳到 0.62）、阈值恰好相等、5m 止损窗仅最后 60 秒生效与止损价条件、TP1_DONE 后尾盘止损、熔断撤所有市场挂单/禁止开仓/锁存至 UTC 次日及允许减仓、热更新限价撤旧单、启停与关闭撤单、15m 重叠时间轴、固定时钟 6 周期模拟集成。
- `test_server.py`：真实 FastAPI TestClient 生命周期验证 `/`、`/api/status`、`/api/config` 合法热更新与非法 422 保留原值、重启持久化、`/api/toggle` 启停/反转/撤单/422 校验、安全头、建表与 runtime 文件生成、实盘缺少 Key/私钥/钱包地址不一致时启动失败且不泄露私钥。

`selftest.py` 输出 `[PASS]/[WARN]/[FAIL]` 逐项结果与汇总：

- 本地检查（静态文件、配置/SQLite、EIP-712、DRY_RUN 签名器、固定时钟 6 周期仿真、真实 uvicorn 随机端口 REST 冒烟）失败记为 `FAIL`。
- 只读网络探测（主网无 Key 401 门禁、Testnet `GET https://api-testnet.predict.fun/v1/markets?status=OPEN&first=100`、主网 WS 握手）异常/超时只记 `WARN`，不会让本地自检失败。
- 退出码：`0` 表示无 `FAIL`（允许 `WARN`），`1` 表示存在 `FAIL`。自检始终使用临时目录并在结束时清理，不读写真实 `predict_bot.db` / 根目录 `runtime_config.json`。

开发环境最近一次实测结果：

- `python -m pytest -q`：全部通过（本地测试，无真实网络密钥依赖）。
- `python selftest.py`：本地 6 项 + 只读网络 3 项全部 `PASS`（主网无 Key 返回 `401`；Testnet 公共接口返回 `200` 且 `data` 含 100 个市场；WS 握手成功）。

---

## 11. 风险、限制与安全注意事项

1. **预测市场风险**：二元预测市场价格可能在周期内快速归零或翻倍；本策略以折价买入换取胜率赔率，但没有任何收益保证。`DRY_RUN` 的模拟结果不代表实盘成交、滑点、手续费与流动性。
2. **私钥与 API Key**：仅放在 `.env` 或进程环境变量，不要提交到版本库、不要粘贴到聊天/日志。`.env` 与 `*.db*` 已在 `.gitignore` 忽略；`runtime_config.json` 只保存策略参数，不应放入密钥。
3. **实盘门槛**：`DRY_RUN=false` 必须同时具备可用 API Key 与有效私钥；`PREDICT_WALLET_ADDRESS` 可选，但一旦填写必须与私钥推导地址一致。建议先在 Testnet（`PREDICT_CHAIN_ID=97`）核对合约地址与接口行为。
4. **默认本地无鉴权**：REST API 可热更新参数与启停交易，默认绑定 `127.0.0.1`；如需远程访问请自行加反向代理鉴权与 TLS。
5. **整单成交简化**：当前 `state_store.apply_fill` 只处理整单成交；实盘出现部分成交时订单保持挂单，不会重复发新单，但仓位要等交易所回报 `FILLED` 后按订单数量记账（按挂单价记账）。上实盘前应结合真实交易所成交明细评估是否需要扩展部分成交记账。
6. **行情轮询而非 WS 推送**：当前版本使用 REST 轮询盘口与订单；`PREDICT_WS_BASE` 仅用于连通性探测，高频行情下可考虑后续接入 WS。
7. **单进程本地部署**：SQLite + 单进程 uvicorn 面向个人本地使用；不要同时启动多个进程共用同一个数据库文件，避免重复策略循环。
8. **5m 强制 1 分钟止损窗**：修改 `STRATEGY_STOP_MINUTES_LEFT` 不会改变 5m 的实际止损窗（始终最后 60 秒）；这是硬规则，前端与 `config.public_dict()` 会显示 `stop_is_scaled_for_5m=true`。
9. **官方接口字段可能变化**：主网、Testnet 路径与订单字段以 Predict.fun 官方最新文档为准；自检中的网络探测只验证可达性与无 Key 门禁，不替代实盘联调。
