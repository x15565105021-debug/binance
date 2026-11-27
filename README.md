# 熬鹰资本 Binance 操作记录提醒

监控多个 Binance 合约跟单组合的公开操作记录，默认包含熬鹰资本。只汇总 `BTCUSDT` 和 `ETHUSDT` 新增成交，按交易员推送到飞书，显示方向、成交均价、成交量和北京时间。默认每个组合成功查询后等待 15 秒，开启自动发现时默认等待 60 秒，以降低扩大监控范围后的接口请求频率。

## 从 Binance 跟单广场自动选组合

来源为 [Binance 官方跟单广场](https://www.binance.com/zh-CN/copy-trading) 的公开榜单接口。自动模式按 7 日 ROI 榜单返回顺序最多检查前 100 个组合，补充最多 25 个近 7 日有可读 BTC/ETH 成交的组合。每 15 分钟刷新候选，固定配置的组合继续监控。接口连通性和响应格式需要用探测模式验证。

```bash
python3 monitor.py --probe --discover
python3 monitor.py --discover
```

可以用 `--discover 50 --scan-limit 200` 扩大到扫描前 200 名、最多跟踪 50 个榜单组合，也可与 `--trader` 同时使用。到了目标数量会结束本轮扫描。扩大范围增加样本覆盖，方向和价格仍取决于公开记录。榜单昵称和组合 ID 用于标识来源，榜单排名无法证明交易员属于某家机构。

## 添加监控对象

用 `--trader` 添加一个公开跟单主页链接或组合 ID，可重复指定。名称由你设置，示例中的 ID 需要替换成目标组合的真实 ID。

```bash
python3 monitor.py --probe --trader '巨鲸A=你的组合ID' --trader '机构B=你的组合链接'
python3 monitor.py --trader '巨鲸A=你的组合ID' --trader '机构B=你的组合链接'
```

`--probe` 会列出每个组合最近的最多五条匹配记录。新增组合首次成功查询只登记已有记录。已有组合同一 SQLite 数据库下继续去重。任何组合都必须有在 Binance 可读取的公开操作记录，程序无法识别匿名订单归属。

## 运行

需要 Python 3.10+，仅使用标准库。先在能访问 `www.binance.com` 的机器上验证数据源：

```bash
cd /workspace/binance
python3 monitor.py --probe
python3 -m unittest -v
```

### 接入飞书

1. 在接收提醒的飞书群打开 **群设置 → 群机器人 → 添加机器人 → 自定义机器人**，复制完整 Webhook，地址形如 `https://open.feishu.cn/open-apis/bot/v2/hook/…`。
2. 若机器人开启了签名校验，同时复制签名密钥。若开启关键词校验，添加「熬鹰资本」。若开启 IP 白名单，放行实际运行监控的机器的出口 IP。
3. 在运行机器的密钥管理中，将完整 Webhook 注入为 `FEISHU_WEBHOOK_URL`，签名密钥注入为 `FEISHU_WEBHOOK_SECRET`。两项都应避开聊天、Git 和日志。飞书接口需要访问 `open.feishu.cn`。

在 Bash 中手动试跑时，也可使用隐藏输入，只把值保留在当前终端会话。签名校验关闭时，第二项直接按回车。

```bash
read -rsp '飞书 Webhook: ' FEISHU_WEBHOOK_URL; printf '\n'
read -rsp '飞书签名密钥（可留空）: ' FEISHU_WEBHOOK_SECRET; printf '\n'
export FEISHU_WEBHOOK_URL FEISHU_WEBHOOK_SECRET
```

```bash
python3 monitor.py --check-feishu-config
python3 monitor.py --test-feishu
python3 monitor.py
```

`--check-feishu-config` 在本地检查地址格式和签名配置。`--test-feishu` 会向配置的群发送一条测试消息，运行后请到群里确认收到。长期运行时，将程序交给你使用的进程管理器，并给 `--db` 配置一个可写的持久路径。同一个数据库只运行一个监控进程。数据库保留已见记录和待发消息，首次成功查询登记已有记录，随后只推送新出现的记录。仓位快照版升级后默认使用新数据库 `.history.sqlite3`。发送结果不确定（例如飞书已接收但客户端超时）时，重试可能产生重复提醒。

## 数据限制

程序查询 Binance 跟单网页的公开操作记录接口，每次分页读取最近 7 天可见记录。运行 `--probe` 检查目标组合，最好对照网页的「操作记录」。空结果只能说明这次没有读到成交记录。若接口限制访问、响应结构改变或分页失败，程序会报告错误并重试。

有多空方向时，提醒会标记「开多/加多」「开空/加空」或对应的减仓/平仓方向。只公开单向买卖时，提醒显示「买入成交」或「卖出成交」；仅凭操作记录通常无法判断是否减至零仓位。提醒时间取记录里的时间，并转换为北京时间。部分成交更新可能显示订单的累计成交量。缺少订单 ID 时，字段完全相同的记录可能合并。停机超过查询窗口，或 Binance 延迟发布、隐藏记录时，可能漏报。
