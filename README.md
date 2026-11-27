# 熬鹰资本 Binance 仓位提醒

监控 Binance 合约跟单组合 `5075281354358777856` 的公开仓位，并向飞书群发送开仓、平仓、反手提醒。默认每次成功查询后等待 15 秒，可用 `--include-resize` 同时提醒加仓和减仓。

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

`--check-feishu-config` 在本地检查地址格式和签名配置。`--test-feishu` 会向配置的群发送一条测试消息，运行后请到群里确认收到。长期运行时，将程序交给你使用的进程管理器，并给 `--db` 配置一个可写的持久路径。同一个数据库只运行一个监控进程。数据库保留基线和待发消息，首次有效快照只建立基线。发送结果不确定（例如飞书已接收但客户端超时）时，重试可能产生重复提醒。

## 数据限制

程序使用 Binance 跟单网页的公开仓位接口。该网页接口及目标组合的可见性需要用 `--probe` 在实际运行环境验证。接口返回失败或响应结构变化时，程序会保留上一份有效快照并退避重试。有效空列表会被解释为当前没有持仓，因此若 Binance 把隐藏仓位也表示为成功的空列表，程序无法分辨。两次采集之间完整发生的开平仓可能漏报。提醒中的时间为检测时间，使用北京时间。
