"""Watch a public Binance lead portfolio and notify a Feishu group."""

import argparse
import base64
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal, DecimalException
import hashlib
import hmac
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
import time
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener

PORTFOLIO_ID = "5075281354358777856"
HISTORY_URL = (
    "https://www.binance.com/bapi/futures/v1/public/future/"
    "copy-trade/lead-portfolio/order-history"
)
PAGE_SIZE = 20
LOOKBACK_MS = 7 * 24 * 60 * 60 * 1000
BEIJING = timezone(timedelta(hours=8))


class RemoteError(Exception):
    def __init__(self, message, retry_after=0):
        super().__init__(message)
        self.retry_after = retry_after


class RejectRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def read_json(request):
    try:
        with build_opener(RejectRedirects()).open(request, timeout=12) as response:
            payload = response.read(1_048_577)
    except HTTPError as exc:
        retry = exc.headers.get("Retry-After", "")
        retry_after = int(retry) if retry.isascii() and retry.isdecimal() and len(retry) < 10 else 0
        exc.close()
        raise RemoteError(f"HTTP {exc.code}", retry_after) from None
    except (URLError, OSError) as exc:
        raise RemoteError(f"连接失败（{type(exc).__name__}）") from None
    if len(payload) > 1_048_576:
        raise RemoteError("响应超过大小限制")
    try:
        result = json.loads(payload, parse_float=Decimal)
    except (ValueError, DecimalException):
        raise RemoteError("响应不是有效 JSON") from None
    if not isinstance(result, dict):
        raise RemoteError("响应结构不符合预期")
    return result


def number(value, label):
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
        raise RemoteError(f"操作记录缺少有效{label}")
    try:
        result = Decimal(value)
    except DecimalException:
        raise RemoteError(f"操作记录的{label}无法解析") from None
    if not result.is_finite() or result < 0 or abs(result.adjusted()) > 30:
        raise RemoteError(f"操作记录的{label}超出范围")
    return result


def parse_history(payload):
    data = payload.get("data")
    if (
        payload.get("code") != "000000" or payload.get("success") is False
        or not isinstance(data, dict) or not isinstance(data.get("list"), list)
    ):
        raise RemoteError("Binance 未返回有效的公开操作记录，可能未公开或接口已变化")
    total = data.get("total")
    if total is not None and (type(total) is not int or total < 0):
        raise RemoteError("Binance 操作记录总数无效")
    records = {}
    for row in data["list"]:
        if not isinstance(row, dict):
            raise RemoteError("操作记录结构无效")
        symbol, side, position = (row.get(name) for name in ("symbol", "side", "positionSide"))
        if (
            not isinstance(symbol, str) or not re.fullmatch(r"[A-Z0-9_]{1,40}", symbol)
            or side not in ("BUY", "SELL") or position not in ("LONG", "SHORT", "BOTH")
        ):
            raise RemoteError("操作记录缺少有效交易对或方向")
        qty = number(row.get("executedQty"), "成交量")
        if not qty:
            continue
        price = number(row.get("avgPrice"), "成交均价")
        raw_time = row.get("orderUpdateTime", row.get("orderTime"))
        timestamp = number(raw_time, "成交时间")
        if timestamp != int(timestamp) or not 10**12 <= timestamp < 10**13:
            raise RemoteError("操作记录时间不是有效的毫秒时间戳")
        moment = datetime.fromtimestamp(int(timestamp) / 1000, BEIJING)
        if position != "BOTH":
            opens = (position == "LONG") == (side == "BUY")
            action = f"{'开仓/加仓' if opens else '减仓/平仓'} · {'多仓' if position == 'LONG' else '空仓'}"
        elif row.get("reduceOnly") is True:
            action = f"减仓/平仓 · {'空仓' if side == 'BUY' else '多仓'}"
        else:
            action = "买入成交" if side == "BUY" else "卖出成交"

        order_id = row.get("orderId")
        key = hashlib.sha256(json.dumps(
            [str(order_id) if order_id is not None else None, symbol, side, position,
             int(timestamp), format(qty.normalize(), "f"), format(price.normalize(), "f")],
        ).encode()).hexdigest()
        records[key] = (int(timestamp), (
            f"【熬鹰资本 · {action}】{symbol}\n"
            f"记录成交量 {qty:f} · 均价 {price:f}\n"
            f"记录时间 {moment:%Y-%m-%d %H:%M:%S}（北京时间）"
        ))
    return records, len(data["list"]), total


def fetch_history():
    end = int(time.time() * 1000)
    records = {}
    for page in range(1, 101):
        query = {
            "portfolioId": PORTFOLIO_ID, "startTime": end - LOOKBACK_MS,
            "endTime": end, "pageNumber": page, "pageSize": PAGE_SIZE,
        }
        request = Request(HISTORY_URL, data=json.dumps(query).encode(), headers={
            "Content-Type": "application/json", "Accept": "application/json",
        })
        batch, count, total = parse_history(read_json(request))
        records.update(batch)
        if total is not None:
            if (page - 1) * PAGE_SIZE + count >= total:
                return records
            if count < PAGE_SIZE:
                raise RemoteError("Binance 操作记录分页不完整")
        elif count < PAGE_SIZE:
            return records
    raise RemoteError("Binance 操作记录超过单次采集分页上限")


def open_state(path):
    db = sqlite3.connect(path)
    db.executescript(
        """
        CREATE TABLE IF NOT EXISTS history_state (id INTEGER PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS seen_orders (key TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY, message TEXT NOT NULL);
        """
    )
    return db


def queue_history(db, records):
    count = 0
    with db:
        db.execute("BEGIN IMMEDIATE")
        initialized = db.execute("SELECT 1 FROM history_state WHERE id = 1").fetchone()
        for key, (_, message) in sorted(records.items(), key=lambda item: item[1][0]):
            result = db.execute("INSERT OR IGNORE INTO seen_orders VALUES (?)", (key,))
            if initialized and result.rowcount:
                db.execute("INSERT INTO outbox(message) VALUES (?)", (message,))
                count += 1
        db.execute("INSERT OR IGNORE INTO history_state VALUES (1)")
    return count


def feishu_sender():
    url = os.environ.get("FEISHU_WEBHOOK_URL", "").strip()
    if not url:
        raise ValueError("缺少 FEISHU_WEBHOOK_URL，请从飞书群自定义机器人设置复制 Webhook")
    if not re.fullmatch(r"https://open\.feishu\.cn/open-apis/bot/v2/hook/[A-Za-z0-9_-]+", url):
        raise ValueError("FEISHU_WEBHOOK_URL 格式无效，请复制飞书群自定义机器人的完整 Webhook")
    secret = os.environ.get("FEISHU_WEBHOOK_SECRET", "").strip()

    def send(message):
        payload = {"msg_type": "text", "content": {"text": message}}
        if secret:
            timestamp = str(int(time.time()))
            signature = hmac.digest(f"{timestamp}\n{secret}".encode(), b"", "sha256")
            payload.update(timestamp=timestamp, sign=base64.b64encode(signature).decode())
        result = read_json(Request(
            url,
            data=json.dumps(payload, ensure_ascii=False).encode(),
            headers={"Content-Type": "application/json; charset=utf-8"},
        ))
        code = result.get("code", result.get("StatusCode"))
        if type(code) is not int or code != 0:
            safe_code = f"（错误码 {code}）" if type(code) is int else ""
            hint = {
                19021: "，请核对签名密钥和系统时间",
                19022: "，请核对机器人 IP 白名单与运行机出口 IP",
                19024: "，请核对机器人关键词，提醒包含「熬鹰资本」",
            }.get(code, "") if type(code) is int else ""
            raise RemoteError(f"飞书拒绝消息{safe_code}{hint}")

    return send


def drain_outbox(db, send):
    # Send at most ten queued alerts per pass to avoid a burst after downtime.
    for event_id, message in db.execute("SELECT id, message FROM outbox ORDER BY id LIMIT 10").fetchall():
        send(message)
        with db:
            db.execute("DELETE FROM outbox WHERE id = ?", (event_id,))


def retry_delay(interval, failures, error):
    return max(error.retry_after, min(300, interval * 2 ** min(failures, 6)), interval)


def monitor(db, send, interval):
    next_poll = next_send = 0
    poll_failures = send_failures = 0
    while True:
        if time.monotonic() >= next_poll:
            try:
                records = fetch_history()
                count = queue_history(db, records)
            except RemoteError as exc:
                poll_failures += 1
                next_poll = time.monotonic() + retry_delay(interval, poll_failures, exc)
                logging.warning("Binance 采集失败（连续 %d 次） %s", poll_failures, exc)
                if poll_failures == 3:
                    with db:
                        db.execute("INSERT INTO outbox(message) VALUES (?)", (
                            "【熬鹰资本 · 监控异常】连续三次无法读取 Binance 操作记录，程序将继续重试。",
                        ))
            else:
                if poll_failures >= 3:
                    with db:
                        db.execute("INSERT INTO outbox(message) VALUES (?)", (
                            "【熬鹰资本 · 监控恢复】已重新读取 Binance 操作记录。",
                        ))
                poll_failures = 0
                next_poll = time.monotonic() + interval
                logging.info("操作记录 %d 条，新增提醒 %d", len(records), count)

        if time.monotonic() >= next_send:
            try:
                drain_outbox(db, send)
            except RemoteError as exc:
                send_failures += 1
                next_send = time.monotonic() + retry_delay(5, send_failures, exc)
                logging.warning("飞书推送失败，已保留待发送消息 %s", exc)
            else:
                send_failures = 0
                next_send = time.monotonic() + 5

        time.sleep(max(0, min(next_poll, next_send) - time.monotonic()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--probe", action="store_true", help="只检查一次 Binance 数据")
    modes.add_argument("--check-feishu-config", action="store_true", help="只在本地检查飞书配置")
    modes.add_argument("--test-feishu", action="store_true", help="向配置的群发送一条测试消息")
    parser.add_argument("--interval", type=int, default=15, help="采集间隔秒数，最少 10")
    parser.add_argument("--db", type=Path, default=Path(".history.sqlite3"))
    args = parser.parse_args()
    if args.interval < 10:
        parser.error("--interval 至少为 10 秒")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        if args.probe:
            print(f"Binance 返回有效操作记录，近 7 天可见成交记录 {len(fetch_history())} 条。")
            return 0
        send = feishu_sender()
        if args.check_feishu_config:
            signing = "已启用" if os.environ.get("FEISHU_WEBHOOK_SECRET", "").strip() else "未启用"
            print(f"飞书 Webhook 格式有效。本地签名{signing}。")
            return 0
        if args.test_feishu:
            send("【熬鹰资本】飞书提醒测试成功。")
            print("飞书已接受测试消息。")
            return 0
        with closing(open_state(args.db)) as db:
            monitor(db, send, args.interval)
    except (RemoteError, ValueError, sqlite3.Error) as exc:
        logging.error("%s", exc)
        return 1
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
