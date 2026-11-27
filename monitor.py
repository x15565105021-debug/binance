"""Watch a public Binance lead portfolio and notify a Feishu group."""

import argparse
import base64
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal, DecimalException
import hmac
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener

PORTFOLIO_ID = "5075281354358777856"
POSITIONS_URL = (
    "https://www.binance.com/bapi/futures/v1/public/future/"
    "copy-trade/lead-portfolio/positions?"
    + urlencode({"portfolioId": PORTFOLIO_ID})
)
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


def parse_positions(payload):
    rows = payload.get("data")
    if (
        payload.get("code") != "000000"
        or payload.get("success") is False
        or not isinstance(rows, list)
    ):
        raise RemoteError("Binance 未返回有效公开仓位列表")

    positions = {}
    seen = set()
    for row in rows:
        if not isinstance(row, dict):
            raise RemoteError("仓位记录结构不符合预期")
        symbol = row.get("symbol")
        side = row.get("positionSide")
        raw_amount = row.get("positionAmount", row.get("positionAmt"))
        if (
            not isinstance(symbol, str)
            or not re.fullmatch(r"[A-Z0-9_]{1,40}", symbol)
            or side not in ("BOTH", "LONG", "SHORT")
            or isinstance(raw_amount, bool)
            or not isinstance(raw_amount, (str, int, Decimal))
        ):
            raise RemoteError("仓位记录缺少可识别的交易对、方向或数量")
        try:
            amount = Decimal(raw_amount)
        except DecimalException:
            raise RemoteError("仓位数量无法解析") from None
        if not amount.is_finite() or abs(amount.adjusted()) > 30:
            raise RemoteError("仓位数量超出有效范围")
        key = (symbol, side)
        if key in seen:
            raise RemoteError("仓位列表存在重复记录")
        seen.add(key)
        if amount:
            if side == "LONG":
                amount = amount.copy_abs()
            elif side == "SHORT":
                amount = amount.copy_abs().copy_negate()
            positions[key] = amount
    return positions


def fetch_positions():
    return parse_positions(read_json(Request(POSITIONS_URL, headers={"Accept": "application/json"})))


def direction(amount):
    return "多仓" if amount > 0 else "空仓"


def changes(before, after, include_resize):
    for symbol, side in sorted(before.keys() | after.keys()):
        old = before.get((symbol, side), Decimal(0))
        new = after.get((symbol, side), Decimal(0))
        if old == new:
            continue
        if not old:
            action = f"开仓 · {direction(new)}"
        elif not new:
            action = f"平仓 · {direction(old)}"
        elif (old > 0) != (new > 0):
            action = f"反手 · {direction(old)} → {direction(new)}"
        elif include_resize:
            label = "加仓" if new.copy_abs() > old.copy_abs() else "减仓"
            action = f"{label} · {direction(new)}"
        else:
            continue
        yield f"【熬鹰资本 · {action}】{symbol}\n数量 {old.copy_abs():f} → {new.copy_abs():f}（仓位快照）"


def open_state(path):
    db = sqlite3.connect(path)
    db.executescript(
        """
        CREATE TABLE IF NOT EXISTS snapshot (id INTEGER PRIMARY KEY, positions TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY, message TEXT NOT NULL);
        """
    )
    return db


def queue_snapshot(db, positions, include_resize):
    with db:
        db.execute("BEGIN IMMEDIATE")
        record = db.execute("SELECT positions FROM snapshot WHERE id = 1").fetchone()
        messages = []
        if record:
            before = {(symbol, side): Decimal(amount) for symbol, side, amount in json.loads(record[0])}
            messages = list(changes(before, positions, include_resize))
        timestamp = datetime.now(BEIJING).strftime("%Y-%m-%d %H:%M:%S")
        db.executemany(
            "INSERT INTO outbox(message) VALUES (?)",
            ((f"{msg}\n检测时间 {timestamp}（北京时间）",) for msg in messages),
        )
        encoded = json.dumps([(symbol, side, str(amount)) for (symbol, side), amount in positions.items()])
        db.execute("INSERT OR REPLACE INTO snapshot VALUES (1, ?)", (encoded,))
    return len(messages)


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


def monitor(db, send, interval, include_resize):
    next_poll = next_send = 0
    poll_failures = send_failures = 0
    while True:
        if time.monotonic() >= next_poll:
            try:
                positions = fetch_positions()
                count = queue_snapshot(db, positions, include_resize)
            except RemoteError as exc:
                poll_failures += 1
                next_poll = time.monotonic() + retry_delay(interval, poll_failures, exc)
                logging.warning("Binance 采集失败（连续 %d 次） %s", poll_failures, exc)
                if poll_failures == 3:
                    with db:
                        db.execute("INSERT INTO outbox(message) VALUES (?)", (
                            "【熬鹰资本 · 监控异常】连续三次无法读取 Binance 仓位，程序将继续重试。",
                        ))
            else:
                if poll_failures >= 3:
                    with db:
                        db.execute("INSERT INTO outbox(message) VALUES (?)", (
                            "【熬鹰资本 · 监控恢复】已重新读取 Binance 仓位。",
                        ))
                poll_failures = 0
                next_poll = time.monotonic() + interval
                logging.info("快照有效，非零仓位 %d，更新提醒 %d", len(positions), count)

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
    parser.add_argument("--include-resize", action="store_true", help="同时提醒加仓和减仓")
    parser.add_argument("--db", type=Path, default=Path(".monitor.sqlite3"))
    args = parser.parse_args()
    if args.interval < 10:
        parser.error("--interval 至少为 10 秒")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        if args.probe:
            print(f"Binance 返回有效仓位列表，非零记录 {len(fetch_positions())} 条。")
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
            monitor(db, send, args.interval, args.include_resize)
    except (RemoteError, ValueError, sqlite3.Error) as exc:
        logging.error("%s", exc)
        return 1
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
