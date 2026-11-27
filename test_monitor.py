from contextlib import closing
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import unittest
from unittest.mock import patch

import monitor


def payload(*rows):
    return {"code": "000000", "success": True, "data": list(rows)}


def row(amount, side="BOTH"):
    return {"symbol": "BTCUSDT", "positionSide": side, "positionAmount": amount}


class MonitorTests(unittest.TestCase):
    def test_open_flip_close_and_restart(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "state.sqlite3"
            with closing(monitor.open_state(path)) as db:
                self.assertEqual(monitor.queue_snapshot(db, {}, False), 0)
                for snapshot in (payload(row("0.10")), payload(row("-0.15")), payload()):
                    self.assertEqual(monitor.queue_snapshot(db, monitor.parse_positions(snapshot), False), 1)
                with self.assertRaises(monitor.RemoteError):
                    monitor.drain_outbox(db, lambda _: self.fail_remote())
            with closing(monitor.open_state(path)) as db:
                self.assertEqual(monitor.queue_snapshot(db, {}, False), 0)
                sent = []
                monitor.drain_outbox(db, sent.append)
                self.assertEqual(len(sent), 3)
                for word, message in zip(("开仓", "反手", "平仓"), sent):
                    self.assertIn(word, message)
                    self.assertIn("北京时间", message)
                monitor.drain_outbox(db, sent.append)
                self.assertEqual(len(sent), 3)

    @staticmethod
    def fail_remote():
        raise monitor.RemoteError("network")

    def test_rejected_snapshots_and_hedge_mode(self):
        for invalid in (
            {"code": "000000", "data": None},
            {"code": "000000", "success": False, "data": []},
            payload(row("NaN")),
            payload(row("0"), row("1")),
            payload({"symbol": "BTCUSDT", "positionSide": "SHORT"}),
        ):
            with self.assertRaises(monitor.RemoteError):
                monitor.parse_positions(invalid)
        current = monitor.parse_positions(payload(row("2", "LONG"), row("3", "SHORT")))
        self.assertEqual(current[("BTCUSDT", "SHORT")], Decimal("-3"))
        after = monitor.parse_positions(payload(row("1", "LONG"), row("4", "SHORT")))
        self.assertEqual(list(monitor.changes(current, after, False)), [])
        self.assertEqual(len(list(monitor.changes(current, after, True))), 2)

    def test_feishu_message_and_signature(self):
        with (
            patch.dict("os.environ", {
                "FEISHU_WEBHOOK_URL": "https://open.feishu.cn/open-apis/bot/v2/hook/test",
                "FEISHU_WEBHOOK_SECRET": "test-secret",
            }),
            patch("monitor.time.time", return_value=123),
            patch("monitor.read_json", return_value={"code": 0}) as request,
        ):
            send = monitor.feishu_sender()
            send("开仓")
            body = json.loads(request.call_args.args[0].data)
            self.assertEqual(body["content"]["text"], "开仓")
            self.assertEqual(body["timestamp"], "123")
            self.assertEqual(len(body["sign"]), 44)
            request.return_value = {"code": 19024}
            with self.assertRaises(monitor.RemoteError):
                send("平仓")


if __name__ == "__main__":
    unittest.main()
