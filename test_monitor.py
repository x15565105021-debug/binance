from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import unittest
from unittest.mock import patch

import monitor


def payload(*rows):
    return {"code": "000000", "success": True, "data": {"list": list(rows)}}


def row(order_id, side="BUY", position="BOTH", **fields):
    return {
        "orderId": order_id, "symbol": "BTCUSDT", "side": side, "positionSide": position,
        "executedQty": "0.01", "avgPrice": "95000", "orderUpdateTime": 1795741200000 + order_id,
        **fields,
    }


class MonitorTests(unittest.TestCase):
    def test_history_baseline_order_and_retry_after_restart(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "state.sqlite3"
            with closing(monitor.open_state(path)) as db:
                records, _, _ = monitor.parse_history(payload(row(1)))
                self.assertEqual(monitor.queue_history(db, records), 0)
                updated, _, _ = monitor.parse_history(payload(
                    row(3, "SELL", "LONG"), row(1), row(2, "BUY", "LONG"),
                ))
                self.assertEqual(monitor.queue_history(db, updated), 2)

                def fail(_):
                    raise monitor.RemoteError("network")

                with self.assertRaises(monitor.RemoteError):
                    monitor.drain_outbox(db, fail)
            with closing(monitor.open_state(path)) as db:
                self.assertEqual(monitor.queue_history(db, updated), 0)
                sent = []
                monitor.drain_outbox(db, sent.append)
                self.assertEqual(len(sent), 2)
                self.assertIn("开仓/加仓 · 多仓", sent[0])
                self.assertIn("减仓/平仓 · 多仓", sent[1])
                self.assertIn("北京时间", sent[1])
                monitor.drain_outbox(db, sent.append)
                self.assertEqual(len(sent), 2)

    def test_hidden_or_malformed_history_is_rejected(self):
        for invalid in (
            {"code": "000000", "data": None},
            {"code": "000000", "success": False, "data": {"list": []}},
            payload(row(1, executedQty="NaN")),
        ):
            with self.assertRaises(monitor.RemoteError):
                monitor.parse_history(invalid)

    def test_single_side_does_not_infer_position_and_skips_untouched_orders(self):
        records, _, _ = monitor.parse_history(payload(
            row(1), row(2, "BUY", reduceOnly=True), row(3, executedQty="0"),
        ))
        messages = [message for _, message in records.values()]
        self.assertEqual(len(messages), 2)
        self.assertIn("买入成交", messages[0])
        self.assertIn("减仓/平仓 · 空仓", messages[1])

    def test_fetches_multiple_pages(self):
        first = payload(*(row(i) for i in range(1, 21)))
        second = payload(row(21))
        with patch("monitor.read_json", side_effect=[first, second]) as read:
            self.assertEqual(len(monitor.fetch_history()), 21)
        queries = [json.loads(call.args[0].data) for call in read.call_args_list]
        self.assertEqual([query["pageNumber"] for query in queries], [1, 2])
        self.assertEqual(queries[0]["portfolioId"], monitor.PORTFOLIO_ID)
        self.assertEqual(queries[0]["endTime"], queries[1]["endTime"])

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
