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
                self.assertEqual(len(sent), 1)
                self.assertIn("开多/加多", sent[0])
                self.assertIn("减多/平多", sent[0])
                self.assertLess(sent[0].index("开多/加多"), sent[0].index("减多/平多"))
                self.assertIn("北京时间", sent[0])
                monitor.drain_outbox(db, sent.append)
                self.assertEqual(len(sent), 1)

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
        self.assertIn("减空/平空", messages[1])

    def test_fetches_multiple_pages(self):
        first = payload(*(row(i) for i in range(1, 21)))
        second = payload(row(21))
        with patch("monitor.read_json", side_effect=[first, second]) as read:
            self.assertEqual(len(monitor.fetch_history()), 21)
        queries = [json.loads(call.args[0].data) for call in read.call_args_list]
        self.assertEqual([query["pageNumber"] for query in queries], [1, 2])
        self.assertEqual(queries[0]["portfolioId"], monitor.PORTFOLIO_ID)
        self.assertEqual(queries[0]["endTime"], queries[1]["endTime"])

    def test_multiple_portfolios_scope_deduplication_and_filter_symbols(self):
        trader = monitor.parse_trader(
            "机构A=https://www.binance.com/zh-CN/copy-trading/lead-details/123?timeRange=7D",
        )
        baseline, _, _ = monitor.parse_history(payload(row(1)))
        updated, _, _ = monitor.parse_history(payload(
            row(1), row(2, "SELL", "SHORT", symbol="ETHUSDT", avgPrice="3500"),
            {"symbol": "SOLUSDT"},
        ))
        self.assertEqual(trader, ("机构A", "123"))
        self.assertEqual(len(updated), 2)
        with closing(monitor.open_state(":memory:")) as db:
            self.assertEqual(monitor.queue_history(db, baseline), 0)
            self.assertEqual(monitor.queue_history(db, baseline, trader), 0)
            self.assertEqual(monitor.queue_history(db, updated), 1)
            self.assertEqual(monitor.queue_history(db, updated, trader), 1)
            sent = []
            monitor.drain_outbox(db, sent.append)
            self.assertEqual(len(sent), 2)
            self.assertIn("机构A", sent[1])
            self.assertIn("ETHUSDT · 开空/加空 · 均价 3500", sent[1])
            self.assertNotIn("SOLUSDT", sent[1])

    def test_retains_original_baseline_on_upgrade(self):
        import sqlite3
        records, _, _ = monitor.parse_history(payload(row(1)))
        with TemporaryDirectory() as directory:
            path = Path(directory) / "old.sqlite3"
            with closing(sqlite3.connect(path)) as old, old:
                old.executescript(
                    "CREATE TABLE history_state (id INTEGER PRIMARY KEY);"
                    "INSERT INTO history_state VALUES (1);"
                )
            with closing(monitor.open_state(path)) as db:
                self.assertEqual(monitor.queue_history(db, records), 1)

    def test_discovers_ranked_portfolios_with_visible_btc_eth_records(self):
        first = [{"leadPortfolioId": str(i), "nickname": f"组合 {i}"} for i in range(1, 11)]
        second = [{"portfolioId": "11", "nickName": "组合 11"}]
        responses = [
            {"code": "000000", "data": {"list": first, "total": 11}},
            {"code": "000000", "data": {"list": second, "total": 11}},
        ]
        calls = []
        records = {"id": (1, "BTCUSDT")}

        def history(portfolio_id):
            calls.append(portfolio_id)
            if portfolio_id == "2":
                raise monitor.RemoteError("记录不可见")
            return records if portfolio_id in {"3", "11"} else {}

        with (
            patch("monitor.post_json", side_effect=responses) as request,
            patch("monitor.fetch_history", side_effect=history),
            self.assertLogs(level="WARNING"),
        ):
            found = monitor.discover_traders([("固定组合", "1")], 2)
        self.assertEqual(list(found), [("组合 3", "3"), ("组合 11", "11")])
        self.assertNotIn("1", calls)
        self.assertEqual([call.args[1]["pageNumber"] for call in request.call_args_list], [1, 2])
        self.assertEqual(request.call_args_list[0].args[1]["dataType"], "ROI")

    def test_leaderboard_scan_limit_includes_partial_page(self):
        def ranked_page(url, query):
            start = (query["pageNumber"] - 1) * query["pageSize"]
            rows = [{"leadPortfolioId": i} for i in range(start + 1, start + 11)]
            return {"code": "000000", "data": {"list": rows}}

        with patch("monitor.post_json", side_effect=ranked_page) as request:
            candidates = list(monitor.leaderboard_candidates(107))
        self.assertEqual(len(candidates), 107)
        self.assertEqual(candidates[-1][1], "107")
        self.assertEqual(request.call_count, 11)

    def test_discovery_propagates_rate_limit(self):
        with (
            patch("monitor.leaderboard_candidates", return_value=[("组合 A", "1"), ("组合 B", "2")]),
            patch("monitor.fetch_history", side_effect=monitor.RemoteError("HTTP 429", 120, 429)) as fetch,
            self.assertRaises(monitor.RemoteError) as error,
        ):
            monitor.discover_traders([], 10)
        self.assertEqual(error.exception.retry_after, 120)
        fetch.assert_called_once_with("1")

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
