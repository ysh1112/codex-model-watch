"""金丝雀 SSE 解析与阈值回归测试（纯标准库，无网络与登录态依赖）。

在仓库根目录执行：
    python -m unittest -v
"""
import io
import json
import unittest
from unittest.mock import patch

import codex_model_watch as watch


def event(kind, **payload):
    data = json.dumps(dict(type=kind, **payload), separators=(",", ":"))
    return f"event: {kind}\ndata: {data}\n\n".encode()


def completed(tokens=126, model="test", output=None):
    resp = {"model": model}
    if tokens is not None:
        resp["usage"] = {"output_tokens_details": {"reasoning_tokens": tokens}}
    if output is not None:
        resp["output"] = output
    return event("response.completed", response=resp)


def pad_to(data, size):
    # 用合法 SSE 注释对齐字节边界，保持事件内容不变
    n = size - len(data) - 3
    assert n >= 0
    return data + b":" + b" " * n + b"\n\n"


TEXT = event("response.output_text.delta", delta="44")


class StreamTests(unittest.TestCase):
    def ask_raw(self, data, split_at=None, headers=None):
        stream = io.BytesIO(data)
        stream.headers = headers or {}

        def now():
            if stream.tell() == 0:
                return 0.0
            if split_at is not None and stream.tell() > split_at:
                return 4.0
            return 1.0

        auth = {"token": "test", "account": "test"}
        with patch.object(watch, "load_auth", return_value=auth), \
                patch("urllib.request.urlopen", return_value=stream), \
                patch.object(watch, "time") as clock:
            clock.time.side_effect = now
            return watch._post_ask("test", "question", "high", "", want_reasoning=True)

    def ask(self, data, split_at=None, headers=None):
        result = self.ask_raw(data, split_at=split_at, headers=headers)
        self.assertIsNone(result["error"])
        return result

    def test_complete_event_fits_in_first_read(self):
        self.assertEqual(self.ask(TEXT + completed())["reasoning"], 126)

    def test_completed_marker_before_usage(self):
        data = pad_to(TEXT, 2000) + completed()
        self.assertIn(b"response.completed", data[:2048])
        self.assertNotIn(b"reasoning_tokens", data[:2048])
        self.assertEqual(self.ask(data)["reasoning"], 126)

    def test_read_boundary_inside_number(self):
        tail = completed()
        data = pad_to(TEXT, 2048 - tail.index(b"126") - 1) + tail
        self.assertEqual(data[2047:2050], b"126")
        self.assertEqual(self.ask(data)["reasoning"], 126)

    def test_ttft_starts_at_visible_text(self):
        added = event("response.output_item.added", item={"type": "reasoning", "id": "rs_1"})
        data = pad_to(added, 2048) + TEXT + completed()
        self.assertEqual(self.ask(data, split_at=2048)["ttft_ms"], 4000)

    def test_empty_done_does_not_start_ttft(self):
        empty = event("response.output_text.done", text="", output_index=0)
        visible = event("response.output_text.delta", delta="44", output_index=1)
        data = empty + visible + completed()
        self.assertEqual(self.ask(data, split_at=len(empty))["ttft_ms"], 4000)

    def test_summary_is_not_answer(self):
        summary = event("response.reasoning_summary_text.delta", delta="summary")
        self.assertEqual(self.ask(summary + TEXT + completed())["text"], "44")

    def test_final_output_excludes_reasoning_content(self):
        output = [
            {"type": "reasoning", "content": [{"type": "reasoning_text", "text": "summary"}]},
            {"type": "message", "role": "assistant",
             "content": [{"type": "output_text", "text": "44"}]},
        ]
        res = self.ask(completed(output=output))
        self.assertEqual(res["text"], "44")

    def test_missing_usage_returns_none_reasoning(self):
        res = self.ask(TEXT + event("response.completed", response={"usage": None}))
        self.assertIsNone(res["reasoning"])

    def test_response_failed_returns_error(self):
        failed = event("response.failed", response={"error": {"code": "server_error", "message": "boom"}})
        res = self.ask_raw(failed)
        self.assertIsNotNone(res["error"])
        self.assertIn("response.failed", res["error"])
        self.assertIn("boom", res["error"])

    def test_response_incomplete_returns_error(self):
        inc = event("response.incomplete", response={"incomplete_details": {"reason": "max_output_tokens"}})
        res = self.ask_raw(TEXT + inc)
        self.assertIsNotNone(res["error"])
        self.assertIn("response.incomplete", res["error"])
        self.assertIn("max_output_tokens", res["error"])

    def test_top_level_sse_error_returns_error(self):
        err = event("error", message="rate limit exceeded")
        res = self.ask_raw(err)
        self.assertIsNotNone(res["error"])
        self.assertIn("rate limit exceeded", res["error"])

    def test_unexpected_eof_returns_error(self):
        res = self.ask_raw(TEXT)
        self.assertIsNotNone(res["error"])
        self.assertIn("response.completed", res["error"])

    def test_captures_served_and_safety_header(self):
        res = self.ask(
            TEXT + completed(tokens=90, model="gpt-5.6-luna"),
            headers={"x-codex-safety-buffering-enabled": "true"},
        )
        self.assertEqual(res["served"], "gpt-5.6-luna")
        self.assertEqual(res["safety_header"], "true")


class ThresholdAndCanaryTests(unittest.TestCase):
    def run_with(self, api_base, amount, ttft=1000, canary_error=None,
                 served="test", safety="", first_header=""):
        def ask(model, prompt, effort, *args, **kwargs):
            is_canary = prompt == watch.CANARY_QUESTION
            if is_canary and canary_error:
                return {"text": "", "ttft_ms": None, "total_ms": 500, "reasoning": None,
                        "served": served, "safety_header": safety, "error": canary_error}
            return {"text": watch.EXPECT_ANSWER if is_canary else "2026 40",
                    "ttft_ms": ttft, "total_ms": ttft + 500, "reasoning": amount,
                    "served": served if is_canary else "test",
                    "safety_header": safety if is_canary else (first_header if prompt == watch.QS_SELFKNOW else ""),
                    "error": None}

        with patch.object(watch, "_post_ask", side_effect=ask), \
                patch.object(watch, "db_path", return_value=":memory:"), \
                patch.object(watch, "db_connect"):
            return watch.run_canary("test", "", api_base=api_base)

    def test_channel_thresholds(self):
        for base, cutoff in [(None, 80), ("https://relay.invalid", 400)]:
            for amount in (79, 80, 100, 399, 400):
                with self.subTest(api_base=base, amount=amount):
                    expected = "suspect(快而浅)" if amount < cutoff else "ok"
                    self.assertEqual(self.run_with(base, amount)["verdict"], expected)

    def test_missing_reasoning_does_not_prove_shallow(self):
        self.assertNotIn("快而浅", self.run_with(None, None, ttft=1000)["verdict"])
        self.assertIn("快而浅", self.run_with(None, 0, ttft=1000)["verdict"])

    def test_slow_answer_is_not_fast_and_shallow(self):
        self.assertEqual(self.run_with(None, 26, ttft=2500)["verdict"], "ok")

    def test_failed_canary_is_error_and_does_not_fake_served(self):
        res = self.run_with(None, None, canary_error="response.failed: boom", served="")
        self.assertEqual(res["verdict"], "error")
        self.assertEqual(res["error"], "response.failed: boom")
        self.assertEqual(res["served"], "")

    def test_safety_header_is_specific_to_reasoning_request(self):
        res = self.run_with(None, 120, ttft=3000, safety="", first_header="true")
        self.assertEqual(res["safety_header"], "")

    def test_canary_records_served_swapped_total_ms_and_safety(self):
        res = self.run_with(None, 120, ttft=3000, served="other-model", safety="true")
        self.assertEqual(res["served"], "other-model")
        self.assertTrue(res["swapped"])
        self.assertEqual(res["total_ms"], 3500)
        self.assertEqual(res["safety_header"], "true")


if __name__ == "__main__":
    unittest.main()
