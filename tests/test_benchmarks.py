import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

from scripts import benchmark_phase7 as bench
from scripts import chaos_test


def test_build_dataset_contains_all_sources_and_fraud_patterns():
    events = bench.build_dataset(2000, seed=5)
    assert len(events) == 2000
    sources = {e.source for e in events}
    assert sources == {"binance", "blockchain", "injector"}
    patterns = {e.fraud_pattern for e in events if e.is_injected}
    assert patterns == {"large_amount", "burst", "smurfing", "rapid_relay"}


def test_chart_writers_emit_valid_svg(tmp_path):
    load = [{"multiplier": 1, "events": 10_000, "alerts": 50, "elapsed_s": 1.2, "throughput_ev_s": 8333.3, "latency_ms_per_10k": 1200.0}]
    scale = [{"label": "1 core · 3 part", "cores": 1, "partitions": 3, "events": 40_000, "alerts": 200, "elapsed_s": 4.0, "throughput_ev_s": 10000.0, "speedup": 1.0}]
    ft = {
        "events_in": 12_000,
        "events_before_crash": 4_000,
        "events_after_recovery": 12_000,
        "lost_events": 0,
        "duplicate_events": 0,
        "recovery_time_s": 3.4,
        "alerts_after_recovery": 28,
        "expected_alerts": 28,
    }
    p1 = tmp_path / "scale.svg"
    p2 = tmp_path / "ft.svg"
    bench.write_scalability_svg(load, scale, p1)
    bench.write_fault_tolerance_svg(ft, p2)
    assert p1.read_text().startswith("<svg ") and "</svg>" in p1.read_text()
    assert p2.read_text().startswith("<svg ") and "Lost: 0" in p2.read_text()


def test_chaos_wait_for_progress_detects_recovery():
    counter = {"n": 0}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            counter["n"] += 1
            events = 100 if counter["n"] == 1 else 250
            body = json.dumps({"hits": {"hits": [{"_source": {"events": events}}]}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    srv = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        elapsed, after = chaos_test.wait_for_progress(f"http://127.0.0.1:{srv.server_port}", baseline_events=100, timeout_s=10)
        assert after == 250
        assert elapsed >= 0
    finally:
        srv.shutdown()
