"""Synthetic event builders shared by the Spark tests."""

import random

from ingestion.schema import Event

T0 = 1_794_000_000_000  # 2026-11-06T21:20:00Z


def legit_traffic(n_trades=600, n_transfers=600, seed=1, start=T0, span_ms=1_800_000):
    """Unlabeled baseline: small Binance trades and ordinary BTC transfers."""
    rng = random.Random(seed)
    events = []
    for i in range(n_trades):
        price = 68_500 * rng.uniform(0.999, 1.001)
        events.append(
            Event(
                event_id=f"binance:BTCUSDT:{i}",
                timestamp=start + rng.randrange(span_ms),
                source="binance",
                sender="BTCUSDT",
                receiver="BTCUSDT",
                amount=price * rng.lognormvariate(-5, 1),
                price=price,
                type=rng.choice(("trade_buy", "trade_sell")),
            )
        )
    for i in range(n_transfers):
        events.append(
            Event(
                event_id=f"blockchain:{i:064x}:0",
                timestamp=start + rng.randrange(span_ms) // 1000 * 1000,
                source="blockchain",
                sender=f"bc1qsender{i}",
                receiver=f"bc1qreceiver{i}",
                amount=rng.lognormvariate(-3, 1.5),
                price=None,
                type="transfer",
            )
        )
    return events
