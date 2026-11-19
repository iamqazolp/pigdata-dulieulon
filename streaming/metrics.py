"""Live precision / recall of the speed layer against the injected ground truth.

Precision is alert-level: an alert is a true positive when most of its events are labeled
(is_injected). Recall is incident-level: an injected incident (one injector call, or one
PaySim fraud row) counts as detected once any alert covers one of its events.

State lives on the driver and is shared by the alert and traffic queries; it restarts with
the job, the batch layer recomputes exact figures over the HDFS archive.
"""

from __future__ import annotations

import threading
import time
from collections import Counter
from typing import Iterable, Mapping


def ratio(num: float, den: float) -> float | None:
    return num / den if den else None


def f1(precision: float | None, recall: float | None) -> float | None:
    if not precision or not recall:
        return None
    return 2 * precision * recall / (precision + recall)


class LiveScore:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._alert_label: dict[str, bool] = {}
        self._alerts_by_rule: Counter = Counter()
        self._incidents: set[str] = set()
        self._detected: set[str] = set()
        self.events = 0
        self.injected = 0
        self._last_traffic_at: float | None = None

    def observe_alerts(self, alerts: Iterable[Mapping]) -> list[str]:
        """Record alerts; returns the ids seen for the first time."""
        new: list[str] = []
        with self._lock:
            for a in alerts:
                aid = a["alert_id"]
                if aid not in self._alert_label:
                    new.append(aid)
                    self._alerts_by_rule[a["rule"]] += 1
                self._alert_label[aid] = bool(a["is_true_positive"])
                self._detected.update(a["incident_keys"] or ())
        return new

    def observe_traffic(self, events: int, injected: int, incident_keys: Iterable[str]) -> float | None:
        """Record one micro-batch of raw events; returns events/sec since the previous batch."""
        now = time.monotonic()
        with self._lock:
            self.events += events
            self.injected += injected
            self._incidents.update(incident_keys)
            rate = events / (now - self._last_traffic_at) if self._last_traffic_at else None
            self._last_traffic_at = now
        return rate

    def snapshot(self) -> dict:
        with self._lock:
            tp = sum(self._alert_label.values())
            fp = len(self._alert_label) - tp
            detected = len(self._incidents & self._detected)
            fn = len(self._incidents) - detected
            precision = ratio(tp, tp + fp)
            recall = ratio(detected, len(self._incidents))
            return {
                "events": self.events,
                "injected": self.injected,
                "alerts": tp + fp,
                "tp": tp,
                "fp": fp,
                "fn": fn,
                "incidents": len(self._incidents),
                "detected": detected,
                "precision": precision,
                "recall": recall,
                "f1": f1(precision, recall),
                "alerts_by_rule": dict(self._alerts_by_rule),
            }
