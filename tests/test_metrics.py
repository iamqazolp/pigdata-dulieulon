from streaming.metrics import LiveScore, f1, ratio


def alert(aid, rule="burst", tp=True, keys=()):
    return {"alert_id": aid, "rule": rule, "is_true_positive": tp, "incident_keys": list(keys)}


def test_ratio_and_f1_handle_empty_denominators():
    assert ratio(1, 0) is None
    assert f1(None, 0.5) is None
    assert f1(0.5, 0.5) == 0.5


def test_live_score_counts_each_alert_once():
    score = LiveScore()
    assert score.observe_alerts([alert("a", keys=["i1"]), alert("b", tp=False)]) == ["a", "b"]
    assert score.observe_alerts([alert("a", keys=["i1"])]) == []
    snap = score.snapshot()
    assert (snap["alerts"], snap["tp"], snap["fp"]) == (2, 1, 1)
    assert snap["precision"] == 0.5
    assert snap["alerts_by_rule"] == {"burst": 2}


def test_live_score_recall_is_incident_level_and_order_independent():
    score = LiveScore()
    score.observe_alerts([alert("a", keys=["i1"])])  # alert lands before its traffic batch
    score.observe_traffic(100, 5, ["i1", "i2"])
    snap = score.snapshot()
    assert (snap["incidents"], snap["detected"], snap["fn"]) == (2, 1, 1)
    assert snap["recall"] == 0.5
    assert snap["f1"] == f1(1.0, 0.5)
    assert (snap["events"], snap["injected"]) == (100, 5)


def test_live_score_reports_rate_from_second_batch():
    score = LiveScore()
    assert score.observe_traffic(10, 0, []) is None
    assert score.observe_traffic(10, 0, []) > 0
