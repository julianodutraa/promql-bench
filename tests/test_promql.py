import json
import math
from pathlib import Path

import numpy as np
import pytest

from promql_bench.evaluator import TSDB, Evaluator, Series, _bucket_quantile
from promql_bench.parser import PromQLError, Unsupported, canonical, parse
from promql_bench.prompt import build_prompt
from promql_bench.questions import QUESTIONS
from promql_bench.scoring import consensus_pick, empty_everywhere, run
from promql_bench.worlds import BASE, make_world

ROOT = Path(__file__).resolve().parents[1]


def db_of(*series):
    return TSDB([Series(l, t, v) for l, t, v in series])


T0 = 1000.0
TS = np.arange(0.0, T0 + 1, 15.0)


# ---------------------------------------------------------------- parser ----
def test_grouping_position_and_matcher_order_canonicalise_equal():
    a = canonical(parse('sum by (service) (rate(x{b="2", a="1"}[5m]))'))
    b = canonical(parse('sum(rate(x{a="1",b="2"}[300s])) by (service)'))
    assert a == b


def test_operator_precedence_division_binds_before_comparison():
    node = parse("a / b > 0.9")
    assert node.op == ">" and node.lhs.op == "/"


def test_unknown_function_is_unsupported_not_wrong():
    with pytest.raises(Unsupported):
        parse("holt_winters_pro(x[5m])")


def test_selector_without_name_needs_non_empty_matcher():
    with pytest.raises(PromQLError):
        parse('{job=~".*"}')


# ------------------------------------------------------------- semantics ----
def test_rate_of_steady_counter_is_exact_after_extrapolation():
    db = db_of(({"__name__": "c"}, TS, TS * 1.0))  # one per second
    [(lbl, v)] = Evaluator(db).query("rate(c[5m])", T0 - 10)
    assert lbl == () and v == pytest.approx(1.0)


def test_rate_corrects_counter_reset():
    vals = TS * 2.0
    vals_reset = vals.copy()
    k = len(TS) - 8
    vals_reset[k:] = vals[k:] - vals[k - 1]
    a = db_of(({"__name__": "c"}, TS, vals))
    b = db_of(({"__name__": "c"}, TS, vals_reset))
    ra = Evaluator(a).query("rate(c[5m])", TS[-1])[0][1]
    rb = Evaluator(b).query("rate(c[5m])", TS[-1])[0][1]
    assert ra == pytest.approx(rb)


def test_delta_does_not_correct_counter_reset():
    vals = TS * 2.0
    vals[len(TS) - 8:] -= vals[len(TS) - 9]
    db = db_of(({"__name__": "c"}, TS, vals))
    assert Evaluator(db).query("delta(c[5m])", TS[-1])[0][1] < 0


def test_instant_selector_respects_five_minute_lookback():
    db = db_of(({"__name__": "g"}, np.array([0.0, 15.0]), np.array([1.0, 2.0])))
    ev = Evaluator(db)
    assert ev.query("g", 300.0) == [((("__name__", "g"),), 2.0)]
    assert ev.query("g", 315.0 + 1) == []


def test_histogram_quantile_interpolates_like_prometheus():
    buckets = [(1.0, 50.0), (2.0, 100.0), (math.inf, 100.0)]
    assert _bucket_quantile(0.5, buckets) == pytest.approx(1.0)
    assert _bucket_quantile(0.75, buckets) == pytest.approx(1.5)
    # rank falls in the +Inf bucket: upstream returns the last finite bound
    assert _bucket_quantile(0.99, [(1.0, 10.0), (math.inf, 100.0)]) == 1.0


def test_default_matching_fails_silently_on_extra_label():
    db = db_of(({"__name__": "a", "instance": "x"}, TS, TS * 0 + 10),
               ({"__name__": "m", "instance": "x", "job": "pg"}, TS, TS * 0 + 100))
    ev = Evaluator(db)
    assert ev.query("sum by (instance) (a) / m", T0) == []
    [(lbl, v)] = ev.query("sum by (instance) (a) / on (instance) m", T0)
    assert dict(lbl) == {"instance": "x"} and v == pytest.approx(0.1)


def test_many_to_many_is_an_error():
    db = db_of(({"__name__": "a", "k": "1", "s": "x"}, TS, TS * 0 + 1),
               ({"__name__": "a", "k": "1", "s": "y"}, TS, TS * 0 + 1))
    with pytest.raises(PromQLError):
        Evaluator(db).query("a / ignoring (s) a", T0)


def test_filter_keeps_value_and_bool_returns_indicator():
    db = db_of(({"__name__": "g", "i": "1"}, TS, TS * 0 + 5),
               ({"__name__": "g", "i": "2"}, TS, TS * 0 + 50))
    ev = Evaluator(db)
    assert [v for _, v in ev.query("g > 10", T0)] == [50.0]
    assert sorted(v for _, v in ev.query("g > bool 10", T0)) == [0.0, 1.0]


def test_sum_of_filtered_zeros_is_the_classic_count_bug():
    db = db_of(({"__name__": "up", "job": "a", "instance": "1"}, TS, TS * 0),
               ({"__name__": "up", "job": "a", "instance": "2"}, TS, TS * 0))
    ev = Evaluator(db)
    assert ev.query("count by (job) (up == 0)", T0)[0][1] == 2.0
    assert ev.query("sum by (job) (up == 0)", T0)[0][1] == 0.0


def test_time_function_and_offset():
    db = db_of(({"__name__": "ts"}, TS, TS))
    ev = Evaluator(db)
    assert ev.query("time() - ts", T0)[0][1] == pytest.approx(T0 - TS[-1])
    assert ev.query("ts offset 1m", T0)[0][1] == pytest.approx(TS[TS <= T0 - 60][-1])


# ----------------------------------------------------------- benchmark ------
@pytest.fixture(scope="module")
def worlds():
    return [make_world(1, False), make_world(101, True)]


def test_every_gold_query_runs_and_answers_something(worlds):
    for qid, _, gold in QUESTIONS:
        outs = [run(gold, db) for db in worlds]
        assert all(o.kind == "ok" for o in outs), qid
    nonempty = sum(any(r for r in run(g, db).results) for _, _, g in QUESTIONS for db in worlds)
    assert nonempty >= 50


def test_worlds_are_deterministic():
    a, b = make_world(7, True), make_world(7, True)
    assert len(a.series) == len(b.series)
    assert all(np.array_equal(x.vs, y.vs) for x, y in zip(a.series, b.series))


def test_cpu_modes_sum_to_scrape_interval():
    db = make_world(3, False)
    by_cpu = {}
    for s in db.by_name["node_cpu_seconds_total"]:
        d = dict(s.labels)
        by_cpu.setdefault((d["instance"], d["cpu"]), []).append(np.diff(s.vs))
    for parts in by_cpu.values():
        assert np.allclose(np.sum(parts, axis=0), 15.0)


def test_delta_is_only_caught_by_adversarial_worlds():
    gold = 'sum by (service) (increase(http_requests_total{status="404"}[1h]))'
    bad = 'sum by (service) (delta(http_requests_total{status="404"}[1h]))'
    quiet, noisy = make_world(0, False), make_world(100, True)
    assert run(bad, quiet).same_as(run(gold, quiet))
    assert not run(bad, noisy).same_as(run(gold, noisy))


def test_unit_mixing_is_invisible_to_execution_match():
    """Documented limitation: CPU cores added to memory bytes change the
    ratio by about 1e-9, far below any sensible tolerance."""
    gold = dict((q, g) for q, _, g in QUESTIONS)["q14"]
    bad = ('sum by (namespace, pod) (container_memory_working_set_bytes) / '
           'sum by (namespace, pod) (kube_pod_container_resource_limits)')
    db = make_world(100, True)
    assert run(bad, db).same_as(run(gold, db))


def test_empty_gate_never_flags_a_gold_query(worlds):
    for _, _, gold in QUESTIONS:
        assert not empty_everywhere([run(gold, db) for db in worlds])


def test_gated_consensus_breaks_a_wrong_majority():
    probe = [("w", make_world(1000, False)), ("v", make_world(1100, True))]
    wrong = "sum by (instance) (pg_stat_activity_count) / pg_settings_max_connections"
    right = "sum by (instance) (pg_stat_activity_count) / on (instance) group_left pg_settings_max_connections"
    cands = [wrong, wrong, wrong, right]
    assert consensus_pick(cands, probe) == 0
    assert consensus_pick(cands, probe, gate_empty=True) == 3


# ------------------------------------------------------------- provenance ---
def test_prompt_is_reproducible_and_hides_gold():
    prompt = build_prompt()
    assert (ROOT / "llm" / "prompt.txt").read_text() == prompt
    for _, _, gold in QUESTIONS:
        assert gold not in prompt


def test_samples_reference_the_committed_prompt():
    import hashlib
    meta = json.loads((ROOT / "llm" / "samples.json").read_text())
    digest = hashlib.sha256((ROOT / "llm" / "prompt.txt").read_bytes()).hexdigest()
    assert meta["prompt_sha256"] == digest
    assert len(meta["samples"]) == 5
    assert all(len(s["answers"]) == len(QUESTIONS) for s in meta["samples"])


def test_base_epoch_is_fixed():
    assert BASE == 1_766_000_000.0
