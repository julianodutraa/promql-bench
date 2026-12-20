"""Instant-query evaluator for the PromQL subset in :mod:`promql_bench.parser`.

Semantics follow upstream Prometheus where it matters for equivalence:

* instant selectors use a 5 minute lookback and return the newest sample;
* range selectors are left-open, ``(t - range, t]``;
* ``rate``/``increase``/``delta`` use Prometheus' extrapolation rules,
  including counter-reset correction and the "extrapolate to zero" clamp;
* ``histogram_quantile`` implements the upstream bucket interpolation;
* arithmetic and ``bool`` comparisons drop ``__name__``, filters keep it;
* one-to-one matching fails on duplicate right-hand keys, as upstream does.

Values are returned as one of: ``float`` (scalar), ``str`` (string) or a
``list`` of ``(labels, value)`` pairs where ``labels`` is a sorted tuple of
``(name, value)`` items (an instant vector).
"""
from __future__ import annotations

import math
import re
from collections import defaultdict
from typing import Dict, List, Tuple

import numpy as np

from .parser import (
    Aggregate, Binary, Call, MatrixSelector, NumberLit, PromQLError, StringLit,
    Subquery, Unary, Unsupported, VectorSelector, parse,
)

LOOKBACK = 300.0
DEFAULT_SUBQUERY_STEP = 60.0

Labels = Tuple[Tuple[str, str], ...]


def _labels(d: Dict[str, str]) -> Labels:
    return tuple(sorted(d.items()))


def drop_name(lbl: Labels) -> Labels:
    return tuple(kv for kv in lbl if kv[0] != "__name__")


class Series:
    __slots__ = ("labels", "ts", "vs")

    def __init__(self, labels: Dict[str, str], ts, vs):
        self.labels = _labels(labels)
        self.ts = np.asarray(ts, dtype=float)
        self.vs = np.asarray(vs, dtype=float)


class TSDB:
    """In-memory store of float series with a name index."""

    def __init__(self, series: List[Series]):
        self.series = series
        self.by_name: Dict[str, List[Series]] = defaultdict(list)
        for s in series:
            self.by_name[dict(s.labels).get("__name__", "")].append(s)

    def select(self, sel: VectorSelector) -> List[Series]:
        pool = self.by_name.get(sel.name, []) if sel.name else self.series
        out = []
        for s in pool:
            d = dict(s.labels)
            if all(_match(d.get(l, ""), op, v) for l, op, v in sel.matchers):
                out.append(s)
        return out


_regex_cache: Dict[str, re.Pattern] = {}


def _match(actual: str, op: str, val: str) -> bool:
    if op == "=":
        return actual == val
    if op == "!=":
        return actual != val
    pat = _regex_cache.get(val)
    if pat is None:
        try:
            pat = re.compile(val)
        except re.error as exc:  # invalid RE2 / Python regex
            raise PromQLError(f"bad regex {val!r}: {exc}")
        _regex_cache[val] = pat
    hit = pat.fullmatch(actual) is not None
    return hit if op == "=~" else not hit


# ---------------------------------------------------------------------------
# Range helpers
# ---------------------------------------------------------------------------
def _window(s: Series, start: float, end: float):
    lo = np.searchsorted(s.ts, start, side="right")
    hi = np.searchsorted(s.ts, end, side="right")
    return s.ts[lo:hi], s.vs[lo:hi]


def _extrapolated(ts, vs, start, end, is_counter, is_rate):
    if len(ts) < 2:
        return None
    result = vs[-1] - vs[0]
    if is_counter:
        drops = vs[1:] < vs[:-1]
        result += float(np.sum(vs[:-1][drops]))
    dur_start = ts[0] - start
    dur_end = end - ts[-1]
    sampled = ts[-1] - ts[0]
    avg_step = sampled / (len(ts) - 1)
    if is_counter and result > 0 and vs[0] >= 0:
        dur_zero = sampled * (vs[0] / result)
        if dur_zero < dur_start:
            dur_start = dur_zero
    threshold = avg_step * 1.1
    interval = sampled
    interval += dur_start if dur_start < threshold else avg_step / 2
    interval += dur_end if dur_end < threshold else avg_step / 2
    result = result * (interval / sampled)
    if is_rate:
        result /= (end - start)
    return float(result)


def _bucket_quantile(q: float, buckets: List[Tuple[float, float]]) -> float:
    if math.isnan(q):
        return math.nan
    if q < 0:
        return -math.inf
    if q > 1:
        return math.inf
    buckets = sorted(buckets)
    if not buckets or not math.isinf(buckets[-1][0]):
        return math.nan
    # enforce monotonic cumulative counts (upstream "ensureMonotonic")
    fixed, running = [], -math.inf
    for ub, c in buckets:
        running = max(running, c)
        fixed.append((ub, running))
    buckets = fixed
    if len(buckets) < 2:
        return math.nan
    observations = buckets[-1][1]
    if observations == 0:
        return math.nan
    rank = q * observations
    b = next(i for i, (_, c) in enumerate(buckets) if c >= rank)
    if b == len(buckets) - 1:
        return buckets[-2][0]
    if b == 0 and buckets[0][0] <= 0:
        return buckets[0][0]
    start, end, count = 0.0, buckets[b][0], buckets[b][1]
    if b > 0:
        start = buckets[b - 1][0]
        count -= buckets[b - 1][1]
        rank -= buckets[b - 1][1]
    return start + (end - start) * (rank / count)


# ---------------------------------------------------------------------------
# Evaluator
# ---------------------------------------------------------------------------
class Evaluator:
    def __init__(self, db: TSDB):
        self.db = db

    def query(self, src: str, t: float):
        return self.eval(parse(src), t)

    # dispatch --------------------------------------------------------------
    def eval(self, node, t):
        if isinstance(node, NumberLit):
            return node.value
        if isinstance(node, StringLit):
            return node.value
        if isinstance(node, VectorSelector):
            return self._instant(node, t)
        if isinstance(node, MatrixSelector):
            raise PromQLError("range vector cannot be the result of an instant query")
        if isinstance(node, Subquery):
            raise PromQLError("subquery result must be passed to a range function")
        if isinstance(node, Call):
            return self._call(node, t)
        if isinstance(node, Aggregate):
            return self._aggregate(node, t)
        if isinstance(node, Unary):
            v = self.eval(node.expr, t)
            if isinstance(v, float):
                return -v
            return [(drop_name(l), -x) for l, x in v]
        if isinstance(node, Binary):
            return self._binary(node, t)
        raise Unsupported(type(node).__name__)

    def _instant(self, sel: VectorSelector, t):
        out = []
        ref = t - sel.offset
        for s in self.db.select(sel):
            i = np.searchsorted(s.ts, ref, side="right") - 1
            if i >= 0 and s.ts[i] > ref - LOOKBACK:
                out.append((s.labels, float(s.vs[i])))
        return out

    def _range(self, node, t):
        """Return list of (labels, ts, vs) and the [start, end] window."""
        if isinstance(node, MatrixSelector):
            end = t - node.selector.offset
            start = end - node.range
            out = []
            for s in self.db.select(node.selector):
                ts, vs = _window(s, start, end)
                if len(ts):
                    out.append((s.labels, ts, vs))
            return out, start, end
        if isinstance(node, Subquery):
            step = node.step or DEFAULT_SUBQUERY_STEP
            end = t - node.offset
            start = end - node.range
            first = math.floor(start / step) * step
            if first <= start:
                first += step
            acc: Dict[Labels, Tuple[list, list]] = {}
            k = first
            while k <= end + 1e-9:
                val = self.eval(node.expr, k)
                if isinstance(val, float):
                    val = [((), val)]
                for lbl, x in val:
                    ts, vs = acc.setdefault(lbl, ([], []))
                    ts.append(k)
                    vs.append(x)
                k += step
            out = [(l, np.array(a), np.array(b)) for l, (a, b) in acc.items()]
            return out, start, end
        raise PromQLError("expected range vector argument")

    # functions -------------------------------------------------------------
    def _call(self, node: Call, t):
        f, args = node.func, node.args
        if f == "time":
            return float(t)
        if f in ("rate", "increase", "delta"):
            rng, start, end = self._range(args[0], t)
            out = []
            for lbl, ts, vs in rng:
                v = _extrapolated(ts, vs, start, end, f != "delta", f == "rate")
                if v is not None:
                    out.append((drop_name(lbl), v))
            return out
        if f in ("irate", "idelta"):
            rng, _, _ = self._range(args[0], t)
            out = []
            for lbl, ts, vs in rng:
                if len(ts) < 2:
                    continue
                d = vs[-1] - vs[-2]
                if f == "irate":
                    if vs[-1] < vs[-2]:
                        d = vs[-1]
                    d /= (ts[-1] - ts[-2])
                out.append((drop_name(lbl), float(d)))
            return out
        if f in ("deriv", "predict_linear"):
            rng, _, _ = self._range(args[0], t)
            horizon = self._scalar(args[1], t) if f == "predict_linear" else 0.0
            out = []
            for lbl, ts, vs in rng:
                if len(ts) < 2:
                    continue
                x = ts - t
                slope, intercept = np.polyfit(x, vs, 1)
                val = slope if f == "deriv" else intercept + slope * horizon
                out.append((drop_name(lbl), float(val)))
            return out
        if f.endswith("_over_time") or f in ("changes", "resets"):
            q = None
            rarg = args[0]
            if f == "quantile_over_time":
                q = self._scalar(args[0], t)
                rarg = args[1]
            rng, _, _ = self._range(rarg, t)
            out = []
            for lbl, ts, vs in rng:
                out.append((drop_name(lbl) if f != "last_over_time" else lbl,
                            self._over_time(f, vs, q)))
            return out
        if f == "histogram_quantile":
            q = self._scalar(args[0], t)
            vec = self._vector(args[1], t)
            groups: Dict[Labels, list] = defaultdict(list)
            for lbl, v in vec:
                d = dict(lbl)
                if "le" not in d:
                    continue
                le = float(d.pop("le").replace("+Inf", "inf"))
                d.pop("__name__", None)
                groups[_labels(d)].append((le, v))
            return [(lbl, _bucket_quantile(q, b)) for lbl, b in groups.items()]
        if f in ("abs", "ceil", "floor", "sqrt", "exp", "ln", "log2", "log10", "round"):
            vec = self._vector(args[0], t)
            fn = {"abs": abs, "ceil": math.ceil, "floor": math.floor,
                  "sqrt": lambda x: math.sqrt(x) if x >= 0 else math.nan,
                  "exp": math.exp, "ln": lambda x: math.log(x) if x > 0 else (-math.inf if x == 0 else math.nan),
                  "log2": lambda x: math.log2(x) if x > 0 else (-math.inf if x == 0 else math.nan),
                  "log10": lambda x: math.log10(x) if x > 0 else (-math.inf if x == 0 else math.nan)}.get(f)
            if f == "round":
                to = self._scalar(args[1], t) if len(args) > 1 else 1.0
                fn = lambda x: math.floor(x / to + 0.5) * to
            return [(drop_name(l), float(fn(v))) for l, v in vec]
        if f in ("clamp_min", "clamp_max", "clamp"):
            vec = self._vector(args[0], t)
            if f == "clamp":
                lo, hi = self._scalar(args[1], t), self._scalar(args[2], t)
            elif f == "clamp_min":
                lo, hi = self._scalar(args[1], t), math.inf
            else:
                lo, hi = -math.inf, self._scalar(args[1], t)
            return [(drop_name(l), min(max(v, lo), hi)) for l, v in vec]
        if f in ("sort", "sort_desc"):
            vec = self._vector(args[0], t)
            return sorted(vec, key=lambda lv: lv[1], reverse=(f == "sort_desc"))
        if f == "vector":
            return [((), self._scalar(args[0], t))]
        if f == "scalar":
            vec = self._vector(args[0], t)
            return float(vec[0][1]) if len(vec) == 1 else math.nan
        if f == "absent":
            vec = self._vector(args[0], t)
            if vec:
                return []
            lbl = {}
            if isinstance(args[0], VectorSelector):
                lbl = {l: v for l, op, v in args[0].matchers if op == "="}
            return [(_labels(lbl), 1.0)]
        if f == "timestamp":
            if not isinstance(args[0], VectorSelector):
                raise Unsupported("timestamp() of non-selector")
            out = []
            ref = t - args[0].offset
            for s in self.db.select(args[0]):
                i = np.searchsorted(s.ts, ref, side="right") - 1
                if i >= 0 and s.ts[i] > ref - LOOKBACK:
                    out.append((drop_name(s.labels), float(s.ts[i])))
            return out
        raise Unsupported(f"function {f}")

    @staticmethod
    def _over_time(f, vs, q):
        if f == "avg_over_time":
            return float(np.mean(vs))
        if f == "min_over_time":
            return float(np.min(vs))
        if f == "max_over_time":
            return float(np.max(vs))
        if f == "sum_over_time":
            return float(np.sum(vs))
        if f == "count_over_time":
            return float(len(vs))
        if f == "last_over_time":
            return float(vs[-1])
        if f == "present_over_time":
            return 1.0
        if f == "stddev_over_time":
            return float(np.std(vs))
        if f == "quantile_over_time":
            return float(np.quantile(vs, q)) if 0 <= q <= 1 else (math.inf if q > 1 else -math.inf)
        if f == "changes":
            return float(np.sum(vs[1:] != vs[:-1]))
        if f == "resets":
            return float(np.sum(vs[1:] < vs[:-1]))
        raise Unsupported(f)

    def _scalar(self, node, t) -> float:
        v = self.eval(node, t)
        if not isinstance(v, float):
            raise PromQLError("expected scalar")
        return v

    def _vector(self, node, t):
        v = self.eval(node, t)
        if not isinstance(v, list):
            raise PromQLError("expected instant vector")
        return v

    # aggregation -----------------------------------------------------------
    def _aggregate(self, node: Aggregate, t):
        vec = self._vector(node.expr, t)
        param = self.eval(node.param, t) if node.param is not None else None

        def key(lbl: Labels) -> Labels:
            if node.without:
                drop = set(node.grouping) | {"__name__"}
                return tuple(kv for kv in lbl if kv[0] not in drop)
            keep = set(node.grouping)
            return tuple(kv for kv in lbl if kv[0] in keep)

        groups: Dict[Labels, list] = defaultdict(list)
        order: List[Labels] = []
        for lbl, v in vec:
            k = key(lbl)
            if k not in groups:
                order.append(k)
            groups[k].append((lbl, v))
        op = node.op
        out = []
        for k in order:
            items = groups[k]
            vals = np.array([v for _, v in items], dtype=float)
            if op in ("topk", "bottomk"):
                n = int(param)
                if n < 1:
                    continue
                srt = sorted(items, key=lambda lv: (-lv[1] if op == "topk" else lv[1]))
                out.extend(srt[:n])
                continue
            if op == "sum":
                val = float(np.sum(vals))
            elif op == "avg":
                val = float(np.mean(vals))
            elif op == "min":
                val = float(np.min(vals))
            elif op == "max":
                val = float(np.max(vals))
            elif op == "count":
                val = float(len(vals))
            elif op == "group":
                val = 1.0
            elif op == "stddev":
                val = float(np.std(vals))
            elif op == "stdvar":
                val = float(np.var(vals))
            elif op == "quantile":
                val = float(np.quantile(vals, param))
            else:
                raise Unsupported(op)
            out.append((k, val))
        return out

    # binary operators ------------------------------------------------------
    def _binary(self, node: Binary, t):
        lhs = self.eval(node.lhs, t)
        rhs = self.eval(node.rhs, t)
        op = node.op
        ls, rs = isinstance(lhs, float), isinstance(rhs, float)
        if op in ("and", "or", "unless"):
            if ls or rs:
                raise PromQLError("set operator requires vectors")
            return self._set_op(node, lhs, rhs)
        if ls and rs:
            if op in ("==", "!=", ">", "<", ">=", "<=") and not node.return_bool:
                raise PromQLError("comparison between scalars must use bool")
            return _apply(op, lhs, rhs)
        if ls or rs:
            vec, sc = (rhs, lhs) if ls else (lhs, rhs)
            out = []
            for lbl, v in vec:
                a, b = (sc, v) if ls else (v, sc)
                r = _apply(op, a, b)
                if op in ("==", "!=", ">", "<", ">=", "<="):
                    if node.return_bool:
                        out.append((drop_name(lbl), r))
                    elif r:
                        out.append((lbl, v))
                else:
                    out.append((drop_name(lbl), r))
            return out
        return self._vector_binary(node, lhs, rhs)

    def _match_key(self, m, lbl: Labels) -> Labels:
        if m.on:
            keep = set(m.labels)
            return tuple(kv for kv in lbl if kv[0] in keep)
        drop = set(m.labels) | {"__name__"}
        return tuple(kv for kv in lbl if kv[0] not in drop)

    def _set_op(self, node, lhs, rhs):
        m = node.matching
        rkeys = {self._match_key(m, l) for l, _ in rhs}
        if node.op == "and":
            return [(l, v) for l, v in lhs if self._match_key(m, l) in rkeys]
        if node.op == "unless":
            return [(l, v) for l, v in lhs if self._match_key(m, l) not in rkeys]
        lkeys = {self._match_key(m, l) for l, _ in lhs}
        return list(lhs) + [(l, v) for l, v in rhs if self._match_key(m, l) not in lkeys]

    def _vector_binary(self, node: Binary, lhs, rhs):
        m, op = node.matching, node.op
        is_cmp = op in ("==", "!=", ">", "<", ">=", "<=")
        if m.card == "one-to-many":
            one, many, swap = lhs, rhs, True
        else:
            one, many, swap = rhs, lhs, False
        index: Dict[Labels, Tuple[Labels, float]] = {}
        for lbl, v in one:
            k = self._match_key(m, lbl)
            if k in index:
                raise PromQLError("many-to-many matching not allowed: duplicate series on the 'one' side")
            index[k] = (lbl, v)
        out, seen = [], set()
        for lbl, v in many:
            k = self._match_key(m, lbl)
            if k not in index:
                continue
            olbl, ov = index[k]
            a, b = (ov, v) if swap else (v, ov)
            r = _apply(op, a, b)
            if is_cmp and not node.return_bool:
                if not r:
                    continue
                r = a  # filter keeps the left-hand value
            # result labels (upstream resultMetric)
            res = dict(lbl)
            if (not is_cmp) or node.return_bool:
                res.pop("__name__", None)
            if m.card == "one-to-one":
                if m.on:
                    res = {kk: vv for kk, vv in res.items() if kk in set(m.labels)}
                else:
                    for kk in m.labels:
                        res.pop(kk, None)
            else:
                od = dict(olbl)
                for inc in m.include:
                    if inc in od:
                        res[inc] = od[inc]
                    else:
                        res.pop(inc, None)
            rl = _labels(res)
            if m.card == "one-to-one":
                if k in seen:
                    raise PromQLError("many-to-many matching not allowed: duplicate series on the left side")
                seen.add(k)
            if rl in {x for x, _ in out}:
                raise PromQLError("vector cannot contain metrics with the same labelset")
            out.append((rl, float(r)))
        return out


def _apply(op, a, b) -> float:
    if op == "+":
        return a + b
    if op == "-":
        return a - b
    if op == "*":
        return a * b
    if op == "/":
        if b == 0:
            return math.nan if a == 0 or math.isnan(a) else math.copysign(math.inf, a) * (1 if not math.copysign(1, b) < 0 else -1)
        return a / b
    if op == "%":
        return math.fmod(a, b) if b != 0 else math.nan
    if op == "^":
        try:
            return float(a ** b)
        except (OverflowError, ZeroDivisionError):
            return math.inf
    if op == "atan2":
        return math.atan2(a, b)
    cmp = {"==": a == b, "!=": a != b, ">": a > b, "<": a < b, ">=": a >= b, "<=": a <= b}
    if op in cmp:
        return 1.0 if cmp[op] else 0.0
    raise Unsupported(op)
