"""Scoring: string match, canonical AST match, execution match, consensus.

Execution signature
-------------------
A query's *signature* on a world is its result at every evaluation time in
``EVAL_OFFSETS``. Two results are equal when they hold the same label sets
(``__name__`` ignored, a scalar treated as a single unlabelled sample) and
every value agrees within ``rtol=1e-6, atol=1e-9`` (NaN equals NaN). Errors
and unsupported constructs produce a distinct, never-equal signature.

Consensus
---------
Self-consistency for code usually votes on outputs. Here candidates are
clustered by their signatures on *unlabelled* probe worlds (generated with
different seeds; no gold query is consulted) and the largest cluster wins.
Ties go to the cluster containing the earliest sample, so the procedure is
deterministic.
"""
from __future__ import annotations

import math
import re
from typing import Dict, List

from .evaluator import Evaluator, drop_name
from .parser import PromQLError, Unsupported, canonical, parse
from .worlds import eval_times

RTOL, ATOL = 1e-6, 1e-9


def normalise_ws(q: str) -> str:
    q = re.sub(r"\s+", " ", q.strip())
    q = re.sub(r"\s*([(){}\[\],=!~<>*/+-])\s*", r"\1", q)
    return q.replace("'", '"')


def canonical_or_none(q: str):
    try:
        return canonical(parse(q))
    except (PromQLError, Unsupported):
        return None


def _normalise_result(res):
    if isinstance(res, float):
        return {(): res}
    if isinstance(res, str):
        return {(("__string__", res),): 0.0}
    out = {}
    for lbl, v in res:
        k = drop_name(lbl)
        if k in out:  # same labels after dropping the name: keep both distinct
            k = k + (("__dup__", str(len(out))),)
        out[k] = v
    return out


def results_equal(a, b) -> bool:
    if set(a) != set(b):
        return False
    for k in a:
        x, y = a[k], b[k]
        if math.isnan(x) and math.isnan(y):
            continue
        if math.isinf(x) or math.isinf(y):
            if x != y:
                return False
            continue
        if not math.isclose(x, y, rel_tol=RTOL, abs_tol=ATOL):
            return False
    return True


class Outcome:
    """Signature of one query on one world."""

    __slots__ = ("kind", "results", "error")

    def __init__(self, kind, results=None, error=None):
        self.kind = kind  # "ok", "error", "unsupported"
        self.results = results
        self.error = error

    def same_as(self, other: "Outcome", relaxed: bool = False) -> bool:
        if self.kind != "ok" or other.kind != "ok":
            return False
        a_res, b_res = self.results, other.results
        if relaxed:
            a_res, b_res = _strip_constant(a_res), _strip_constant(b_res)
        return all(results_equal(a, b) for a, b in zip(a_res, b_res))


def _strip_constant(results):
    """Drop labels that carry the same value on every sample of every
    evaluation step (for example ``job="orchestrator"``). Used by the
    relaxed judge, which forgives cosmetic label differences."""
    values = {}
    for res in results:
        for lbl in res:
            for k, v in lbl:
                values.setdefault(k, set()).add(v)
    present_everywhere = {k for k in values
                          if all(all(k in dict(l) for l in res) for res in results)}
    const = {k for k, vs in values.items() if len(vs) == 1 and k in present_everywhere}
    out = []
    for res in results:
        new = {}
        for lbl, v in res.items():
            new[tuple(kv for kv in lbl if kv[0] not in const)] = v
        out.append(new)
    return out


def run(query: str, db) -> Outcome:
    ev = Evaluator(db)
    try:
        ast = parse(query)
        res = [_normalise_result(ev.eval(ast, t)) for t in eval_times()]
        return Outcome("ok", res)
    except Unsupported as exc:
        return Outcome("unsupported", error=str(exc))
    except (PromQLError, ValueError, TypeError, IndexError, ZeroDivisionError, StopIteration) as exc:
        return Outcome("error", error=f"{type(exc).__name__}: {exc}")


def exec_match(query: str, gold: str, worlds, gold_cache: Dict = None) -> Dict[str, bool]:
    """Per-world execution match against the gold query."""
    out = {}
    for name, db in worlds:
        g = gold_cache[(gold, name)] if gold_cache is not None else run(gold, db)
        out[name] = run(query, db).same_as(g)
    return out


def empty_everywhere(outcomes) -> bool:
    """True when a query ran on every probe world and returned no sample at
    any evaluation step. A dashboard query that is silent in every world we
    can imagine is far more likely to be a matching bug than an answer."""
    return all(o.kind == "ok" and all(len(r) == 0 for r in o.results) for o in outcomes)


def consensus_pick(candidates: List[str], probe_worlds, gate_empty: bool = False) -> int:
    """Index of the candidate chosen by execution-signature voting.

    With ``gate_empty=True`` candidates that are empty on every probe world
    are excluded from the vote, unless every candidate is."""
    outcomes = [[run(c, db) for _, db in probe_worlds] for c in candidates]
    n = len(candidates)
    eligible = [all(o.kind == "ok" for o in outs) for outs in outcomes]
    if gate_empty:
        gated = [e and not empty_everywhere(outs) for e, outs in zip(eligible, outcomes)]
        if any(gated):
            eligible = gated
    support = []
    for i in range(n):
        if not eligible[i]:
            support.append(-1)  # never vote for a query that fails or is gated out
            continue
        votes = sum(eligible[j] and all(outcomes[i][w].same_as(outcomes[j][w]) for w in range(len(probe_worlds)))
                    for j in range(n))
        support.append(votes)
    best = max(support)
    return support.index(best)
