"""A recursive descent parser for a practical subset of PromQL.

The subset covers what operators write for dashboards and alerts on service,
node, Kafka, Kubernetes and Postgres metrics: selectors with all four matcher
types, range selectors, subqueries, offsets, the common aggregations (with
``by``/``without`` before or after the arguments), the usual range and instant
functions, arithmetic, comparisons (with ``bool``), set operators and vector
matching (``on``/``ignoring``/``group_left``/``group_right``).

Anything outside the subset raises :class:`Unsupported`, which the scorer
reports separately from a wrong answer so that evaluator coverage is never
silently confused with model quality.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import List, Optional, Tuple


class PromQLError(Exception):
    """Syntax or semantic error that real Prometheus would also reject."""


class Unsupported(Exception):
    """Valid PromQL that this evaluator does not implement."""


AGGREGATIONS = {
    "sum", "avg", "min", "max", "count", "stddev", "stdvar", "group",
    "topk", "bottomk", "quantile",
}
PARAM_AGGREGATIONS = {"topk", "bottomk", "quantile"}

FUNCTIONS = {
    # range-vector functions
    "rate", "irate", "increase", "delta", "idelta", "deriv", "predict_linear",
    "avg_over_time", "min_over_time", "max_over_time", "sum_over_time",
    "count_over_time", "last_over_time", "quantile_over_time",
    "stddev_over_time", "changes", "resets", "present_over_time",
    # instant-vector and scalar functions
    "abs", "ceil", "floor", "round", "sqrt", "exp", "ln", "log2", "log10",
    "clamp", "clamp_min", "clamp_max", "histogram_quantile", "sort",
    "sort_desc", "time", "vector", "scalar", "absent", "timestamp",
}

_TOKEN_RE = re.compile(
    r"""
    (?P<WS>\s+)
  | (?P<DURATION>\d+(?:ms|[smhdwy])(?:\d+(?:ms|[smhdwy]))*)
  | (?P<NUMBER>(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?|0x[0-9a-fA-F]+)
  | (?P<STRING>"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`[^`]*`)
  | (?P<IDENT>[a-zA-Z_][a-zA-Z0-9_:]*)
  | (?P<OP>=~|!~|!=|==|>=|<=|[-+*/%^<>=])
  | (?P<PUNCT>[(){}\[\],:])
    """,
    re.VERBOSE,
)

_DURATION_UNITS = {"ms": 0.001, "s": 1, "m": 60, "h": 3600, "d": 86400,
                   "w": 604800, "y": 31536000}


def parse_duration(text: str) -> float:
    total = 0.0
    for num, unit in re.findall(r"(\d+)(ms|[smhdwy])", text):
        total += int(num) * _DURATION_UNITS[unit]
    return total


@dataclass
class Token:
    kind: str
    text: str
    pos: int


def tokenize(src: str) -> List[Token]:
    tokens: List[Token] = []
    pos = 0
    while pos < len(src):
        m = _TOKEN_RE.match(src, pos)
        if not m:
            raise PromQLError(f"unexpected character {src[pos]!r} at {pos}")
        kind = m.lastgroup
        if kind != "WS":
            tokens.append(Token(kind, m.group(), pos))
        pos = m.end()
    tokens.append(Token("EOF", "", pos))
    return tokens


# --------------------------------------------------------------------------
# AST
# --------------------------------------------------------------------------
@dataclass
class NumberLit:
    value: float


@dataclass
class StringLit:
    value: str


@dataclass
class VectorSelector:
    name: Optional[str]
    matchers: List[Tuple[str, str, str]] = field(default_factory=list)
    offset: float = 0.0


@dataclass
class MatrixSelector:
    selector: VectorSelector
    range: float


@dataclass
class Subquery:
    expr: object
    range: float
    step: Optional[float]
    offset: float = 0.0


@dataclass
class Call:
    func: str
    args: list


@dataclass
class Aggregate:
    op: str
    expr: object
    param: object = None
    grouping: List[str] = field(default_factory=list)
    without: bool = False
    has_grouping: bool = False


@dataclass
class VectorMatching:
    on: bool = False
    labels: List[str] = field(default_factory=list)
    card: str = "one-to-one"  # one-to-one, many-to-one, one-to-many
    include: List[str] = field(default_factory=list)
    explicit: bool = False


@dataclass
class Binary:
    op: str
    lhs: object
    rhs: object
    return_bool: bool = False
    matching: VectorMatching = field(default_factory=VectorMatching)


@dataclass
class Unary:
    op: str
    expr: object


COMPARISONS = {"==", "!=", ">", "<", ">=", "<="}
SET_OPS = {"and", "or", "unless"}


class Parser:
    def __init__(self, src: str):
        self.src = src
        self.toks = tokenize(src)
        self.i = 0

    # token helpers ---------------------------------------------------------
    def peek(self, k: int = 0) -> Token:
        return self.toks[min(self.i + k, len(self.toks) - 1)]

    def next(self) -> Token:
        tok = self.toks[self.i]
        self.i += 1
        return tok

    def accept(self, text: str) -> bool:
        if self.peek().text == text and self.peek().kind != "STRING":
            self.i += 1
            return True
        return False

    def expect(self, text: str) -> Token:
        tok = self.next()
        if tok.text != text or tok.kind == "STRING":
            raise PromQLError(f"expected {text!r} at {tok.pos}, got {tok.text!r}")
        return tok

    # entry -----------------------------------------------------------------
    def parse(self):
        node = self.parse_or()
        if self.peek().kind != "EOF":
            tok = self.peek()
            raise PromQLError(f"unexpected token {tok.text!r} at {tok.pos}")
        return node

    # binary levels ---------------------------------------------------------
    def _binary_level(self, ops, sub):
        lhs = sub()
        while True:
            tok = self.peek()
            if tok.kind in ("OP", "IDENT") and tok.text in ops:
                self.next()
                return_bool = False
                if tok.text in COMPARISONS and self.peek().text == "bool":
                    self.next()
                    return_bool = True
                matching = self.parse_matching()
                rhs = sub()
                lhs = Binary(tok.text, lhs, rhs, return_bool, matching)
            else:
                return lhs

    def parse_or(self):
        return self._binary_level({"or"}, self.parse_and)

    def parse_and(self):
        return self._binary_level({"and", "unless"}, self.parse_cmp)

    def parse_cmp(self):
        return self._binary_level(COMPARISONS, self.parse_add)

    def parse_add(self):
        return self._binary_level({"+", "-"}, self.parse_mul)

    def parse_mul(self):
        return self._binary_level({"*", "/", "%", "atan2"}, self.parse_pow)

    def parse_pow(self):
        lhs = self.parse_unary()
        if self.peek().text == "^":
            self.next()
            matching = self.parse_matching()
            rhs = self.parse_pow()  # right associative
            return Binary("^", lhs, rhs, False, matching)
        return lhs

    def parse_unary(self):
        if self.peek().text in ("-", "+") and self.peek().kind == "OP":
            op = self.next().text
            expr = self.parse_unary()
            if isinstance(expr, NumberLit):
                return NumberLit(-expr.value if op == "-" else expr.value)
            return Unary(op, expr) if op == "-" else expr
        return self.parse_postfix()

    def parse_matching(self) -> VectorMatching:
        m = VectorMatching()
        if self.peek().text in ("on", "ignoring") and self.peek(1).text == "(":
            m.on = self.next().text == "on"
            m.labels = self.parse_label_list()
            m.explicit = True
        if self.peek().text in ("group_left", "group_right"):
            kind = self.next().text
            m.card = "many-to-one" if kind == "group_left" else "one-to-many"
            if self.peek().text == "(":
                m.include = self.parse_label_list()
        return m

    def parse_label_list(self) -> List[str]:
        self.expect("(")
        labels: List[str] = []
        while not self.accept(")"):
            tok = self.next()
            if tok.kind != "IDENT":
                raise PromQLError(f"expected label name at {tok.pos}")
            labels.append(tok.text)
            if not self.accept(","):
                self.expect(")")
                break
        return labels

    # postfix: [range], [range:step], offset -------------------------------
    def parse_postfix(self):
        node = self.parse_primary()
        while True:
            if self.peek().text == "[":
                self.next()
                rng_tok = self.next()
                if rng_tok.kind != "DURATION":
                    raise PromQLError(f"expected duration at {rng_tok.pos}")
                rng = parse_duration(rng_tok.text)
                if self.accept(":"):
                    step = None
                    if self.peek().kind == "DURATION":
                        step = parse_duration(self.next().text)
                    self.expect("]")
                    node = Subquery(node, rng, step)
                else:
                    self.expect("]")
                    if not isinstance(node, VectorSelector):
                        raise PromQLError("range selector needs a vector selector; use a subquery")
                    node = MatrixSelector(node, rng)
            elif self.peek().text == "offset":
                self.next()
                neg = self.accept("-")
                tok = self.next()
                if tok.kind != "DURATION":
                    raise PromQLError(f"expected duration after offset at {tok.pos}")
                off = parse_duration(tok.text) * (-1 if neg else 1)
                target = node.selector if isinstance(node, MatrixSelector) else node
                if not isinstance(target, (VectorSelector, Subquery)):
                    raise PromQLError("offset applies to selectors and subqueries")
                target.offset = off
            elif self.peek().text == "@":
                raise Unsupported("@ modifier")
            else:
                return node

    # primaries -------------------------------------------------------------
    def parse_primary(self):
        tok = self.peek()
        if tok.kind == "NUMBER":
            self.next()
            return NumberLit(float(int(tok.text, 16)) if tok.text.startswith("0x") else float(tok.text))
        if tok.kind == "STRING":
            self.next()
            return StringLit(_unquote(tok.text))
        if tok.text == "(":
            self.next()
            node = self.parse_or()
            self.expect(")")
            return node
        if tok.text == "{":
            return self.parse_selector(None)
        if tok.kind == "IDENT":
            name = tok.text
            low = name.lower()
            if low in ("inf", "nan"):
                self.next()
                return NumberLit(float(low))
            if name in AGGREGATIONS and self.peek(1).text in ("(", "by", "without"):
                return self.parse_aggregate()
            if self.peek(1).text == "(":
                if name not in FUNCTIONS:
                    raise Unsupported(f"function {name}")
                self.next()
                self.expect("(")
                args = []
                if not self.accept(")"):
                    while True:
                        args.append(self.parse_or())
                        if self.accept(")"):
                            break
                        self.expect(",")
                return Call(name, args)
            self.next()
            return self.parse_selector(name)
        raise PromQLError(f"unexpected token {tok.text!r} at {tok.pos}")

    def parse_selector(self, name: Optional[str]) -> VectorSelector:
        matchers: List[Tuple[str, str, str]] = []
        if self.accept("{"):
            while not self.accept("}"):
                lab = self.next()
                if lab.kind not in ("IDENT", "STRING"):
                    raise PromQLError(f"expected label name at {lab.pos}")
                op = self.next()
                if op.text not in ("=", "!=", "=~", "!~"):
                    raise PromQLError(f"bad matcher operator {op.text!r}")
                val = self.next()
                if val.kind != "STRING":
                    raise PromQLError(f"expected quoted value at {val.pos}")
                lname = _unquote(lab.text) if lab.kind == "STRING" else lab.text
                matchers.append((lname, op.text, _unquote(val.text)))
                if not self.accept(","):
                    self.expect("}")
                    break
        if name is None:
            names = [m for m in matchers if m[0] == "__name__" and m[1] == "="]
            if names:
                name = names[0][2]
                matchers = [m for m in matchers if m is not names[0]]
        if name is None and not any(m[1] in ("=", "=~") and not _matches_empty(m) for m in matchers):
            raise PromQLError("vector selector must contain a non-empty matcher")
        return VectorSelector(name, matchers)

    def parse_aggregate(self) -> Aggregate:
        op = self.next().text
        agg = Aggregate(op, None)
        if self.peek().text in ("by", "without"):
            agg.without = self.next().text == "without"
            agg.grouping = self.parse_label_list()
            agg.has_grouping = True
        self.expect("(")
        if op in PARAM_AGGREGATIONS:
            agg.param = self.parse_or()
            self.expect(",")
        agg.expr = self.parse_or()
        self.expect(")")
        if not agg.has_grouping and self.peek().text in ("by", "without"):
            agg.without = self.next().text == "without"
            agg.grouping = self.parse_label_list()
            agg.has_grouping = True
        return agg


def _matches_empty(m) -> bool:
    _, op, val = m
    if op == "=":
        return val == ""
    if op == "=~":
        return re.fullmatch(val, "") is not None
    return True


def _unquote(text: str) -> str:
    if text[0] == "`":
        return text[1:-1]
    body = text[1:-1]
    return bytes(body, "utf-8").decode("unicode_escape") if "\\" in body else body


def parse(src: str):
    """Parse a PromQL expression into an AST."""
    return Parser(src).parse()


# --------------------------------------------------------------------------
# Canonical printing, used for the "normalised string match" metric
# --------------------------------------------------------------------------
def _dur(seconds: float) -> str:
    s = int(seconds)
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if s % size == 0 and s >= size:
            return f"{s // size}{unit}"
    return f"{s}s"


def canonical(node) -> str:
    """Deterministic rendering: sorted matchers and grouping labels, fully
    parenthesised binaries, grouping always placed before the arguments."""
    if isinstance(node, NumberLit):
        v = node.value
        return repr(v) if v != int(v) or abs(v) > 1e15 else str(int(v))
    if isinstance(node, StringLit):
        return '"' + node.value + '"'
    if isinstance(node, VectorSelector):
        ms = sorted(node.matchers)
        inner = ",".join(f'{l}{o}"{v}"' for l, o, v in ms)
        out = (node.name or "") + ("{" + inner + "}" if ms or not node.name else "")
        return out + (f" offset {_dur(node.offset)}" if node.offset else "")
    if isinstance(node, MatrixSelector):
        sel = node.selector
        base = canonical(VectorSelector(sel.name, sel.matchers))
        return base + f"[{_dur(node.range)}]" + (f" offset {_dur(sel.offset)}" if sel.offset else "")
    if isinstance(node, Subquery):
        step = _dur(node.step) if node.step else ""
        return f"({canonical(node.expr)})[{_dur(node.range)}:{step}]" + (
            f" offset {_dur(node.offset)}" if node.offset else "")
    if isinstance(node, Call):
        return f"{node.func}(" + ",".join(canonical(a) for a in node.args) + ")"
    if isinstance(node, Aggregate):
        grp = ""
        if node.has_grouping:
            kw = "without" if node.without else "by"
            grp = f" {kw}(" + ",".join(sorted(node.grouping)) + ")"
        args = (canonical(node.param) + "," if node.param is not None else "") + canonical(node.expr)
        return f"{node.op}{grp}({args})"
    if isinstance(node, Unary):
        return f"-({canonical(node.expr)})"
    if isinstance(node, Binary):
        mod = " bool" if node.return_bool else ""
        m = node.matching
        if m.explicit:
            mod += (" on(" if m.on else " ignoring(") + ",".join(sorted(m.labels)) + ")"
        if m.card != "one-to-one":
            mod += (" group_left(" if m.card == "many-to-one" else " group_right(") + ",".join(sorted(m.include)) + ")"
        return f"({canonical(node.lhs)} {node.op}{mod} {canonical(node.rhs)})"
    raise TypeError(type(node))
