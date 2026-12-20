"""Reproduce every number in the README.

    python run_eval.py   # writes eval/*.json(l) and prints tables

Judges compared
---------------
exact       whitespace-normalised string equality with the gold query
canonical   equality of canonical ASTs (sorted matchers and grouping labels)
exec-1      execution match on one quiet world (benign-0)
exec-8      execution match on eight quiet worlds
exec-suite  execution match on 8 quiet + 12 adversarial worlds
relaxed     exec-suite, ignoring labels that are constant across the result
"""
import json
import sys
from collections import Counter, defaultdict

from promql_bench.audit import VARIANTS
from promql_bench.questions import QUESTIONS
from promql_bench.scoring import canonical_or_none, consensus_pick, empty_everywhere, normalise_ws, run
from promql_bench.worlds import make_world

GOLD = {qid: g for qid, _, g in QUESTIONS}
BENIGN = list(range(0, 8))
ADVERSARIAL = list(range(100, 112))
PROBE = [(f"probe-benign-{s}", make_world(s, False)) for s in range(1000, 1004)] + \
        [(f"probe-adversarial-{s}", make_world(s, True)) for s in range(1100, 1104)]
JUDGES = ["exact", "canonical", "exec-1", "exec-8", "exec-suite", "relaxed"]


def main():
    worlds = [(f"benign-{s}", make_world(s, False)) for s in BENIGN] + \
             [(f"adversarial-{s}", make_world(s, True)) for s in ADVERSARIAL]
    gold_out = {(qid, name): run(g, db) for qid, g in GOLD.items() for name, db in worlds}
    for k, o in gold_out.items():
        assert o.kind == "ok", (k, o.error)

    def judge(qid, query):
        outs = {name: run(query, db) for name, db in worlds}
        strict = {name: outs[name].same_as(gold_out[(qid, name)]) for name, _ in worlds}
        relaxed = {name: outs[name].same_as(gold_out[(qid, name)], relaxed=True) for name, _ in worlds}
        benign = [f"benign-{s}" for s in BENIGN]
        failing = sorted(n for n, ok in strict.items() if not ok)
        kinds = Counter(o.kind for o in outs.values())
        return {
            "exact": normalise_ws(query) == normalise_ws(GOLD[qid]),
            "canonical": canonical_or_none(query) is not None and canonical_or_none(query) == canonical_or_none(GOLD[qid]),
            "exec-1": strict["benign-0"],
            "exec-8": all(strict[n] for n in benign),
            "exec-suite": all(strict.values()),
            "relaxed": all(relaxed.values()),
        }, failing, dict(kinds)

    # ---------------- judge audit ----------------
    items = []
    for qid, q, label, reason in VARIANTS:
        verdicts, failing, kinds = judge(qid, q)
        items.append({"source": "audit", "qid": qid, "query": q, "correct": label, "reason": reason,
                      "verdicts": verdicts, "failing_worlds": failing, "outcome_kinds": kinds})

    # ---------------- model samples ----------------
    samples = json.load(open("llm/samples.json"))
    labels = json.load(open("llm/labels.json"))
    wrong = {(w["sample"], w["qid"]): w["reason"] for w in labels["incorrect"]}
    for smp in samples["samples"]:
        for qid, q in smp["answers"].items():
            verdicts, failing, kinds = judge(qid, q)
            correct = (smp["id"], qid) not in wrong
            items.append({"source": smp["id"], "model": smp["model"], "qid": qid, "query": q,
                          "correct": correct, "reason": wrong.get((smp["id"], qid), "reviewed correct"),
                          "verdicts": verdicts, "failing_worlds": failing, "outcome_kinds": kinds})

    def judge_table(subset):
        rows = {}
        pos = [i for i in subset if i["correct"]]
        neg = [i for i in subset if not i["correct"]]
        for j in JUDGES:
            fa = sum(i["verdicts"][j] for i in neg)
            fr = sum(not i["verdicts"][j] for i in pos)
            acc = sum(i["verdicts"][j] == i["correct"] for i in subset)
            rows[j] = {"n": len(subset), "n_correct": len(pos), "n_incorrect": len(neg),
                       "accuracy": round(acc / len(subset), 4),
                       "false_accepts": fa, "false_accept_rate": round(fa / len(neg), 4) if neg else None,
                       "false_rejects": fr, "false_reject_rate": round(fr / len(pos), 4) if pos else None}
        return rows

    audit = [i for i in items if i["source"] == "audit"]
    llm_items = [i for i in items if i["source"] != "audit"]

    # ---------------- model accuracy and consensus ----------------
    by_sample = defaultdict(dict)
    for i in llm_items:
        by_sample[i["source"]][i["qid"]] = i
    per_sample = {}
    for sid, d in by_sample.items():
        per_sample[sid] = {"human": sum(x["correct"] for x in d.values()),
                           **{j: sum(x["verdicts"][j] for x in d.values()) for j in JUDGES},
                           "n": len(d)}
    pools = {"sonnet x3": ["sonnet-1", "sonnet-2", "sonnet-3"], "haiku x2": ["haiku-1", "haiku-2"],
             "all five": ["sonnet-1", "sonnet-2", "sonnet-3", "haiku-1", "haiku-2"]}
    consensus = {}
    for pname, sids in pools.items():
        row = {"n": len(GOLD), "first_sample": 0, "oracle_pass_at_k": 0}
        for variant, gate in (("consensus", False), ("gated_consensus", True)):
            ok_count, errors = 0, []
            for qid in GOLD:
                cands = [by_sample[s][qid]["query"] for s in sids]
                k = consensus_pick(cands, PROBE, gate_empty=gate)
                ok = by_sample[sids[k]][qid]["correct"]
                ok_count += ok
                if not ok:
                    errors.append(qid)
            row[variant] = ok_count
            row[f"{variant}_errors"] = errors
        for qid in GOLD:
            row["oracle_pass_at_k"] += any(by_sample[s][qid]["correct"] for s in sids)
            row["first_sample"] += by_sample[sids[0]][qid]["correct"]
        consensus[pname] = row

    # ---------------- empty-result gate as a stand-alone detector ----------
    def empty_on_probes(q):
        return empty_everywhere([run(q, db) for _, db in PROBE])
    gate = {
        "gold_queries_flagged": sorted(q for q, g in GOLD.items() if empty_on_probes(g)),
        "audit_correct_flagged": sum(empty_on_probes(i["query"]) for i in audit if i["correct"]),
        "audit_incorrect_flagged": sum(empty_on_probes(i["query"]) for i in audit if not i["correct"]),
        "audit_incorrect_total": sum(not i["correct"] for i in audit),
        "model_incorrect_flagged": sum(empty_on_probes(i["query"]) for i in llm_items if not i["correct"]),
        "model_correct_flagged": sum(empty_on_probes(i["query"]) for i in llm_items if i["correct"]),
    }

    results = {
        "worlds": {"benign_seeds": BENIGN, "adversarial_seeds": ADVERSARIAL,
                   "probe": [n for n, _ in PROBE], "eval_times_per_world": 6},
        "judges_on_audit": judge_table(audit),
        "judges_on_model_answers": judge_table(llm_items),
        "judges_on_everything": judge_table(items),
        "per_sample": per_sample,
        "consensus": consensus,
        "empty_gate": gate,
    }
    with open("eval/results.json", "w") as fh:
        json.dump(results, fh, indent=1, sort_keys=True)
        fh.write("\n")
    for path, subset in (("eval/audit_items.jsonl", audit), ("eval/model_items.jsonl", llm_items)):
        with open(path, "w") as fh:
            for it in subset:
                row = dict(it, failing_worlds=len(it["failing_worlds"]))
                fh.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")

    # ---------------- print ----------------
    for title, key in (("Judge audit (hand-labelled variants)", "judges_on_audit"),
                       ("Judges on model answers", "judges_on_model_answers"),
                       ("All items", "judges_on_everything")):
        t = results[key]
        any_row = next(iter(t.values()))
        print(f"\n## {title}: n={any_row['n']} ({any_row['n_correct']} correct, {any_row['n_incorrect']} incorrect)")
        print("| judge | accuracy | false accepts | false rejects |")
        print("|---|---|---|---|")
        for j, r in t.items():
            print(f"| {j} | {r['accuracy']:.1%} | {r['false_accepts']} ({r['false_accept_rate'] if r['false_accept_rate'] is not None else 0:.0%}) "
                  f"| {r['false_rejects']} ({r['false_reject_rate'] if r['false_reject_rate'] is not None else 0:.0%}) |")
    print("\n## Per sample (out of 30)")
    for sid, r in per_sample.items():
        print(sid, r)
    print("\n## Consensus")
    for p, r in consensus.items():
        print(p, r)
    print("\n## Empty-result gate")
    print(gate)
    print("\n## Judge errors on audit set")
    for i in audit:
        bad = [j for j in JUDGES if i["verdicts"][j] != i["correct"]]
        if set(bad) - {"exact", "canonical"}:
            print(i["qid"], "correct" if i["correct"] else "WRONG", "|", i["query"], "| misjudged by:", bad, "| fails:", i["failing_worlds"][:3], len(i["failing_worlds"]))


if __name__ == "__main__":
    sys.exit(main())
