# promql-bench

How do you know that a PromQL query written by a language model is right before it goes on a dashboard or behind an alert? This repository answers that question with a measurement instead of an opinion: a PromQL evaluator written from scratch, synthetic monitoring worlds built to break plausible but wrong queries, six different ways of judging a query, and a hand-labelled audit of the judges themselves.

## Executive summary

**The business problem.** Natural language query assistants are arriving in every observability stack. They lower the cost of asking a question of the metrics, which is good, but they move the risk from "nobody could write the query" to "somebody shipped a query that looks right". In monitoring that risk is asymmetric. A wrong query rarely crashes. It returns an empty result or a plausible number, the panel stays green, the alert never fires, and the cost appears weeks later as an incident nobody saw coming.

**What we measured.** Five independent model sessions (three Claude Sonnet, two Claude Haiku) answered the same 30 operational questions about HTTP services, nodes, Kafka, Kubernetes memory, a batch orchestrator and Postgres. Every answer was reviewed by hand and also scored by six automated judges, from plain string comparison to execution on 20 synthetic worlds.

**What we found.**

1. **The models are good, and the mistakes they make are the dangerous kind.** 144 of 150 answers (96.0%) are correct. Of the six wrong ones, four are the same bug: a division whose two sides carry different labels, which in PromQL silently returns *nothing*. Three Sonnet sessions out of three made it. A capacity alert built on that query would never page anyone.
2. **The usual way of scoring text-to-query systems is badly miscalibrated here.** String match against a reference reports 83.3% accuracy for answers that are 96.0% correct, and it rejected every one of 27 correct paraphrases in the audit set. Execution on a single quiet dataset swings the other way: it accepted 4 of 37 known-wrong queries.
3. **Adversarial worlds earn their cost.** Running each query on 20 worlds that include counter resets, pods appearing mid window and fleets with nothing down cuts false accepts from 4 to 1. The survivor is instructive: adding CPU cores to memory bytes changes a ratio by about one part in a billion, so no execution-based judge can see it. Some bugs only a reviewer, or a type system for units, will catch.
4. **Voting does not fix correlated mistakes.** Self-consistency (pick the answer most samples agree on when executed) gave no gain inside one model family, because every session made the same error. In the five-session pool the correct answer to the Postgres question existed, and majority voting still chose the wrong one by four to one.
5. **A one-line, reference-free gate changes that.** Discarding any candidate that returns an empty result in every probe world flagged 4 of the 6 model errors, never flagged a correct query (0 of 171 labelled correct items and 0 of 30 reference queries), and lifted the five-session consensus from 29 to 30 of 30. This gate was designed after seeing the Postgres failure, so it is a hypothesis supported by this data, not a validated result.

**Why it matters.** The cheapest control for model-written monitoring queries is not a better model. It is a pre-merge check that runs the query against data designed to break it and refuses anything that is silent everywhere. That check is a few hundred lines of code and runs in seconds.

## Quick start

```bash
python -m pytest -q                          # 24 tests, about 1 second
python run_eval.py                           # all numbers below, about 12 seconds
python -m promql_bench.prompt                # the exact prompt the models saw
```

Python 3.10 or newer, with the two dependencies in `requirements.txt` (numpy and pytest) installed. No API key is needed: the model answers are committed in `llm/samples.json` together with the prompt hash, so every number is reproducible offline. `run_eval.py` is deterministic; two runs produce byte-identical `eval/results.json`.

## Results

### Judges on the hand-labelled audit set (64 variants: 27 correct, 37 incorrect)

| judge | accuracy | false accepts | false rejects |
|---|---|---|---|
| exact string | 57.8% | 0 of 37 | 27 of 27 |
| canonical AST | 64.1% | 0 of 37 | 23 of 27 |
| execution, 1 quiet world | 89.1% | 4 of 37 | 3 of 27 |
| execution, 8 quiet worlds | 92.2% | 2 of 37 | 3 of 27 |
| execution, 8 quiet + 12 adversarial | 93.8% | 1 of 37 | 3 of 27 |
| same, ignoring constant labels | 96.9% | 1 of 37 | 1 of 27 |

### Judges on the 150 model answers (144 correct, 6 incorrect)

| judge | accuracy | answers counted correct |
|---|---|---|
| human review | reference | 144 |
| exact string | 87.3% | 125 |
| canonical AST | 90.0% | 129 |
| every execution judge | 100.0% | 144 |

Per session (out of 30, human review): sonnet-1 29, sonnet-2 29, sonnet-3 29, haiku-1 29, haiku-2 28.

### Consensus selection (30 questions)

| pool | first sample | majority by execution | majority after empty gate | best possible (pass at k) |
|---|---|---|---|---|
| Sonnet, 3 sessions | 29 | 29 | 29 | 29 |
| Haiku, 2 sessions | 29 | 29 | 29 | 29 |
| all 5 sessions | 29 | 29 | **30** | 30 |

### Empty result gate as a stand-alone, reference-free detector

| set | flagged |
|---|---|
| reference (gold) queries | 0 of 30 |
| correct items (audit and model) | 0 of 171 |
| incorrect model answers | 4 of 6 |
| incorrect audit variants | 5 of 37 |

## How it works

### 1. A PromQL evaluator, written from scratch

`promql_bench/parser.py` is a recursive descent parser for the subset operators actually write: selectors with `=`, `!=`, `=~`, `!~`; range selectors, subqueries and `offset`; aggregations with `by`/`without` before or after the arguments; `topk`, `bottomk`, `quantile`; arithmetic, comparisons with `bool`, `and`/`or`/`unless`; and vector matching with `on`, `ignoring`, `group_left`, `group_right`. Anything outside the subset raises `Unsupported`, which the scorer keeps separate from a wrong answer, so evaluator coverage can never masquerade as model quality. None of the 150 model answers needed an unsupported construct.

`promql_bench/evaluator.py` follows upstream semantics where they decide equivalence:

* **Lookback.** Instant selectors return the newest sample in the last five minutes, so a stale partition disappears from results exactly as it does in Prometheus.
* **Counter extrapolation.** `rate`, `increase` and `delta` implement the upstream rule. With $v_0, v_n$ the first and last samples in the window $(t-r, t]$, counter resets added back, sampled span $s = t_n - t_0$ and average spacing $\bar{\Delta} = s/(n-1)$, the raw increase is stretched to

$$\text{increase} = (v_n - v_0 + \text{resets}) \cdot \frac{s + e_{\text{start}} + e_{\text{end}}}{s}$$

  where each edge term is the gap to the window boundary when that gap is below $1.1\,\bar{\Delta}$ and $\bar{\Delta}/2$ otherwise, and the start gap is clamped so a counter is never extrapolated below zero. `rate` divides by $r$. This is why `increase()` over an hour returns 7.03 failures rather than 7, a detail that matters later.
* **Histogram quantiles.** `histogram_quantile` sorts buckets by `le`, enforces monotonic counts, finds the bucket that holds rank $q \cdot N$ and interpolates linearly inside it, returning the last finite bound when the rank lands in `+Inf`.
* **Vector matching.** Arithmetic matches on all labels except `__name__` unless told otherwise. Duplicate keys on the "one" side are an error, as upstream. This is the rule behind the most common model mistake.

### 2. Synthetic worlds that are hard to agree with by accident

`promql_bench/worlds.py` generates two hours of 15 second scrapes for 13 metric families with randomised magnitudes, so two different queries rarely produce the same numbers by coincidence. CPU modes are renormalised so that they add up to exactly 15 seconds per scrape, as on a real kernel; an earlier version did not, which would have made `1 - idle` and "sum of non idle modes" disagree for reasons that have nothing to do with PromQL.

Adversarial worlds add what quiet ones lack: counter resets from pod and node restarts, a pod that appears mid window, a Kafka partition without samples for longer than the lookback, CPU limits that share a metric name with memory limits, and fleets where nothing is down. Every reference query returns a non-empty result in at least some evaluations of every filter question, so a query cannot pass by being empty wherever the reference is.

### 3. Six judges

A query's *signature* on a world is its result at six evaluation times between 70 and 120 minutes. Two results are equal when they contain the same label sets (ignoring `__name__`, and treating a scalar as one unlabelled sample) and every value agrees within a relative tolerance of $10^{-6}$. The six judges are: whitespace-normalised string equality, canonical AST equality, and execution equality on 1, 8 and 20 worlds, plus a relaxed variant of the last that ignores labels whose value is constant across the whole result (for example `job="orchestrator"`).

### 4. Consensus and the empty gate

For self-consistency the candidates are executed on eight *probe* worlds generated from seeds that the judges never see, and clustered by signature; the largest cluster wins, ties broken by sample order. No reference query is consulted. The gated variant first removes any candidate that ran successfully but returned no sample at any evaluation step of any probe world, unless every candidate would be removed.

## What the errors look like

**The silent division (q20, four of five sessions).**

```promql
sum by (instance) (pg_stat_activity_count) / pg_settings_max_connections
```

The left side has labels `{instance}`, the right side `{instance, job}`. Default matching requires identical label sets, finds none, and returns an empty vector. No error, no warning. The correct form is `/ on (instance) pg_settings_max_connections`. It is the single most expensive kind of monitoring bug: the query that answers "are we about to run out of connections?" will say nothing until the database refuses connections.

**Summing zeros (q22, both Haiku sessions).**

```promql
sum by (job) (up == 0)
```

The filter keeps the samples whose value is 0 and the sum adds those zeros, so every job with a down target reports 0 down targets. `count by (job) (up == 0)` is correct. In three of the 20 worlds nothing was down, both queries returned nothing, and the execution judge agreed with the wrong one. That is why the worlds include fleets with and without failures.

## What fooled the judges

* **`delta` instead of `increase` (q08).** Identical on quiet worlds, wrong on all twelve adversarial worlds, because `delta` does not compensate counter resets. Caught by the full suite only.
* **Percent threshold on a fraction (q15, `> 90`).** Both the reference and the bug return an empty set on the single quiet world, so the one-world judge accepted it. Seven worlds expose it.
* **`count(up == 1) / count(up)` for availability (q23).** Correct until every target of a job is down, at which point the numerator vanishes and the job disappears from the result.
* **CPU cores added to memory bytes (q14).** No world exposes it. Half a core added to a 512 MiB limit moves the ratio by about $10^{-9}$, under any reasonable tolerance. This is a limit of execution-based evaluation, not of the worlds.

The three false rejects are honest too. Two are correct queries that drop the constant `job` label; the relaxed judge accepts them. The third uses `changes()` to count failures and returns exact integers, while the reference uses `increase()` and returns an extrapolated 7.03. Arguably the candidate is *more* correct than the reference. The audit labels it correct and the README reports the rejection rather than quietly switching the reference.

## Limitations

* The worlds are synthetic. They are shaped by what I chose to make adversarial, and a bug class I did not think of (for example native histograms, staleness markers, `@` modifiers) is not exercised.
* The evaluator is a faithful subset, not upstream Prometheus. Rate extrapolation, histogram interpolation and vector matching follow the upstream algorithms, but the evaluator is not differentially tested against a live Prometheus in this repository.
* 30 questions, one prompt, five sessions. Differences of one answer between sessions are noise. The consensus result rests on one question.
* Human labels are from a single reviewer. Two audit labels are debatable and are marked as such in `promql_bench/audit.py`.
* The empty gate was designed after seeing the q20 failure and is evaluated on the same questions. It needs a fresh question set before anyone should rely on it.
* Model sessions were run through an agent harness; the exact model build is not exposed there, so results are reported by family (Sonnet, Haiku), not by version.

## Repository layout

```
promql_bench/
  parser.py      tokenizer, recursive descent parser, canonical printer
  evaluator.py   instant-query evaluator with upstream rate and histogram semantics
  worlds.py      synthetic quiet and adversarial monitoring worlds
  questions.py   schema shown to the model, 30 questions, hidden reference queries
  prompt.py      deterministic prompt builder (schema and questions only)
  scoring.py     judges, execution signatures, consensus, empty gate
  audit.py       64 hand-labelled variants used to audit the judges
llm/
  prompt.txt     exact prompt, sha256 recorded in samples.json
  samples.json   five verbatim model responses
  labels.json    human review of the model answers
eval/
  results.json   every summary number in this README
  summary.txt    the printed tables
  audit_items.jsonl, model_items.jsonl   per item verdicts of every judge
run_eval.py      reproduces everything
tests/           24 tests: parser, semantics, worlds, judges, provenance
ARTICLE.md       long-form write-up of the project
```

## Reproducibility and provenance

The prompt builder in `promql_bench/prompt.py` uses only the schema and the questions. A test checks that its output matches `llm/prompt.txt` exactly and that none of the reference queries appear in it. Each model session answered once from that prompt alone, and its answer is stored unchanged in `llm/samples.json`. Answers judged incorrect are listed with reasons in `llm/labels.json`; all others were reviewed and judged correct.

## License

MIT, see `LICENSE`.
