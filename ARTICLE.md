# The query that never pages

*What it takes to trust a PromQL query written by a language model, measured on 30 operational questions, five model sessions and a judge that had to be audited itself.*

Here is a query three out of three Claude Sonnet sessions wrote when asked for Postgres connection utilisation per instance:

```promql
sum by (instance) (pg_stat_activity_count) / pg_settings_max_connections
```

It reads well. It is the query most engineers would write on a whiteboard. In Prometheus it returns nothing at all, every time, forever. The left side carries the label set `{instance}`. The right side carries `{instance, job}`. PromQL's default vector matching only pairs samples whose label sets are identical, finds no pairs, and returns an empty vector without an error or a warning. Put that query behind an alert at 90% and you have built a capacity alarm that will stay silent until the database starts refusing connections.

That one query is the reason this project exists. Natural language assistants for observability are a good idea: they make the metrics reachable to people who do not write PromQL every day. But they change the failure mode. The risk is no longer that nobody can write the query. The risk is that somebody ships a query that looks right, and in monitoring a query that looks right and returns nothing is worse than no query, because it produces a green panel.

## Measuring the right thing

The obvious way to evaluate a text-to-query system is to compare its output with a reference query. For PromQL this is close to useless. `sum(rate(x[5m])) by (service)` and `sum by (service) (rate(x[5m]))` are the same query; so are a dozen other rewrites. On the 150 answers collected here, string match against the reference reports 83.3% accuracy for answers that a careful review rates 96.0% correct. On a hand-written audit set it rejected all 27 correct paraphrases. Even a canonical comparison of syntax trees, with matchers and grouping labels sorted, rejected 23 of them.

The better idea, borrowed from text-to-SQL work, is execution: run the candidate and the reference against data and compare results. That required a PromQL evaluator I could control, so the repository contains one, written from scratch in about a thousand lines of Python. It implements the parts of upstream semantics that decide whether two queries are equivalent: the five minute lookback for instant selectors, the extrapolation rule inside `rate` and `increase` (including counter reset compensation and the clamp that stops a counter being extrapolated below zero), the bucket interpolation inside `histogram_quantile`, and the vector matching rules that produced the bug above.

Execution has its own trap, and it is a subtle one. A single quiet dataset agrees with too many wrong queries. `delta()` and `increase()` give identical answers on a counter that never resets. A query that filters with `> 90` instead of `> 0.9` returns the same empty set as the reference whenever no pod is above 90%. A query that computes availability as `count(up == 1) / count(up)` is fine until every target of a job is down, at which point the job silently vanishes from the result. On a hand-labelled set of 37 known-wrong queries, execution against one quiet world accepted four of them.

## Worlds built to disagree

So the evaluation runs every query against 20 synthetic worlds, each two hours of 15 second scrapes across HTTP services, nodes, Kafka, Kubernetes memory, a batch orchestrator and Postgres. Eight worlds are quiet. Twelve are adversarial: pods restart and reset their counters, a pod appears halfway through the window, a Kafka partition stops reporting for longer than the lookback, CPU limits share a metric name with memory limits, and in some worlds nothing is down at all.

One detail cost me a rerun. The first version of the generator jittered each CPU mode independently, so the four modes of a CPU did not add up to exactly the scrape interval. That made `1 - idle` and "sum of the non-idle modes" disagree for a reason that has nothing to do with PromQL, and the judges duly rejected a correct query. Real kernels account for every second. The generator now does too, and a test pins it.

With the full suite, false accepts on the audit set fell from four to one. The one survivor is the most instructive result in the project. Dividing memory usage by `kube_pod_container_resource_limits` without filtering `resource="memory"` adds CPU cores to memory bytes in the denominator. Half a core next to a 512 MiB limit moves the ratio by roughly one part in a billion. No world, however adversarial, will make that visible to a numerical comparison. Execution-based evaluation has a floor, and unit errors live below it.

The judge also has to be audited in the other direction. Three correct queries were rejected. Two drop a label that is constant across the result, which a relaxed comparison forgives. The third counts pipeline failures with `changes()`, which returns exact integers, while the reference uses `increase()`, which extrapolates an hour of a 0 to 1 counter into 7.03 failures. The candidate is arguably more correct than the reference. I kept the reference and reported the rejection, because quietly editing references until the numbers look clean is how benchmarks stop meaning anything.

## Voting, and why it did not help

Self-consistency is the standard remedy for an unreliable generator: sample several answers, execute them, and keep the one most samples agree with. It works when errors are independent. Here they were not. All three Sonnet sessions wrote the same broken Postgres query, so they agreed perfectly and the vote returned it. Both Haiku sessions wrote `sum by (job) (up == 0)`, which sums the zeros it just filtered and reports every broken job as having zero down targets, and again the vote returned it.

The five-session pool is the sharpest case. Exactly one session, a Haiku one, wrote the correct `on (instance)` version of the Postgres query. The correct answer was in the pool, and majority voting chose the wrong one by four votes to one. Correlated errors are not averaged away; they are elected.

## A gate that needs no reference

Looking at that failure suggests a cheap rule. A dashboard query that returns an empty result in every probe world anybody can construct is far more likely to be a matching bug than an answer. So before voting, discard any candidate that is empty at every evaluation step of every probe world, unless all of them are.

With that gate the five-session consensus goes from 29 to 30 of 30. As a stand-alone detector it flagged four of the six wrong model answers and five of the 37 wrong audit queries, and it flagged none of the 30 reference queries and none of the 171 items labelled correct. It needs no reference query, so it can run in a pull request check against whatever data generator a team already trusts.

I want to be precise about the status of that result. The gate was designed after seeing the Postgres failure and is evaluated on the same 30 questions. It is a hypothesis with encouraging evidence, not a validated method. The honest next step is a fresh question set.

## What I would take from this

The models are already good at PromQL: 144 of 150 answers were right, and the two families made different mistakes. What they get wrong is exactly what humans get wrong, the parts of the language that fail silently. That changes where the engineering effort should go. Not into prompting for a slightly better model, but into a pre-merge check that executes every model-written query against data designed to break it, refuses anything that is silent everywhere, and leaves unit errors to a reviewer or, better, to a type system that knows bytes from cores.

Code, data, the exact prompt, the verbatim model answers and every number in this article are in the repository, and `python run_eval.py` reproduces all of them in about twelve seconds: https://github.com/julianodutraa/promql-bench
