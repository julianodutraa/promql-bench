"""Benchmark questions with reference (gold) PromQL.

Each question names its time window explicitly, so a correct answer is
determined by the question and not by a convention the model has to guess.
The gold queries are hidden from the model: :mod:`promql_bench.prompt` only
uses ``SCHEMA`` and the question text.
"""

SCHEMA = """\
Metrics available (Prometheus, scraped every 15s). Label names and example values are listed.

http_requests_total                    counter  labels: service (checkout|search|ingest), route (e.g. /api/cart), status (200|404|500|503), pod, job="api"
http_request_duration_seconds_bucket   counter  histogram buckets, labels: service, pod, le (0.05|0.1|0.25|0.5|1|2.5|+Inf), job="api"
http_request_duration_seconds_sum      counter  labels: service, pod, job="api"
http_request_duration_seconds_count    counter  labels: service, pod, job="api"
node_cpu_seconds_total                 counter  labels: instance (node-a|node-b|node-c), cpu (0|1), mode (idle|user|system|iowait), job="node"
kafka_consumergroup_lag                gauge    labels: group (etl-loader|metrics-sink), topic (events|audit), partition (0..3), job="kafka-exporter"
container_memory_working_set_bytes     gauge    labels: namespace, pod, container (main|sidecar), job="cadvisor"
kube_pod_container_resource_limits     gauge    labels: namespace, pod, container, resource (memory|cpu), unit (byte|core), job="kube-state-metrics"
pipeline_task_failures_total           counter  labels: dag, task, job="orchestrator"
pipeline_dag_last_success_timestamp_seconds  gauge  unix timestamp of the last successful run, labels: dag, job="orchestrator"
pg_stat_activity_count                 gauge    labels: instance, datname, state (active|idle|idle in transaction), job="postgres"
pg_settings_max_connections            gauge    labels: instance, job="postgres"
up                                     gauge    1 if the last scrape succeeded, labels: job (api|node|postgres|kafka-exporter), instance
"""

# (id, question, gold)
QUESTIONS = [
    ("q01", "Per-second HTTP request rate for each service, computed over the last 5 minutes.",
     'sum by (service) (rate(http_requests_total[5m]))'),
    ("q02", "Total per-second HTTP request rate across all services, over the last 5 minutes, as a single number.",
     'sum(rate(http_requests_total[5m]))'),
    ("q03", "Fraction of requests that returned a 5xx status, per service, over the last 5 minutes.",
     'sum by (service) (rate(http_requests_total{status=~"5.."}[5m])) / sum by (service) (rate(http_requests_total[5m]))'),
    ("q04", "95th percentile request latency per service over the last 5 minutes, from the histogram.",
     'histogram_quantile(0.95, sum by (service, le) (rate(http_request_duration_seconds_bucket[5m])))'),
    ("q05", "99th percentile request latency across all services combined, over the last 5 minutes.",
     'histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket[5m])))'),
    ("q06", "Average (mean) request latency in seconds per service over the last 5 minutes.",
     'sum by (service) (rate(http_request_duration_seconds_sum[5m])) / sum by (service) (rate(http_request_duration_seconds_count[5m]))'),
    ("q07", "The 3 routes with the highest per-second request rate over the last 5 minutes (summed over all services, statuses and pods).",
     'topk(3, sum by (route) (rate(http_requests_total[5m])))'),
    ("q08", "Number of requests that returned 404 during the last hour, per service.",
     'sum by (service) (increase(http_requests_total{status="404"}[1h]))'),
    ("q09", "CPU utilisation per node instance (fraction of CPU time not idle, averaged over all CPUs of the node) over the last 5 minutes.",
     '1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[5m]))'),
    ("q10", "Fraction of CPU time spent in iowait per node instance, averaged over its CPUs, over the last 5 minutes.",
     'avg by (instance) (rate(node_cpu_seconds_total{mode="iowait"}[5m]))'),
    ("q11", "Current total Kafka consumer lag per consumer group (summed over topics and partitions).",
     'sum by (group) (kafka_consumergroup_lag)'),
    ("q12", "Current maximum single-partition consumer lag per topic.",
     'max by (topic) (kafka_consumergroup_lag)'),
    ("q13", "All individual Kafka partitions (group, topic, partition) whose current lag is above 1000, with their lag.",
     'kafka_consumergroup_lag > 1000'),
    ("q14", "Memory working set of each pod (summed over its containers) as a fraction of the pod's total memory limit, per namespace and pod.",
     'sum by (namespace, pod) (container_memory_working_set_bytes) / sum by (namespace, pod) (kube_pod_container_resource_limits{resource="memory"})'),
    ("q15", "Pods (namespace, pod) whose total memory working set is above 90% of their total memory limit, with the ratio as the value.",
     'sum by (namespace, pod) (container_memory_working_set_bytes) / sum by (namespace, pod) (kube_pod_container_resource_limits{resource="memory"}) > 0.9'),
    ("q16", "The highest memory working set of any single container in each namespace over the last hour.",
     'max by (namespace) (max_over_time(container_memory_working_set_bytes[1h]))'),
    ("q17", "Number of task failures per DAG during the last hour.",
     'sum by (dag) (increase(pipeline_task_failures_total[1h]))'),
    ("q18", "Seconds elapsed since the last successful run, per DAG.",
     'time() - pipeline_dag_last_success_timestamp_seconds'),
    ("q19", "DAGs whose last successful run is more than one hour old, with the age in seconds as the value.",
     'time() - pipeline_dag_last_success_timestamp_seconds > 3600'),
    ("q20", "Postgres connection utilisation per instance: all connections (any database, any state) divided by max_connections.",
     'sum by (instance) (pg_stat_activity_count) / sum by (instance) (pg_settings_max_connections)'),
    ("q21", "Number of active Postgres connections per database (datname), summed over instances.",
     'sum by (datname) (pg_stat_activity_count{state="active"})'),
    ("q22", "Number of scrape targets currently down, per job. Jobs with no down targets should not appear in the result.",
     'count by (job) (up == 0)'),
    ("q23", "Fraction of scrape targets currently up, per job.",
     'avg by (job) (up)'),
    ("q24", "Per-second request rate of the checkout service excluding 404 responses, over the last 5 minutes, as a single number.",
     'sum(rate(http_requests_total{service="checkout", status!="404"}[5m]))'),
    ("q25", "Per-second rate of 5xx responses for the search service, per pod, over the last 5 minutes.",
     'sum by (pod) (rate(http_requests_total{service="search", status=~"5.."}[5m]))'),
    ("q26", "For each service and route, the route's share of its service's total request rate, over the last 5 minutes.",
     'sum by (service, route) (rate(http_requests_total[5m])) / on (service) group_left sum by (service) (rate(http_requests_total[5m]))'),
    ("q27", "Node instances whose iowait fraction (averaged over CPUs, last 5 minutes) is above 0.2, with the fraction as the value.",
     'avg by (instance) (rate(node_cpu_seconds_total{mode="iowait"}[5m])) > 0.2'),
    ("q28", "Linear prediction of each partition's consumer lag 30 minutes from now, based on the last 15 minutes of samples.",
     'predict_linear(kafka_consumergroup_lag[15m], 1800)'),
    ("q29", "Availability per service over the last hour: fraction of requests that did not return a 5xx status.",
     'sum by (service) (increase(http_requests_total{status!~"5.."}[1h])) / sum by (service) (increase(http_requests_total[1h]))'),
    ("q30", "Total number of HTTP requests served by the ingest service during the last hour, as a single number.",
     'sum(increase(http_requests_total{service="ingest"}[1h]))'),
]
