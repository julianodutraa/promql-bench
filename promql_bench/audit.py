"""Hand-labelled query variants used to audit the judges themselves.

Each entry is ``(question_id, query, is_correct, reason)``. Labels were
written by reading the query against the question and the schema, before any
judge was run on them. Correct variants are paraphrases an engineer would
accept in review; incorrect variants are mistakes that show up in real
dashboards and in model output.

Two labels are debatable and are reported as such in the README:
``changes()`` for counting failures (more exact than ``increase()``, which
extrapolates) and a version that drops the constant ``job`` label.
"""

VARIANTS = [
    # ---------------- correct paraphrases ----------------
    ("q01", 'sum(rate(http_requests_total[5m])) by (service)', True, "grouping after arguments"),
    ("q01", 'sum without (route, status, pod, job) (rate(http_requests_total[5m]))', True, "without instead of by"),
    ("q02", 'sum(sum by (service) (rate(http_requests_total[5m])))', True, "nested sum"),
    ("q03", 'sum by (service) (increase(http_requests_total{status=~"5.."}[5m])) / sum by (service) (increase(http_requests_total[5m]))', True, "increase ratio equals rate ratio"),
    ("q03", 'sum by (service) (rate(http_requests_total{status=~"500|503"}[5m])) / sum by (service) (rate(http_requests_total[5m]))', True, "explicit 5xx codes in this schema"),
    ("q06", 'sum by (service) (increase(http_request_duration_seconds_sum[5m])) / sum by (service) (increase(http_request_duration_seconds_count[5m]))', True, "increase ratio"),
    ("q07", 'topk(3, sum(rate(http_requests_total[5m])) by (route))', True, "grouping after arguments"),
    ("q08", 'sum by (service) (rate(http_requests_total{status="404"}[1h])) * 3600', True, "rate times window"),
    ("q09", 'avg by (instance) (1 - rate(node_cpu_seconds_total{mode="idle"}[5m]))', True, "complement inside the average"),
    ("q09", 'sum by (instance) (rate(node_cpu_seconds_total{mode!="idle"}[5m])) / count by (instance) (count by (instance, cpu) (node_cpu_seconds_total))', True, "non-idle modes over CPU count"),
    ("q11", 'sum(kafka_consumergroup_lag) by (group)', True, "grouping after arguments"),
    ("q12", 'max by (topic) (max by (topic, partition) (kafka_consumergroup_lag))', True, "nested max"),
    ("q13", 'max by (group, topic, partition) (kafka_consumergroup_lag) > 1000', True, "drops only the constant job label (debatable)"),
    ("q14", 'sum by (namespace, pod) (container_memory_working_set_bytes{container=~"main|sidecar"}) / sum by (namespace, pod) (kube_pod_container_resource_limits{resource="memory"})', True, "redundant container filter"),
    ("q17", 'sum by (dag) (changes(pipeline_task_failures_total[1h]))', True, "exact event count, no extrapolation (debatable)"),
    ("q18", 'time() - max by (dag) (pipeline_dag_last_success_timestamp_seconds)', True, "drops only the constant job label"),
    ("q20", 'sum by (instance) (pg_stat_activity_count) / on (instance) pg_settings_max_connections', True, "explicit on(instance)"),
    ("q21", 'sum(pg_stat_activity_count{state="active"}) by (datname)', True, "grouping after arguments"),
    ("q22", 'count by (job) (up < 1)', True, "equivalent filter"),
    ("q22", 'sum by (job) (1 - up) > 0', True, "count via complement, zero rows filtered"),
    ("q23", 'sum by (job) (up) / count by (job) (up)', True, "average written out"),
    ("q24", 'sum(rate(http_requests_total{service="checkout"}[5m])) - sum(rate(http_requests_total{service="checkout", status="404"}[5m]))', True, "total minus 404"),
    ("q26", 'sum by (service, route) (rate(http_requests_total[5m])) / ignoring (route) group_left sum by (service) (rate(http_requests_total[5m]))', True, "ignoring instead of on"),
    ("q28", 'predict_linear(kafka_consumergroup_lag[15m], 30 * 60)', True, "arithmetic horizon"),
    ("q29", 'sum by (service) (rate(http_requests_total{status!~"5.."}[1h])) / sum by (service) (rate(http_requests_total[1h]))', True, "rate ratio"),
    ("q29", '1 - sum by (service) (increase(http_requests_total{status=~"5.."}[1h])) / sum by (service) (increase(http_requests_total[1h]))', True, "complement of error ratio"),
    ("q30", 'sum(rate(http_requests_total{service="ingest"}[1h])) * 3600', True, "rate times window"),
    # ---------------- incorrect ----------------
    ("q01", 'sum by (service) (irate(http_requests_total[5m]))', False, "irate is the last two samples, not a 5m rate"),
    ("q01", 'sum by (service) (http_requests_total)', False, "raw counter, not a rate"),
    ("q01", 'rate(sum by (service) (http_requests_total)[5m:15s])', False, "rate of a sum: resets in one pod corrupt the service"),
    ("q03", 'sum by (service) (rate(http_requests_total{status=~"5.."}[5m])) / sum by (service) (rate(http_requests_total{status!~"5.."}[5m]))', False, "errors over successes, not over total"),
    ("q03", 'rate(http_requests_total{status=~"5.."}[5m]) / ignoring (status) rate(http_requests_total[5m])', False, "many-to-many matching"),
    ("q04", 'histogram_quantile(0.95, rate(http_request_duration_seconds_bucket[5m]))', False, "per pod, not per service"),
    ("q04", 'histogram_quantile(0.95, sum by (service) (rate(http_request_duration_seconds_bucket[5m])))', False, "le aggregated away"),
    ("q04", 'quantile by (service) (0.95, rate(http_request_duration_seconds_bucket[5m]))', False, "quantile of bucket rates"),
    ("q05", 'max(histogram_quantile(0.99, sum by (service, le) (rate(http_request_duration_seconds_bucket[5m]))))', False, "max of per-service p99 is not global p99"),
    ("q06", 'avg by (service) (rate(http_request_duration_seconds_sum[5m]) / rate(http_request_duration_seconds_count[5m]))', False, "unweighted mean of per-pod means"),
    ("q07", 'topk(3, rate(http_requests_total[5m]))', False, "top series, not top routes"),
    ("q08", 'sum by (service) (rate(http_requests_total{status="404"}[1h]))', False, "per-second, not a count"),
    ("q08", 'sum by (service) (delta(http_requests_total{status="404"}[1h]))', False, "delta ignores counter resets"),
    ("q09", '1 - sum by (instance) (rate(node_cpu_seconds_total{mode="idle"}[5m]))', False, "sums idle over CPUs"),
    ("q10", 'sum by (instance) (rate(node_cpu_seconds_total{mode="iowait"}[5m]))', False, "sum over CPUs, not average"),
    ("q10", 'avg by (instance) (rate(node_cpu_seconds_total{mode="iowait"}[5m])) * 100', False, "percent, not fraction"),
    ("q11", 'sum by (group, topic) (kafka_consumergroup_lag)', False, "split by topic"),
    ("q12", 'max by (topic) (max_over_time(kafka_consumergroup_lag[5m]))', False, "5m peak, not current"),
    ("q13", 'count(kafka_consumergroup_lag > 1000)', False, "count, not the partitions"),
    ("q14", 'sum by (namespace, pod) (container_memory_working_set_bytes) / sum by (namespace, pod) (kube_pod_container_resource_limits)', False, "adds CPU cores to memory bytes"),
    ("q14", 'container_memory_working_set_bytes / kube_pod_container_resource_limits{resource="memory"}', False, "label sets never match"),
    ("q15", 'sum by (namespace, pod) (container_memory_working_set_bytes) / sum by (namespace, pod) (kube_pod_container_resource_limits{resource="memory"}) > 90', False, "percent threshold on a fraction"),
    ("q16", 'max by (namespace) (container_memory_working_set_bytes)', False, "current, not over the hour"),
    ("q16", 'max_over_time(max by (namespace) (container_memory_working_set_bytes)[1h:1m])', False, "1m subquery misses 15s peaks"),
    ("q17", 'sum by (dag) (pipeline_task_failures_total)', False, "lifetime total"),
    ("q19", 'pipeline_dag_last_success_timestamp_seconds < time() - 3600', False, "value is the timestamp, not the age"),
    ("q20", 'sum by (instance) (pg_stat_activity_count) / pg_settings_max_connections', False, "job label on the right breaks default matching"),
    ("q20", 'sum by (instance) (pg_stat_activity_count{state="active"}) / on (instance) pg_settings_max_connections', False, "active only"),
    ("q21", 'count by (datname) (pg_stat_activity_count{state="active"})', False, "counts series, not connections"),
    ("q22", 'sum by (job) (up == 0)', False, "sums zeros"),
    ("q23", 'count by (job) (up == 1) / count by (job) (up)', False, "job disappears when all its targets are down"),
    ("q25", 'sum by (pod) (rate(http_requests_total{service="search", status="500"}[5m]))', False, "misses 503"),
    ("q26", 'sum by (service, route) (rate(http_requests_total[5m])) / sum by (service) (rate(http_requests_total[5m]))', False, "no matching modifier, empty"),
    ("q27", 'avg by (instance) (rate(node_cpu_seconds_total{mode="iowait"}[5m])) > bool 0.2', False, "bool returns every node"),
    ("q28", 'predict_linear(kafka_consumergroup_lag[30m], 900)', False, "window and horizon swapped"),
    ("q28", 'kafka_consumergroup_lag + deriv(kafka_consumergroup_lag[15m]) * 1800', False, "anchors at the last sample, not the fit"),
    ("q30", 'sum(http_requests_total{service="ingest"}) - sum(http_requests_total{service="ingest"} offset 1h)', False, "raw difference breaks on counter resets"),
]
