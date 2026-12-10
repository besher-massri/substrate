# Copyright 2026 The Agent Substrate Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for benchmarking/monitoring.yaml, telemetry/meter.yaml, and workload hardening."""

import os
from pathlib import Path
import re
import subprocess
import unittest
from unittest import mock

import yaml

import actortemplates
import workers
from workloads import util as workload_util


REPO_ROOT = Path(__file__).resolve().parents[2]
MONITORING_YAML = REPO_ROOT / "benchmarking" / "monitoring.yaml"
TELEMETRY_METER_YAML = REPO_ROOT / "benchmarking" / "telemetry" / "meter.yaml"


def load_yaml_docs(path: Path) -> list[dict]:
    """Loads all non-empty YAML documents from path."""
    with open(path, encoding="utf-8") as f:
        return [d for d in yaml.safe_load_all(f) if d]


def load_prometheus_config() -> dict:
    """Extracts and parses the embedded prometheus.yml ConfigMap payload."""
    for doc in load_yaml_docs(MONITORING_YAML):
        if (
            doc.get("kind") == "ConfigMap"
            and doc.get("metadata", {}).get("name") == "prometheus-config"
        ):
            return yaml.safe_load(doc["data"]["prometheus.yml"])
    raise AssertionError("prometheus-config ConfigMap not found in monitoring.yaml")


def apply_metric_relabel_configs(
    labels: dict[str, str], rules: list[dict]
) -> dict[str, str] | None:
    """Simulates Prometheus metric_relabel_configs evaluation (RE2 fullmatch)."""
    current = dict(labels)
    for rule in rules:
        action = rule.get("action", "replace")
        sep = rule.get("separator", ";")
        src = sep.join(current.get(k, "") for k in rule.get("source_labels", []))
        regex = rule.get("regex", "(.*)")
        m = re.fullmatch(regex, src)
        if action == "keep":
            if not m:
                return None
        elif action == "drop":
            if m:
                return None
        elif action == "replace":
            if m:
                replacement = rule.get("replacement", "$1")
                for idx in range(len(m.groups()), 0, -1):
                    replacement = replacement.replace(f"${idx}", m.group(idx) or "")
                current[rule["target_label"]] = replacement
    return current


class MonitoringConfigTest(unittest.TestCase):
    """Verifies Prometheus scrape jobs, deployment flags, tolerations, and cAdvisor relabel rules."""

    def test_prometheus_deployment_enables_admin_api_and_retention(self):
        docs = load_yaml_docs(MONITORING_YAML)
        deploy = next(
            d
            for d in docs
            if d.get("kind") == "Deployment"
            and d.get("metadata", {}).get("name") == "prometheus"
        )
        container = deploy["spec"]["template"]["spec"]["containers"][0]
        args = container["args"]
        self.assertIn("--web.enable-admin-api", args)
        self.assertIn("--storage.tsdb.retention.time=24h", args)
        self.assertEqual(container["resources"]["requests"]["memory"], "8Gi")
        self.assertEqual(container["resources"]["limits"]["memory"], "16Gi")

    def test_telemetry_meter_tolerates_benchmarking_pool(self):
        docs = load_yaml_docs(TELEMETRY_METER_YAML)
        deploy = next(
            d
            for d in docs
            if d.get("kind") == "Deployment"
            and d.get("metadata", {}).get("name") == "telemetry-meter"
        )
        tolerations = deploy["spec"]["template"]["spec"].get("tolerations", [])
        self.assertIn(
            {
                "key": "ate.dev/benchmarking",
                "operator": "Equal",
                "value": "true",
                "effect": "NoSchedule",
            },
            tolerations,
        )

    def test_scrape_jobs_include_ate_system_and_apiservers(self):
        cfg = load_prometheus_config()
        jobs = {j["job_name"]: j for j in cfg["scrape_configs"]}
        self.assertIn("kubernetes-pods", jobs)
        self.assertIn("kubernetes-pods-8080", jobs)
        self.assertIn("kubernetes-apiservers", jobs)
        self.assertIn("kubernetes-cadvisor", jobs)

        pods_ns = jobs["kubernetes-pods"]["kubernetes_sd_configs"][0]["namespaces"]["names"]
        self.assertIn("ate-system", pods_ns)
        self.assertIn("benchmarking", pods_ns)

        # telemetry-meter:8889 re-exports raw OTLP metrics alongside substrate_*
        # counts; kubernetes-pods must keep only substrate_* from telemetry-meter
        # while keeping ate_*/atelet_* from direct ate-system scrapes so nothing
        # is double-counted.
        pods_metric_rules = jobs["kubernetes-pods"]["metric_relabel_configs"]
        for metric_name in ("substrate_spans_total", "substrate_datapoints_total"):
            self.assertIsNotNone(
                apply_metric_relabel_configs(
                    {
                        "namespace": "benchmarking",
                        "pod": "telemetry-meter-abc",
                        "__name__": metric_name,
                    },
                    pods_metric_rules,
                ),
                f"telemetry-meter must keep {metric_name}",
            )
        for dup_name in (
            "atelet_snapshot_size_bytes_count",
            "ate_actor_stats_sampled_actors",
            "ate_actor_lifecycle_operation_duration_seconds_bucket",
            "ate_workerpool_workers",
            "rpc_server_duration_seconds_count",
        ):
            self.assertIsNone(
                apply_metric_relabel_configs(
                    {
                        "namespace": "benchmarking",
                        "pod": "telemetry-meter-abc",
                        "__name__": dup_name,
                    },
                    pods_metric_rules,
                ),
                f"telemetry-meter must drop duplicate {dup_name}",
            )
            self.assertIsNotNone(
                apply_metric_relabel_configs(
                    {
                        "namespace": "ate-system",
                        "pod": "atelet-xyz",
                        "__name__": dup_name,
                    },
                    pods_metric_rules,
                ),
                f"ate-system direct scrape must keep {dup_name}",
            )

        pods_8080_rules = jobs["kubernetes-pods-8080"]["relabel_configs"]
        self.assertIsNotNone(
            apply_metric_relabel_configs(
                {
                    "__meta_kubernetes_pod_container_port_name": "metrics",
                    "__meta_kubernetes_pod_container_port_number": "8080",
                    "__address__": "10.0.0.5:8080",
                },
                pods_8080_rules,
            )
        )
        self.assertIsNone(
            apply_metric_relabel_configs(
                {
                    "__meta_kubernetes_pod_container_port_name": "metrics",
                    "__meta_kubernetes_pod_container_port_number": "9090",
                    "__address__": "10.0.0.6:9090",
                },
                pods_8080_rules,
            )
        )

        apiserver_rules = jobs["kubernetes-apiservers"]["metric_relabel_configs"]
        for kept in (
            "process_cpu_seconds_total",
            "process_resident_memory_bytes",
            "go_memstats_heap_inuse_bytes",
            "apiserver_request_total",
            "apiserver_request_duration_seconds_bucket",
            "apiserver_flowcontrol_current_executing_seats",
            "apiserver_storage_objects",
        ):
            self.assertIsNotNone(
                apply_metric_relabel_configs({"__name__": kept}, apiserver_rules),
                kept,
            )
        self.assertIsNone(
            apply_metric_relabel_configs(
                {"__name__": "etcd_debugging_mvcc_keys_total"}, apiserver_rules
            )
        )

    def test_cadvisor_relabel_drops_actor_subcgroups_and_preserves_worker_and_oom(self):
        cfg = load_prometheus_config()
        cadvisor = next(
            j for j in cfg["scrape_configs"] if j["job_name"] == "kubernetes-cadvisor"
        )
        self.assertEqual(cadvisor["scrape_interval"], "60s")
        self.assertEqual(cadvisor["scrape_timeout"], "45s")
        rules = cadvisor["metric_relabel_configs"]

        # 1. Host root cgroup (id="/", container="") is relabeled to container="node" and kept.
        for node_metric in (
            "container_memory_working_set_bytes",
            "container_pressure_cpu_waiting_seconds_total",
            "container_cpu_usage_seconds_total",
        ):
            node_res = apply_metric_relabel_configs(
                {"__name__": node_metric, "id": "/", "container": ""},
                rules,
            )
            self.assertIsNotNone(node_res, node_metric)
            self.assertEqual(node_res["container"], "node")

        # 2. Machine capacity series are kept.
        for machine_metric in ("machine_cpu_cores", "machine_memory_bytes"):
            self.assertIsNotNone(
                apply_metric_relabel_configs(
                    {"__name__": machine_metric, "id": "/", "container": ""}, rules
                )
            )

        # 3. Worker container and delegated /worker leaf series are kept.
        worker_id = (
            "/kubepods.slice/kubepods-burstable.slice/"
            "kubepods-burstable-pod123.slice/cri-containerd-worker.scope"
        )
        for m_name in (
            "container_memory_working_set_bytes",
            "container_cpu_usage_seconds_total",
            "container_pressure_cpu_waiting_seconds_total",
            "container_cpu_cfs_throttled_seconds_total",
            "container_oom_events_total",
        ):
            self.assertIsNotNone(
                apply_metric_relabel_configs(
                    {"__name__": m_name, "id": worker_id, "container": "worker"}, rules
                ),
                f"worker container {m_name}",
            )
            self.assertIsNotNone(
                apply_metric_relabel_configs(
                    {"__name__": m_name, "id": f"{worker_id}/worker", "container": ""}, rules
                ),
                f"worker leaf {m_name}",
            )

        # 4. Pod cgroup rollup keeps PSI and network, but drops empty-container memory/CPU/CFS duplicates.
        pod_id = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod123.slice"
        self.assertIsNotNone(
            apply_metric_relabel_configs(
                {
                    "__name__": "container_pressure_cpu_waiting_seconds_total",
                    "id": pod_id,
                    "container": "",
                },
                rules,
            )
        )
        for dup_metric in (
            "container_memory_working_set_bytes",
            "container_memory_rss",
            "container_spec_memory_limit_bytes",
            "container_cpu_usage_seconds_total",
            "container_cpu_cfs_throttled_seconds_total",
        ):
            self.assertIsNone(
                apply_metric_relabel_configs(
                    {"__name__": dup_metric, "id": pod_id, "container": ""}, rules
                ),
                dup_metric,
            )

        # 5. Per-actor sandbox sub-cgroups drop resource metrics but preserve container_oom_events_total.
        for sub_id in (
            f"{worker_id}/sb-actor-001",
            f"{worker_id}/actor-001",
            f"{worker_id}/actor-001-_sandbox",
            f"{pod_id}/cri-containerd-actor001.scope/sandbox",
            f"{pod_id}/ate-actors/actor-001",
            "/ate-actors/actor-001",
        ):
            for dropped in (
                "container_memory_working_set_bytes",
                "container_memory_rss",
                "container_cpu_usage_seconds_total",
                "container_pressure_cpu_waiting_seconds_total",
                "container_pressure_memory_waiting_seconds_total",
                "container_cpu_cfs_throttled_seconds_total",
                "container_fs_reads_bytes_total",
                "container_network_receive_bytes_total",
            ):
                self.assertIsNone(
                    apply_metric_relabel_configs(
                        {"__name__": dropped, "id": sub_id, "container": ""}, rules
                    ),
                    f"{dropped} on {sub_id}",
                )
            self.assertIsNotNone(
                apply_metric_relabel_configs(
                    {
                        "__name__": "container_oom_events_total",
                        "id": sub_id,
                        "container": "",
                    },
                    rules,
                ),
                f"container_oom_events_total on {sub_id}",
            )


class DeclarativeWorkloadHardeningTest(unittest.TestCase):
    """Verifies timeout defaults and bounded retries in declarative workload helpers."""

    def test_wait_timeout_defaults_by_cluster_size(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("ATE_INSTALL_CLUSTER_SIZE", None)
            self.assertEqual(workers.default_wait_timeout_secs(), 300)
            self.assertEqual(workload_util.wait_timeout(None), 300)
            self.assertEqual(workers.config({"name": "t"}).wait_timeout_secs, 300)

        for size in ("size10", "size100"):
            with mock.patch.dict(os.environ, {"ATE_INSTALL_CLUSTER_SIZE": size}, clear=False):
                self.assertEqual(workers.default_wait_timeout_secs(), 900)
                self.assertEqual(workload_util.wait_timeout(None), 900)
                self.assertEqual(workers.config({"name": "t"}).wait_timeout_secs, 900)

    def test_otlp_endpoint_retries_transient_failure(self):
        results = iter([
            subprocess.CompletedProcess([], 1, stdout="", stderr="transient apiserver timeout"),
            subprocess.CompletedProcess([], 0, stdout="http://otel:4317\n", stderr=""),
        ])
        with (
            mock.patch("actortemplates.subprocess.run", side_effect=lambda *a, **kw: next(results)),
            mock.patch("actortemplates.time.sleep") as mock_sleep,
        ):
            self.assertEqual(actortemplates.otlp_endpoint(), "http://otel:4317")
            self.assertEqual(mock_sleep.call_count, 1)

    def test_apply_retries_transient_template_create_failure(self):
        manifest = "metadata:\n  atespace: benchmark-workloads\n  name: glutton\n"
        create_attempts = 0

        def fake_run(cmd, **kwargs):
            nonlocal create_attempts
            if "create" in cmd and "actor-template" in cmd:
                create_attempts += 1
                if create_attempts == 1:
                    raise subprocess.CalledProcessError(1, cmd)
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        def fake_subproc(cmd, **kwargs):
            if "get" in cmd and "actors" in cmd:
                return subprocess.CompletedProcess(cmd, 0, stdout="{}", stderr="")
            if "get" in cmd and "actor-template" in cmd:
                return subprocess.CompletedProcess(
                    cmd, 0, stdout='{"metadata":{"uid":"u1"},"status":{"goldenSnapshotStatus":{"goldenTag":{"name":"g1"}}}}', stderr=""
                )
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        actortemplates.build_kubectl_ate.cache_clear()
        with (
            mock.patch("actortemplates.run", side_effect=fake_run),
            mock.patch("actortemplates.subprocess.run", side_effect=fake_subproc),
            mock.patch("actortemplates.time.sleep") as mock_sleep,
        ):
            actortemplates.apply([manifest])
        self.assertEqual(create_attempts, 2)
        self.assertEqual(mock_sleep.call_count, 1)


if __name__ == "__main__":
    unittest.main()
