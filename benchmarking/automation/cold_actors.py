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

"""Cold-actor seeding helpers for high-registration-count (ENVELOPE_N_REG) scale runs.

When ENVELOPE_N_REG is set to a count larger than the test's participating
actors, prepopulate() runs an Indexed Kubernetes Job of boomer-worker pods
to register the remaining cold actors in PostgreSQL via real CreateActor gRPC
calls before the benchmark runner Job starts.
"""

from collections.abc import Iterable
import os
import subprocess
from typing import Any

import actortemplates
from util import run, run_no_check

_SEED_RBAC_MANIFEST = """\
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: automated-benchmarking-permissions
  namespace: ate-system
subjects:
- kind: ServiceAccount
  name: benchmark-runner
  namespace: benchmarking
roleRef:
  kind: Role
  name: atelet-endpointslices
  apiGroup: rbac.authorization.k8s.io
"""

_DROP_FKS_SQL = """\
SET ROLE substrate_owner;
SET search_path TO substrate;
ALTER TABLE actor_egress_policies DROP CONSTRAINT IF EXISTS actor_egress_policies_atespace_actor_name_fkey;
ALTER TABLE actors DROP CONSTRAINT IF EXISTS actors_atespace_fkey;
"""

_RESTORE_FKS_SQL = """\
SET ROLE substrate_owner;
SET search_path TO substrate;
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conname = 'actors_atespace_fkey'
      AND connamespace = 'substrate'::regnamespace
  ) THEN
    ALTER TABLE actors ADD CONSTRAINT actors_atespace_fkey
      FOREIGN KEY (atespace) REFERENCES atespaces(name) ON DELETE RESTRICT NOT VALID;
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conname = 'actor_egress_policies_atespace_actor_name_fkey'
      AND connamespace = 'substrate'::regnamespace
  ) THEN
    ALTER TABLE actor_egress_policies ADD CONSTRAINT actor_egress_policies_atespace_actor_name_fkey
      FOREIGN KEY (atespace, actor_name) REFERENCES actors(atespace, name) ON DELETE CASCADE NOT VALID;
  END IF;
END
$$;
ANALYZE actors;
RESET ROLE;
CHECKPOINT;
"""


def _extract_int_flag(flags: Iterable[str], name: str, default: int) -> int:
    prefix = f"--{name}="
    flags_list = [str(f) for f in flags]
    for i, f in enumerate(flags_list):
        if f.startswith(prefix):
            try:
                return int(f[len(prefix):])
            except ValueError:
                return default
        if f == f"--{name}" and i + 1 < len(flags_list):
            try:
                return int(flags_list[i + 1])
            except ValueError:
                return default
    return default


def _extract_float_flag(flags: Iterable[str], name: str, default: float) -> float:
    prefix = f"--{name}="
    flags_list = [str(f) for f in flags]
    for i, f in enumerate(flags_list):
        if f.startswith(prefix):
            try:
                return float(f[len(prefix):])
            except ValueError:
                return default
        if f == f"--{name}" and i + 1 < len(flags_list):
            try:
                return float(flags_list[i + 1])
            except ValueError:
                return default
    return default


def participating_actors(test: dict[str, Any]) -> int:
    """Compute the number of participating actors the test will register itself."""
    flags = test.get("flags", [])
    users = int(test.get("users", 0)) or _extract_int_flag(flags, "users", 0)
    if users <= 0:
        return 0
    actors_per_user = _extract_int_flag(flags, "actors-per-user", 1)
    hot_actor_prob = _extract_float_flag(flags, "hot-actor-prob", 0.0)
    eff_apu = 1 if hot_actor_prob != 0.0 else actors_per_user
    return min(users, 1_000_000) * eff_apu


def _render_seed_job(
    total_actors: int,
    shard_count: int,
    completions: int,
    start_idx: int,
    seed_template: str,
) -> str:
    return f"""\
apiVersion: batch/v1
kind: Job
metadata:
  name: seed-cold-actors
  namespace: benchmarking
spec:
  completions: {completions}
  parallelism: {completions}
  completionMode: Indexed
  backoffLimit: 4
  ttlSecondsAfterFinished: 3600
  template:
    metadata:
      labels:
        app: seed-cold-actors
    spec:
      restartPolicy: OnFailure
      serviceAccountName: benchmark-runner
      tolerations:
      - key: ate.dev/benchmarking
        operator: Equal
        value: "true"
        effect: NoSchedule
      containers:
      - name: seeder
        image: ko://go.ate.dev/substrate/cmd/benchmarking/boomer-worker
        args:
        - "--seed-cold-actors={total_actors}"
        - "--seed-start={start_idx}"
        - "--seed-count={shard_count}"
        - "--seed-concurrency=256"
        - "--seed-atespace=benchmark"
        - "--seed-template={seed_template}"
        resources:
          requests:
            cpu: "2"
            memory: "2Gi"
        volumeMounts:
        - name: servicedns-ca
          mountPath: /run/servicedns-ca
          readOnly: true
        - name: podidentity
          mountPath: /run/podidentity.podcert.ate.dev
          readOnly: true
      volumes:
      - name: servicedns-ca
        projected:
          sources:
          - clusterTrustBundle:
              signerName: servicedns.podcert.ate.dev/identity
              labelSelector:
                matchLabels:
                  podcert.ate.dev/canarying: live
              path: ca.crt
      - name: podidentity
        projected:
          sources:
          - podCertificate:
              signerName: podidentity.podcert.ate.dev/identity
              keyType: ECDSAP256
              credentialBundlePath: credential-bundle.pem
"""


def _run_seed_job(
    total_actors: int,
    shard_count: int,
    completions: int = 32,
    start_idx: int = 0,
) -> None:
    ns_yaml = run(
        ["kubectl", "create", "namespace", "benchmarking", "--dry-run=client", "-o", "yaml"],
        stdout=subprocess.PIPE,
        text=True,
    ).stdout
    run(["kubectl", "apply", "-f", "-"], input=ns_yaml, text=True)
    run(["kubectl", "label", "namespace", "benchmarking", "ate.dev/api-access=true", "--overwrite"])
    sa_yaml = run(
        [
            "kubectl", "create", "serviceaccount", "benchmark-runner",
            "--namespace=benchmarking", "--dry-run=client", "-o", "yaml",
        ],
        stdout=subprocess.PIPE,
        text=True,
    ).stdout
    run(["kubectl", "apply", "-f", "-"], input=sa_yaml, text=True)
    run(["kubectl", "apply", "-f", "-"], input=_SEED_RBAC_MANIFEST, text=True)
    run_no_check(["kubectl", "delete", "job", "seed-cold-actors", "--namespace=benchmarking", "--ignore-not-found"])

    use_ate_env = os.environ.get("ENVELOPE_USE_ATE_ENV", "").strip().lower() in ("true", "1")
    seed_template = "benchmark-workloads/ate-env" if use_ate_env else "benchmark-workloads/glutton"
    job_manifest = _render_seed_job(total_actors, shard_count, completions, start_idx, seed_template)
    run(["hack/run-tool.sh", "ko", "apply", "-f", "-"], input=job_manifest, text=True)
    run([
        "kubectl", "wait", "--for=condition=Complete", "job/seed-cold-actors",
        "--namespace=benchmarking", "--timeout=3600s",
    ])
    run_no_check(["kubectl", "delete", "job", "seed-cold-actors", "--namespace=benchmarking", "--ignore-not-found"])


def _has_bundled_postgres() -> bool:
    got = subprocess.run(
        ["kubectl", "get", "pod", "postgres-0", "--namespace=ate-system"],
        capture_output=True,
        text=True,
    )
    return got.returncode == 0


def _psql(sql: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    cmd = [
        "kubectl", "exec", "-n", "ate-system", "postgres-0", "-c", "postgres", "--",
        "psql", "-U", "postgres", "-d", "atepg", "-v", "ON_ERROR_STOP=1", "-c", sql,
    ]
    return run(cmd, text=True) if check else run_no_check(cmd, text=True)


def prepopulate(test: dict[str, Any]) -> None:
    """Seed (ENVELOPE_N_REG - participating_actors(test)) cold registered actors
    via real CreateActor gRPC calls before the benchmark runner starts.

    No-op when ENVELOPE_N_REG is unset or <= 0.
    """
    n_reg_raw = os.environ.get("ENVELOPE_N_REG", "").strip()
    if not n_reg_raw:
        return
    try:
        n_reg = int(n_reg_raw)
    except ValueError:
        return
    if n_reg <= 0:
        return

    kubectl_ate = actortemplates.build_kubectl_ate()
    actortemplates._run_unless(kubectl_ate, ["create", "atespace", "benchmark"], "AlreadyExists")

    n_participating = participating_actors(test)
    if n_participating <= 0:
        try:
            n_participating = int(os.environ.get("ENVELOPE_N_PARTICIPATING", "1000000"))
        except ValueError:
            n_participating = 1_000_000
    target_cold = n_reg - n_participating
    if target_cold <= 0:
        print(
            f"Skipping cold actor pre-population (ENVELOPE_N_REG={n_reg}, "
            f"n_participating={n_participating}, target_cold={target_cold}).",
            flush=True,
        )
        return

    print(
        f"Seeding {target_cold} cold registered actors in benchmark atespace via CreateActor gRPC...",
        flush=True,
    )
    shard_count = (target_cold + 31) // 32
    if _has_bundled_postgres():
        _psql(_DROP_FKS_SQL)
        try:
            _run_seed_job(target_cold, shard_count, completions=32, start_idx=0)
        finally:
            print(f"Restoring foreign keys and analyzing substrate.actors ({target_cold} cold rows)...", flush=True)
            res = _psql(_RESTORE_FKS_SQL, check=False)
            if res.returncode != 0:
                print("WARN: failed to restore foreign keys on postgres-0", flush=True)
        got = subprocess.run(
            [
                "kubectl", "exec", "-n", "ate-system", "postgres-0", "-c", "postgres", "--",
                "psql", "-U", "postgres", "-d", "atepg", "-Atc",
                "SELECT count(*) FROM substrate.actors WHERE atespace = 'benchmark'",
            ],
            capture_output=True,
            text=True,
        )
        if got.returncode == 0:
            print(f"Verified pre-populated cold registered actors in substrate.actors: {got.stdout.strip()}", flush=True)
    else:
        print(
            f"Bundled postgres-0 pod not present; seeding {target_cold} cold actors without dropping foreign keys.",
            flush=True,
        )
        _run_seed_job(target_cold, shard_count, completions=32, start_idx=0)
