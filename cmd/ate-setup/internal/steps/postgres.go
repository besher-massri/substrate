// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package steps

import (
	"bytes"
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
	"go.ate.dev/substrate/cmd/ate-setup/internal/log"
	"go.ate.dev/substrate/pkg/postgressetup"
)

// bundledPostgresHost is where ate-api-server reaches the bundled PostgreSQL.
const bundledPostgresHost = "postgres.ate-system.svc:5432"

// Each bundled connection presents a certificate for its own login user.
func bundledPostgresDSN(user string) string {
	bundle := "/run/postgres.podcert.ate.dev/" + user + ".pem"
	return fmt.Sprintf("postgresql://%s@%s/atepg?sslmode=verify-full&sslrootcert=/run/servicedns.podcert.ate.dev/trust-bundle.pem&sslcert=%s&sslkey=%s", user, bundledPostgresHost, bundle, bundle)
}

// usesBundledPostgres reports whether a connection string names the bundled
// PostgreSQL.
func usesBundledPostgres(dsn string) bool {
	u, err := url.Parse(dsn)
	return err == nil && u.Host == bundledPostgresHost
}

func (e *Env) postgresReadWriteConnectionStrings() (string, string, error) {
	if e.Cfg.PostgresReadWriteRole != config.DefaultPostgresReadWriteRole ||
		e.Cfg.PostgresOwnerRole != config.DefaultPostgresOwnerRole ||
		e.Cfg.PostgresSchemaName() != config.DefaultPostgresSchema {
		return "", "", fmt.Errorf("bundled PostgreSQL requires roles %q and %q and schema %q",
			config.DefaultPostgresReadWriteRole, config.DefaultPostgresOwnerRole, config.DefaultPostgresSchema)
	}
	readWriteDSN := bundledPostgresDSN(postgressetup.ReadWriteUser)
	if e.Cfg.Size10() {
		readWriteDSN += config.Size10PostgresPoolParams
	}
	return readWriteDSN, bundledPostgresDSN(postgressetup.OwnerUser), nil
}

// setupBundledPostgres creates the fixed development identities before ateapi
// starts. Administrator credentials stay inside the PostgreSQL pod.
func (e *Env) setupBundledPostgres(ctx context.Context) error {
	log.Step("setup_bundled_postgres")
	var stdout, stderr bytes.Buffer
	command := []string{
		"psql", "--no-psqlrc", "--set=ON_ERROR_STOP=1", "--username", "postgres", "--dbname", "atepg",
	}
	command = append(command, postgressetup.DefaultConfig().PSQLArgs()...)
	err := e.Kube.Exec(ctx, e.Namespace(), "postgres-0", "postgres", command,
		strings.NewReader(postgressetup.Script()), &stdout, &stderr)
	if err != nil {
		if detail := strings.TrimSpace(stderr.String()); detail != "" {
			return fmt.Errorf("setting up bundled PostgreSQL identities: %w: %s", err, detail)
		}
		return fmt.Errorf("setting up bundled PostgreSQL identities: %w", err)
	}
	return nil
}

func (e *Env) waitAndSetupBundledPostgres(ctx context.Context) error {
	timeout := e.Cfg.WaitTimeout(BootstrapTimeout)
	if e.Cfg.Size10() {
		timeout = e.rolloutTimeout()
	}
	if err := e.Kube.RolloutStatus(ctx, kube.KindStatefulSet, e.Namespace(), "postgres", timeout); err != nil {
		return err
	}
	return e.setupBundledPostgres(ctx)
}

// The size10 PostgreSQL container. Deliberately no CPU limit: under
// --cordon-system-infra-components the dedicated ate-postgres pool keeps the
// pod alone on its node, so a limit would only add CFS throttling on
// checkpoint and autovacuum bursts. Without that flag the pod shares whatever
// node fits the request, and the missing limit lets it contend with its
// neighbors. Memory request == limit keeps eviction ordering equivalent to a
// Guaranteed pod, which matters because postgres cannot release
// shared_buffers under pressure. postgres-size10/postgres-config-patch.yaml
// is tuned to these numbers, so they move together.
const (
	size10PostgresCPURequest  = "80"
	size10PostgresMemory      = "140Gi"
	size100PostgresCPURequest = "160"
	size100PostgresMemory     = "1000Gi"
	size100PostgresStorage    = "1000Gi"
	// size100HighMemMinCPU and size100HighMemMinMemoryBytes define the minimum
	// allocatable capacity of a dedicated high-memory PostgreSQL node (such as
	// c3d-highmem-180) before size100 upsizes PostgreSQL to 512GB shared_buffers
	// and a 1000Gi container.
	size100HighMemMinCPU         = 160
	size100HighMemMinMemoryBytes = 1024 << 30
)

// postgresPoolSelector selects the nodes of the pool the
// cordon-system-infra-components component pins the bundled PostgreSQL to.
const postgresPoolSelector = "ate.dev/workloadType=ate-postgres"

// postgresPlan says where ateapi's store comes from: the bundled StatefulSet,
// or something the installer does not deploy. It gates both applying the
// StatefulSet and waiting on its rollout, since waiting on an object that will
// never exist only fails at the timeout.
type postgresPlan struct {
	// bundled selects the in-cluster StatefulSet.
	bundled bool
	// external names what replaces it, for the log line. A DSN aimed at a
	// database that was never deployed otherwise surfaces only as an
	// ate-api-server rollout timeout minutes later, with nothing pointing at
	// the cause.
	external string
}

// planPostgres decides between the bundled database and an external one,
// configured either as an explicit DSN or as a Cloud SQL instance — the
// latter possibly adopted from the cluster.
func (e *Env) planPostgres(ctx context.Context) (postgresPlan, error) {
	if e.Cfg.PostgresReadWriteConnectionString != "" {
		return postgresPlan{external: "ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING"}, nil
	}
	instance, err := e.resolveCloudSQLInstance(ctx)
	if err != nil {
		return postgresPlan{}, err
	}
	if instance != "" {
		return postgresPlan{external: "Cloud SQL instance " + instance}, nil
	}
	return postgresPlan{bundled: true}, nil
}

// deployPostgres applies, waits for, and sets up bundled PostgreSQL, or logs
// that it was skipped in favor of an external database.
func (e *Env) deployPostgres(ctx context.Context, plan postgresPlan) error {
	if !plan.bundled {
		log.Stepf("Skipping bundled PostgreSQL: external database configured (%s)", plan.external)
		return nil
	}
	if err := e.applyPostgres(ctx); err != nil {
		return err
	}
	return e.waitAndSetupBundledPostgres(ctx)
}

// postgresManifestPath is the bundled PostgreSQL manifest for the environment:
// the kind overlay trims the StatefulSet to a laptop, the base file is sized
// for a real node.
func (e *Env) postgresManifestPath() string {
	if e.Cfg.Kind {
		return e.Cfg.Manifest("kind", "postgres")
	}
	return e.Cfg.Manifest("postgres", "postgres.yaml")
}

// applyPostgres renders and applies the bundled PostgreSQL StatefulSet at the
// selected cluster size.
func (e *Env) applyPostgres(ctx context.Context) error {
	if err := e.requirePostgresPool(ctx); err != nil {
		return err
	}
	highMem := e.Cfg.Size100() && postgresNodeFitsHighMem(e.postgresPoolNode(ctx))
	objs, err := e.postgresObjectsWithSizing(highMem)
	if err != nil {
		return err
	}
	return e.Kube.Apply(ctx, objs)
}

// postgresObjects renders the bundled PostgreSQL objects with the configured
// StorageClass and cluster size applied (assuming a standard PostgreSQL node).
func (e *Env) postgresObjects() ([]*unstructured.Unstructured, error) {
	return e.postgresObjectsWithSizing(false)
}

// postgresObjectsWithSizing renders the bundled PostgreSQL objects with the
// configured StorageClass and cluster size applied. When highMem is true under
// size100, PostgreSQL is tuned for a dedicated high-memory node (>= 160 vCPUs,
// >= 1 TiB RAM).
//
// The changes are made to the rendered objects rather than patched onto the
// cluster after a base apply: one apply means one rollout, and the pod the
// rollout wait sees is the resized one. It also means a later server-side
// apply of the same objects cannot half-revert them, which a post-apply patch
// under a different field manager would be exposed to.
func (e *Env) postgresObjectsWithSizing(highMem bool) ([]*unstructured.Unstructured, error) {
	manifest, err := e.render(e.postgresManifestPath())
	if err != nil {
		return nil, err
	}
	objs, err := kube.DecodeManifestBytes(manifest)
	if err != nil {
		return nil, err
	}
	if class := e.Cfg.PostgresStorageClass; class != "" {
		log.Stepf("Using StorageClass %s for the bundled PostgreSQL volume", class)
		if err := setPostgresStorageClass(objs, class); err != nil {
			return nil, err
		}
	}
	if e.Cfg.Size10() {
		log.Step("apply_postgres_size10_overrides")
		conf, err := os.ReadFile(e.Cfg.Manifest("postgres-size10", "postgres-config-patch.yaml"))
		if err != nil {
			return nil, fmt.Errorf("while reading the size10 postgres config: %w", err)
		}
		if err := applyPostgresSize10Overrides(objs, conf); err != nil {
			return nil, err
		}
		if e.Cfg.Size100() {
			log.Step("apply_postgres_size100_overrides")
			if err := applyPostgresSize100Overrides(objs, highMem); err != nil {
				return nil, err
			}
		}
	}
	return objs, nil
}

// setPostgresStorageClass sets the StorageClass of the StatefulSet's data
// volume claim. A claim without one gets the cluster default, which some
// machine series cannot attach.
func setPostgresStorageClass(objs []*unstructured.Unstructured, class string) error {
	for _, obj := range objs {
		if obj.GetKind() != "StatefulSet" || obj.GetName() != "postgres" {
			continue
		}
		claims, _, err := unstructured.NestedSlice(obj.Object, "spec", "volumeClaimTemplates")
		if err != nil {
			return fmt.Errorf("while reading the volume claims of %s: %w", kube.Describe(obj), err)
		}
		for i, c := range claims {
			claim, ok := c.(map[string]any)
			if !ok {
				continue
			}
			if name, _, _ := unstructured.NestedString(claim, "metadata", "name"); name != "data" {
				continue
			}
			if err := unstructured.SetNestedField(claim, class, "spec", "storageClassName"); err != nil {
				return fmt.Errorf("while setting the StorageClass on %s: %w", kube.Describe(obj), err)
			}
			claims[i] = claim
			return unstructured.SetNestedSlice(obj.Object, claims, "spec", "volumeClaimTemplates")
		}
		return fmt.Errorf("%s has no data volume claim to set the StorageClass on", kube.Describe(obj))
	}
	return fmt.Errorf("the postgres manifest has no statefulset/postgres to set the StorageClass on")
}

// requirePostgresPool refuses to apply the bundled PostgreSQL under
// --cordon-system-infra-components when no node carries the ate-postgres
// label. The StatefulSet deletes its running pod before creating the
// replacement, so without the pool the database goes down and the new pod
// stays Pending.
func (e *Env) requirePostgresPool(ctx context.Context) error {
	if !e.Cfg.CordonSystemInfraComponents {
		return nil
	}
	nodes, err := e.Kube.Typed.CoreV1().Nodes().List(ctx, metav1.ListOptions{
		LabelSelector: postgresPoolSelector,
		Limit:         1,
	})
	if err != nil {
		return fmt.Errorf("while listing the %s nodes: %w", postgresPoolSelector, err)
	}
	if len(nodes.Items) == 0 {
		return fmt.Errorf("--cordon-system-infra-components pins the bundled PostgreSQL to nodes labeled %s, and the cluster has none: "+
			"create a one-node pool labeled and tainted %s:NoSchedule in the zone of the postgres volume first "+
			"(see docs/architecture.md#system-infra-isolation)", postgresPoolSelector, postgresPoolSelector)
	}
	return nil
}

// postgresPoolNode returns one node matching postgresPoolSelector, or nil when
// the client is unavailable or no matching node exists.
func (e *Env) postgresPoolNode(ctx context.Context) *corev1.Node {
	if e.Kube == nil || e.Kube.Typed == nil {
		return nil
	}
	nodes, err := e.Kube.Typed.CoreV1().Nodes().List(ctx, metav1.ListOptions{
		LabelSelector: postgresPoolSelector,
		Limit:         1,
	})
	if err != nil || len(nodes.Items) == 0 {
		return nil
	}
	return &nodes.Items[0]
}

// postgresNodeFitsHighMem reports whether node has enough allocatable CPU and
// memory to host the size100 high-memory PostgreSQL configuration (512GB
// shared_buffers, 1000Gi memory request/limit, 160 vCPU request).
func postgresNodeFitsHighMem(node *corev1.Node) bool {
	if node == nil {
		return false
	}
	cpu := node.Status.Allocatable.Cpu()
	mem := node.Status.Allocatable.Memory()
	return cpu != nil && mem != nil &&
		cpu.Value() >= size100HighMemMinCPU &&
		mem.Value() >= size100HighMemMinMemoryBytes
}

// applyPostgresSize10Overrides resizes the bundled PostgreSQL objects in place
// for a dedicated node: the postgresql.conf the ConfigMap carries is replaced
// with the size10 tuning, and the StatefulSet container is given the size10
// resources.
//
// confPatch is postgres-size10/postgres-config-patch.yaml, a merge patch over
// the ConfigMap's data. Only the keys it names are replaced, so pg_hba.conf and
// reload-tls.sh stay with the base file that owns them.
func applyPostgresSize10Overrides(objs []*unstructured.Unstructured, confPatch []byte) error {
	var patch struct {
		Data map[string]string `json:"data"`
	}
	if err := yaml.Unmarshal(confPatch, &patch); err != nil {
		return fmt.Errorf("while parsing the size10 postgres config patch: %w", err)
	}
	if patch.Data["postgresql.conf"] == "" {
		return fmt.Errorf("the size10 postgres config patch carries no postgresql.conf")
	}

	var configMap, statefulSet *unstructured.Unstructured
	for _, obj := range objs {
		if obj.GetNamespace() != NamespaceAteSystem {
			continue
		}
		switch {
		case obj.GetKind() == "ConfigMap" && obj.GetName() == "postgres-config":
			configMap = obj
		case obj.GetKind() == "StatefulSet" && obj.GetName() == "postgres":
			statefulSet = obj
		}
	}
	if configMap == nil {
		return fmt.Errorf("the postgres manifest has no configmap/postgres-config to resize")
	}
	if statefulSet == nil {
		return fmt.Errorf("the postgres manifest has no statefulset/postgres to resize")
	}

	for key, value := range patch.Data {
		if err := unstructured.SetNestedField(configMap.Object, value, "data", key); err != nil {
			return fmt.Errorf("while setting %s on %s: %w", key, kube.Describe(configMap), err)
		}
	}

	containers, found, err := unstructured.NestedSlice(statefulSet.Object, "spec", "template", "spec", "containers")
	if err != nil || !found || len(containers) == 0 {
		return fmt.Errorf("%s has no containers to resize", kube.Describe(statefulSet))
	}
	container, ok := containers[0].(map[string]any)
	if !ok {
		return fmt.Errorf("%s: container 0 is not an object", kube.Describe(statefulSet))
	}
	unstructured.RemoveNestedField(container, "resources", "limits", "cpu")
	for _, field := range []struct {
		path  []string
		value string
	}{
		{[]string{"resources", "requests", "cpu"}, size10PostgresCPURequest},
		{[]string{"resources", "requests", "memory"}, size10PostgresMemory},
		{[]string{"resources", "limits", "memory"}, size10PostgresMemory},
	} {
		if err := unstructured.SetNestedField(container, field.value, field.path...); err != nil {
			return fmt.Errorf("while setting %v on %s: %w", field.path, kube.Describe(statefulSet), err)
		}
	}
	containers[0] = container
	if err := unstructured.SetNestedSlice(statefulSet.Object, containers, "spec", "template", "spec", "containers"); err != nil {
		return fmt.Errorf("while resizing %s: %w", kube.Describe(statefulSet), err)
	}
	return nil
}

// setPostgresConfParam replaces the value of an existing key = ... line in
// postgresql.conf, or appends key = value if no matching line exists.
func setPostgresConfParam(conf, key, value string) string {
	lines := strings.Split(conf, "\n")
	prefix := key + " ="
	replaced := false
	for i, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), prefix) {
			lines[i] = key + " = " + value
			replaced = true
		}
	}
	if !replaced {
		lines = append(lines, key+" = "+value)
	}
	return strings.Join(lines, "\n")
}

// applyPostgresSize100Overrides tunes PostgreSQL for the size100 multi-replica
// control-plane profile. On standard nodes it raises max_connections to 2000,
// max_wal_size to 64GB, checkpoint_timeout to 60min, and aggressive bgwriter
// pacing while keeping the size10 container memory footprint (140Gi / 35GB
// shared_buffers). When highMem is true (a dedicated >= 160 vCPU / >= 1 TiB
// node such as c3d-highmem-180), it additionally raises shared_buffers to
// 512GB, effective_cache_size to 800GB, maintenance_work_mem to 16GB,
// max_wal_size to 192GB, the data PVC to 1000Gi, and the StatefulSet container
// to 160 vCPU / 1000Gi RAM.
func applyPostgresSize100Overrides(objs []*unstructured.Unstructured, highMem bool) error {
	var configMap, statefulSet *unstructured.Unstructured
	for _, obj := range objs {
		if obj.GetNamespace() != NamespaceAteSystem {
			continue
		}
		switch {
		case obj.GetKind() == "ConfigMap" && obj.GetName() == "postgres-config":
			configMap = obj
		case obj.GetKind() == "StatefulSet" && obj.GetName() == "postgres":
			statefulSet = obj
		}
	}
	if configMap == nil {
		return fmt.Errorf("the postgres manifest has no configmap/postgres-config to resize for size100")
	}
	conf, _, err := unstructured.NestedString(configMap.Object, "data", "postgresql.conf")
	if err != nil || conf == "" {
		return fmt.Errorf("%s carries no postgresql.conf to resize for size100", kube.Describe(configMap))
	}
	conf = setPostgresConfParam(conf, "max_connections", "2000")
	conf = setPostgresConfParam(conf, "checkpoint_timeout", "60min")
	conf = setPostgresConfParam(conf, "bgwriter_delay", "10ms")
	conf = setPostgresConfParam(conf, "bgwriter_lru_maxpages", "1000")
	conf = setPostgresConfParam(conf, "bgwriter_lru_multiplier", "4.0")
	if highMem {
		conf = setPostgresConfParam(conf, "shared_buffers", "512GB")
		conf = setPostgresConfParam(conf, "effective_cache_size", "800GB")
		conf = setPostgresConfParam(conf, "maintenance_work_mem", "16GB")
		conf = setPostgresConfParam(conf, "max_wal_size", "192GB")
	} else {
		conf = setPostgresConfParam(conf, "max_wal_size", "64GB")
	}
	if err := unstructured.SetNestedField(configMap.Object, conf, "data", "postgresql.conf"); err != nil {
		return err
	}
	if !highMem {
		return nil
	}
	if statefulSet == nil {
		return fmt.Errorf("the postgres manifest has no statefulset/postgres to resize for size100")
	}
	if claims, found, err := unstructured.NestedSlice(statefulSet.Object, "spec", "volumeClaimTemplates"); err == nil && found {
		for i, c := range claims {
			claim, ok := c.(map[string]any)
			if !ok {
				continue
			}
			if name, _, _ := unstructured.NestedString(claim, "metadata", "name"); name == "data" {
				if err := unstructured.SetNestedField(claim, size100PostgresStorage, "spec", "resources", "requests", "storage"); err != nil {
					return fmt.Errorf("while setting size100 storage on %s: %w", kube.Describe(statefulSet), err)
				}
				claims[i] = claim
				if err := unstructured.SetNestedSlice(statefulSet.Object, claims, "spec", "volumeClaimTemplates"); err != nil {
					return fmt.Errorf("while updating volumeClaimTemplates on %s: %w", kube.Describe(statefulSet), err)
				}
				break
			}
		}
	}
	containers, found, err := unstructured.NestedSlice(statefulSet.Object, "spec", "template", "spec", "containers")
	if err != nil || !found || len(containers) == 0 {
		return fmt.Errorf("%s has no containers to resize for size100", kube.Describe(statefulSet))
	}
	container, ok := containers[0].(map[string]any)
	if !ok {
		return fmt.Errorf("%s: container 0 is not an object", kube.Describe(statefulSet))
	}
	for _, field := range []struct {
		path  []string
		value string
	}{
		{[]string{"resources", "requests", "cpu"}, size100PostgresCPURequest},
		{[]string{"resources", "requests", "memory"}, size100PostgresMemory},
		{[]string{"resources", "limits", "memory"}, size100PostgresMemory},
	} {
		if err := unstructured.SetNestedField(container, field.value, field.path...); err != nil {
			return fmt.Errorf("while setting %v on %s: %w", field.path, kube.Describe(statefulSet), err)
		}
	}
	containers[0] = container
	return unstructured.SetNestedSlice(statefulSet.Object, containers, "spec", "template", "spec", "containers")
}

// DeployPostgres deploys the experimental single-replica PostgreSQL
// StatefulSet on its own.
func (e *Env) DeployPostgres(ctx context.Context) error {
	log.Step("deploy_postgres")

	if err := e.EnsureAteSystemNamespace(ctx); err != nil {
		return err
	}

	// The StatefulSet's projected serving certificate is issued by this
	// controller. Applying it here makes `deploy postgres` usable on a fresh
	// cluster as well as after `deploy ate-system`.
	if err := e.DeployPodCertificateController(ctx); err != nil {
		return err
	}

	return e.deployPostgres(ctx, postgresPlan{bundled: true})
}
