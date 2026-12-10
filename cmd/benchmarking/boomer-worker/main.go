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

// boomer-worker is the Go re-implementation of the GluttonUser locust test.
// It speaks the locust worker protocol via myzhan/boomer, so it appears as a
// regular worker to the Python locust master while sidestepping gevent's
// scheduling tax.
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/myzhan/boomer"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/benchmarking/boomer/boomerutil"
	"go.ate.dev/substrate/internal/benchmarking/boomer/dynconfig"
	bmetrics "go.ate.dev/substrate/internal/benchmarking/boomer/metrics"
	btrace "go.ate.dev/substrate/internal/benchmarking/boomer/trace"
	"go.ate.dev/substrate/internal/benchmarking/boomer/userclass"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	// Register user classes via init():
	"go.ate.dev/substrate/internal/benchmarking/boomer/agentsession"
	_ "go.ate.dev/substrate/internal/benchmarking/boomer/ateenv"
	_ "go.ate.dev/substrate/internal/benchmarking/boomer/glutton"
	_ "go.ate.dev/substrate/internal/benchmarking/boomer/resumepaused"
	_ "go.ate.dev/substrate/internal/benchmarking/boomer/sweperf"
)

func main() {
	var (
		apiEndpoint             = flag.String("api-endpoint", "k8s:///api.ate-system.svc.cluster.local:443", "ateapi gRPC dial target.")
		routerURL               = flag.String("router-url", boomerutil.DefaultRouterURL, "atenet HTTPS router base URL (no trailing slash).")
		atespace                = flag.String("atespace", "benchmark", "Atespace every actor this worker creates lives in. Ensured (CreateAtespace, AlreadyExists is ok) at startup.")
		promAddr                = flag.String("prometheus-addr", ":8001", "Address for the Prometheus /metrics endpoint.")
		configJSON              = flag.String("config-json", "", "Initial dynconfig as a JSON object keyed by locust flag name in snake_case (trace_probability, min_wait_time, ...); the selected user class reads the keys it documents and ignores the rest. Unset keys keep the class's built-in defaults. Each payload the master serves later stands on its own in the same way, so a key it leaves null is back at the default.")
		masterWebPort           = flag.Int("master-web-port", 0, "If non-zero, fetch dynconfig from http://{master-host}:{master-web-port}/boomer-config on each spawn message. Exits if the first fetch fails; later failures keep the last fetched values. {master-host} comes from boomer's existing --master-host flag.")
		configPollInterval      = flag.Duration("config-poll-interval", 10*time.Second, "With --master-web-port, also fetch dynconfig on this interval. A spawn message comes only when the number of users or the spawn rate changes, thus a load shape that changes the sample rate alone needs this. Zero stops the polling.")
		userClass               = flag.String("user-class", "glutton", fmt.Sprintf("Locust user class to run, lowercase; one of %s.", strings.Join(userclass.Names(), "|")))
		actorsPerUser           = flag.Int("actors-per-user", 1, "Number of actors each user (VU) creates and cycles through in round-robin: on iteration i, the user targets actor i%actors-per-user. Startup creates all actors; shutdown hibernates+deletes them.")
		checkAgentSessionScript = flag.String("check-agentsession-script", "", "Validate this agent-session script YAML and exit; nothing else runs. Used by benchmarking/locust/deploy.sh before uploading a script.")
		totalActors             = flag.Int("total-actors", 100, "Total actors to create in the batch (spawn benchmark).")
		spawnConcurrency        = flag.Int("spawn-concurrency", 1, "Number of actors created concurrently (spawn benchmark).")
		actorDeadline           = flag.Float64("actor-deadline", 120, "Per-actor timeout in seconds covering CreateActor + ResumeActor + Ping (spawn benchmark).")
		httpMaxIdleConnsPerHost = flag.Int("http-max-idle-conns-per-host", 30000, "Idle HTTP connections the router client keeps per host. Set it to at least the number of users this worker runs, so each VU reuses its connection to the router across wakes instead of opening a new one per request.")
		seedColdTotal           = flag.Int("seed-cold-actors", 0, "If > 0, seed cold actors via CreateActor gRPC and exit.")
		seedStart               = flag.Int("seed-start", 0, "1-based starting actor index for --seed-cold-actors (or computed from JOB_COMPLETION_INDEX when 0).")
		seedCount               = flag.Int("seed-count", 0, "Number of cold actors for this shard to create when --seed-cold-actors > 0.")
		seedConcurrency         = flag.Int("seed-concurrency", 256, "Number of concurrent CreateActor gRPC streams per pod when --seed-cold-actors > 0.")
		seedAtespace            = flag.String("seed-atespace", "benchmark", "Target atespace for --seed-cold-actors.")
		seedTemplate            = flag.String("seed-template", "benchmark-workloads/glutton", "Target ActorTemplate (atespace/name) for --seed-cold-actors.")
		workerIndex             = flag.Int("worker-index", 0, "0-based index of this boomer-worker instance when running multiple distributed workers (also configurable via BOOMER_WORKER_INDEX).")
		workerCount             = flag.Int("worker-count", 1, "Total number of distributed boomer-worker instances sharing the user pool (also configurable via BOOMER_WORKER_COUNT).")
		preseededColdActors     = flag.Int("preseeded-cold-actors", 0, "Number of pre-seeded cold actors (sb-cold-1..sb-cold-N) already registered in the atespace; cold IDs above this count are created lazily.")
	)
	// boomer.Run will call flag.Parse() if we haven't yet; calling here so
	// our flag-derived values are usable before that.
	flag.Parse()

	if *workerIndex == 0 {
		if v := strings.TrimSpace(os.Getenv("BOOMER_WORKER_INDEX")); v != "" {
			if parsed, err := strconv.Atoi(v); err == nil && parsed >= 0 {
				*workerIndex = parsed
			}
		}
	}
	if *workerCount == 1 {
		if v := strings.TrimSpace(os.Getenv("BOOMER_WORKER_COUNT")); v != "" {
			if parsed, err := strconv.Atoi(v); err == nil && parsed >= 1 {
				*workerCount = parsed
			}
		}
	}

	class := strings.ToLower(*userClass)

	if *actorsPerUser < 1 {
		slog.Error("fatal: --actors-per-user must be >= 1",
			slog.Int("actors_per_user", *actorsPerUser))
		os.Exit(1)
	}

	if *totalActors < 1 {
		slog.Error("fatal: --total-actors must be >= 1",
			slog.Int("total_actors", *totalActors))
		os.Exit(1)
	}

	if *spawnConcurrency < 1 {
		slog.Error("fatal: --spawn-concurrency must be >= 1",
			slog.Int("spawn_concurrency", *spawnConcurrency))
		os.Exit(1)
	}

	if *actorDeadline <= 0 {
		slog.Error("fatal: --actor-deadline must be > 0",
			slog.Float64("actor_deadline", *actorDeadline))
		os.Exit(1)
	}

	if !strings.HasPrefix(*routerURL, "https://") {
		slog.Error("fatal: --router-url must use https://",
			slog.String("router_url", *routerURL))
		os.Exit(1)
	}

	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	if *checkAgentSessionScript != "" {
		s, err := agentsession.LoadFile(*checkAgentSessionScript)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		b := agentsession.Budgets(s.Steps)
		fmt.Printf("agent-session script %q: %d steps, declares %s RAM + %s disk, min_actor_memory %s\n",
			s.Name, len(s.Steps), agentsession.FormatSize(b.RAM), agentsession.FormatSize(b.Disk), agentsession.FormatSize(s.MinActorMemory))
		return
	}

	if *seedColdTotal > 0 {
		startIdx := *seedStart
		count := *seedCount
		if count <= 0 {
			count = *seedColdTotal
		}
		if startIdx <= 0 {
			compIdx := 0
			if idxStr := os.Getenv("JOB_COMPLETION_INDEX"); idxStr != "" {
				parsed, err := strconv.Atoi(idxStr)
				if err != nil {
					slog.Error("invalid JOB_COMPLETION_INDEX", slog.String("val", idxStr), slog.String("err", err.Error()))
					os.Exit(1)
				}
				compIdx = parsed
			}
			startIdx = compIdx*count + 1
			if startIdx+count-1 > *seedColdTotal {
				count = max(0, *seedColdTotal-startIdx+1)
			}
		}
		if count == 0 {
			slog.Info("seed-cold-actors shard has 0 actors to create; exiting")
			return
		}
		if err := seedColdActors(context.Background(), *apiEndpoint, *seedAtespace, *seedTemplate, startIdx, count, *seedConcurrency); err != nil {
			slog.Error("seed-cold-actors failed", slog.String("err", err.Error()))
			os.Exit(1)
		}
		return
	}

	entry, ok := userclass.Lookup(class)
	if !ok {
		slog.Error("fatal: unknown --user-class value",
			slog.String("user_class", *userClass),
			slog.String("known", strings.Join(userclass.Names(), ",")))
		os.Exit(1)
	}

	// The holder is built from the class's own codec, so a --config-json
	// the class cannot run on fails here, and a bad value from the master
	// later is refused in favor of the last good config.
	dyn := dynconfig.NewHolder(entry.Config)
	if *configJSON != "" {
		if _, _, err := dyn.Apply([]byte(*configJSON)); err != nil {
			slog.Error("failed to parse --config-json", slog.String("err", err.Error()))
			os.Exit(1)
		}
	}

	ctx := context.Background()
	sampler := btrace.NewUpdatableSampler(dyn.Common().TraceProbability)
	tp, err := btrace.Init(ctx, "substrate-boomer", sampler)
	if err != nil {
		slog.Error("failed to initialize tracing", slog.String("err", err.Error()))
		os.Exit(1)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tp.Shutdown(shutdownCtx)
	}()

	conns, apiStubs, err := boomerutil.DialControlPool(*apiEndpoint, 16)
	if err != nil {
		slog.Error("failed to dial ateapi", slog.String("err", err.Error()))
		os.Exit(1)
	}
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()
	apiStub := apiStubs[0]

	routerTLS, err := boomerutil.RouterTLSConfig()
	if err != nil {
		slog.Error("failed to configure router TLS", slog.String("err", err.Error()))
		os.Exit(1)
	}

	// Shard HTTP transports so thousands of concurrent VUs do not contend on a
	// single transport mutex or connection queue, while keeping idle pools large
	// enough to avoid ephemeral port exhaustion on TIME_WAIT.
	const httpPoolSize = 32
	perShardIdle := max(*httpMaxIdleConnsPerHost/httpPoolSize, 256)
	httpClients := make([]*http.Client, 0, httpPoolSize)
	for range httpPoolSize {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.TLSClientConfig = routerTLS.Clone()
		transport.ForceAttemptHTTP2 = false // keep one HTTP/1.1 connection per VU across Envoy threads
		transport.TLSNextProto = make(map[string]func(authority string, c *tls.Conn) http.RoundTripper)
		transport.MaxIdleConns = 0 // no total cap; the per-host cap governs
		transport.MaxIdleConnsPerHost = perShardIdle
		transport.MaxConnsPerHost = max(perShardIdle, 256)
		transport.IdleConnTimeout = 5 * time.Minute
		transport.ResponseHeaderTimeout = 60 * time.Second
		httpClients = append(httpClients, &http.Client{Timeout: 90 * time.Second, Transport: transport})
	}
	httpClient := httpClients[0]

	if *masterWebPort > 0 {
		masterHost := flag.Lookup("master-host").Value.String()
		configURL := fmt.Sprintf("http://%s:%d/boomer-config", masterHost, *masterWebPort)
		// The first fetch must succeed: without it the worker runs on its
		// command-line defaults, not the operator's values. Later spawn
		// fetches can fail without ending the run. A busy master misses the
		// 5s deadline during a large ramp, and the worker already holds the
		// last value it served.
		if err := dynconfig.SubscribeSpawn(configURL, dyn, sampler, 5*time.Second, func(err error, fetched bool) {
			if fetched {
				slog.Warn("dynconfig spawn fetch failed; keeping the current values",
					slog.String("url", configURL), slog.String("err", err.Error()))
				return
			}
			slog.Error("fatal: first dynconfig fetch failed; exiting so the pod restarts",
				slog.String("url", configURL), slog.String("err", err.Error()))
			os.Exit(1)
		}); err != nil {
			slog.Error("fatal: failed to subscribe to boomer:spawn",
				slog.String("err", err.Error()))
			os.Exit(1)
		}
		// A spawn message is not sufficient by itself: locust sends one only
		// when the number of users or the spawn rate changes. Poll also, thus
		// a step of a load shape that changes only the sample rate reaches
		// this worker. A failed poll is not fatal, because the worker holds
		// the last good value.
		dynconfig.StartPoll(ctx, configURL, dyn, sampler,
			*configPollInterval, 5*time.Second, func(err error) {
				slog.Warn("dynconfig poll failed; keeping the current values",
					slog.String("url", configURL), slog.String("err", err.Error()))
			})
		slog.Info("dynconfig fetch enabled",
			slog.String("url", configURL),
			slog.Duration("poll_interval", *configPollInterval))
	}

	cfg := &userclass.Config{
		APIStub:             apiStub,
		APIStubs:            apiStubs,
		HTTPClient:          httpClient,
		HTTPClients:         httpClients,
		RouterURL:           *routerURL,
		Atespace:            *atespace,
		Dyn:                 dyn,
		ActorsPerUser:       *actorsPerUser,
		TotalActors:         *totalActors,
		SpawnConcurrency:    *spawnConcurrency,
		ActorDeadline:       time.Duration(*actorDeadline * float64(time.Second)),
		WorkerIndex:         *workerIndex,
		WorkerCount:         *workerCount,
		PreseededColdActors: *preseededColdActors,
	}

	taskFn, shutdownFn := entry.Init(cfg)

	slog.Info("registered boomer task",
		slog.String("user_class", entry.UserClass),
		slog.String("user_class_flag", class),
	)

	metricsCtx, metricsCancel := context.WithCancel(context.Background())
	defer metricsCancel()
	go func() {
		if err := bmetrics.Serve(metricsCtx, *promAddr); err != nil {
			slog.Error("prometheus server stopped", slog.String("err", err.Error()))
		}
	}()

	// Blocks until SIGINT/SIGTERM or master quit. Boomer registers its own
	// signal handlers; we do cleanup after it returns.
	boomer.Run(&boomer.Task{
		Name:   entry.UserClass,
		Weight: 1,
		Fn:     taskFn,
	})

	slog.Info("boomer exited; suspending+deleting actors")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	shutdownFn(shutdownCtx)
}

// seedColdActors registers a contiguous range of cold actors (sb-cold-<startIdx>
// through sb-cold-<startIdx+count-1>) via real CreateActor gRPC calls against
// ate-api-server using the given concurrency and gRPC connection pool.
func seedColdActors(ctx context.Context, apiEndpoint, atespace, templateRef string, startIdx, count, concurrency int) error {
	parts := strings.SplitN(templateRef, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return fmt.Errorf("invalid --seed-template %q: want <atespace>/<name>", templateRef)
	}
	tmplAtespace, tmplName := parts[0], parts[1]

	conns, stubs, err := boomerutil.DialControlPool(apiEndpoint, 24)
	if err != nil {
		return fmt.Errorf("dialing ateapi (%s): %w", apiEndpoint, err)
	}
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()

	_, err = stubs[0].CreateAtespace(ctx, &ateapi.CreateAtespaceRequest{
		Atespace: &ateapi.Atespace{
			Metadata: &ateapi.ResourceMetadata{Name: atespace},
		},
	})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return fmt.Errorf("creating atespace %q: %w", atespace, err)
	}

	var nextOffset atomic.Int64
	var completed atomic.Int64
	var errOnce sync.Once
	var firstErr error
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	startTime := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		stub := stubs[w%len(stubs)]
		go func() {
			defer wg.Done()
			for {
				off := int(nextOffset.Add(1) - 1)
				if off >= count || ctx.Err() != nil {
					return
				}
				actorIdx := startIdx + off
				actorName := "sb-cold-" + strconv.Itoa(actorIdx)
				var callErr error
				for attempt := 0; attempt < 6; attempt++ {
					callCtx, callCancel := context.WithTimeout(ctx, 30*time.Second)
					_, callErr = stub.CreateActor(callCtx, &ateapi.CreateActorRequest{
						Actor: &ateapi.Actor{
							Metadata: &ateapi.ResourceMetadata{
								Atespace: atespace,
								Name:     actorName,
							},
							ActorTemplate: &ateapi.ObjectRef{
								Atespace: tmplAtespace,
								Name:     tmplName,
							},
						},
					})
					callCancel()
					if callErr == nil || status.Code(callErr) == codes.AlreadyExists {
						callErr = nil
						break
					}
					time.Sleep(time.Duration(attempt+1) * 100 * time.Millisecond)
				}
				if callErr != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("CreateActor %s/%s failed: %w", atespace, actorName, callErr)
						cancel()
					})
					return
				}
				done := completed.Add(1)
				if done%100000 == 0 || int(done) == count {
					elapsed := time.Since(startTime).Seconds()
					rate := float64(done) / max(elapsed, 0.001)
					slog.Info("seed-cold-actors progress",
						slog.Int64("completed", done),
						slog.Int("total", count),
						slog.Int("start_idx", startIdx),
						slog.Float64("rate_per_sec", rate),
					)
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}
