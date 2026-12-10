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

package glutton

import (
	"context"
	"slices"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/benchmarking/boomer/boomerutil"
	"go.ate.dev/substrate/internal/benchmarking/boomer/dynconfig"
	"go.ate.dev/substrate/internal/benchmarking/boomer/userclass"
	"go.ate.dev/substrate/internal/benchmarking/glutton/fake"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGluttonIterate_SuspendMode(t *testing.T) {
	srv := &fake.Server{}
	fakeCtrl := &fakeControlClient{}
	cfg := newTestConfig(t, srv, &userclass.Config{
		APIStub:  fakeCtrl,
		Atespace: "bench-test",
		Dyn: dynconfig.Static(gluttonKnobs{
			Lifecycle: dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeSync},
		}),
	})

	rt := &taskRuntime{cfg: cfg}
	rt.iterate()

	calls := fakeCtrl.recordedCalls()
	if !slices.Contains(calls, "SuspendActor") {
		t.Errorf("expected SuspendActor in calls, got: %v", calls)
	}
	if slices.Contains(calls, "SuspendActor(async)") {
		t.Errorf("did not expect SuspendActor(async) in suspend mode calls, got: %v", calls)
	}
	for _, req := range fakeCtrl.recordedSuspendRequests() {
		if got := req.GetOptions().GetMode(); got != ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS {
			t.Errorf("suspend mode = %v, want %v", got, ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS)
		}
	}
}

func TestGluttonIterate_PauseMode(t *testing.T) {
	srv := &fake.Server{}
	fakeCtrl := &fakeControlClient{}
	cfg := newTestConfig(t, srv, &userclass.Config{
		APIStub:  fakeCtrl,
		Atespace: "bench-test",
		Dyn: dynconfig.Static(gluttonKnobs{
			Lifecycle: dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeAsync},
		}),
	})

	rt := &taskRuntime{cfg: cfg}
	rt.iterate()

	calls := fakeCtrl.recordedCalls()
	if !slices.Contains(calls, "SuspendActor(async)") {
		t.Errorf("expected SuspendActor(async) in calls, got: %v", calls)
	}
	if slices.Contains(calls, "SuspendActor") {
		t.Errorf("did not expect SuspendActor in pause mode calls, got: %v", calls)
	}
}

func TestGluttonIterate_NoneMode(t *testing.T) {
	srv := &fake.Server{}
	fakeCtrl := &fakeControlClient{}
	cfg := newTestConfig(t, srv, &userclass.Config{
		APIStub:  fakeCtrl,
		Atespace: "bench-test",
		Dyn: dynconfig.Static(gluttonKnobs{
			Lifecycle: dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeNone},
		}),
	})

	rt := &taskRuntime{cfg: cfg}
	rt.iterate()
	rt.iterate()

	calls := fakeCtrl.recordedCalls()
	if slices.Contains(calls, "SuspendActor") || slices.Contains(calls, "SuspendActor(async)") {
		t.Errorf("did not expect a sync or async SuspendActor during iterate in none mode, got: %v", calls)
	}
	if got := countCalls(calls, "ResumeActor"); got != 1 {
		t.Errorf("ResumeActor count across 2 iterations = %d, want 1 (first activation only); calls = %v", got, calls)
	}

	rt.shutdown(context.Background())
	afterShutdown := fakeCtrl.recordedCalls()
	if len(afterShutdown) < 2 || afterShutdown[len(afterShutdown)-2] != "SuspendActor(async)" || afterShutdown[len(afterShutdown)-1] != "DeleteActor" {
		t.Errorf("shutdown in none mode must end with [SuspendActor(async), DeleteActor], got %v", afterShutdown)
	}
}

func TestGluttonShutdown_PauseModeRunningActor(t *testing.T) {
	srv := &fake.Server{}
	fakeCtrl := &fakeControlClient{}
	cfg := newTestConfig(t, srv, &userclass.Config{
		APIStub:  fakeCtrl,
		Atespace: "bench-test",
		Dyn: dynconfig.Static(gluttonKnobs{
			Lifecycle: dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeAsync},
		}),
	})

	u := &gluttonUser{actors: []*gluttonActor{{
		cfg:          cfg,
		actorName:    "running-actor",
		actorRunning: true,
	}}}

	rt := &taskRuntime{cfg: cfg}
	rt.users.Store(boomerutil.GoroutineID(), u)
	rt.shutdown(context.Background())

	calls := fakeCtrl.recordedCalls()
	if len(calls) < 2 || calls[len(calls)-2] != "SuspendActor(async)" || calls[len(calls)-1] != "DeleteActor" {
		t.Errorf("recordedCalls must end with [SuspendActor(async), DeleteActor], got %v", calls)
	}
}

func TestGluttonShutdown_StoppedActorOnlyDeleted(t *testing.T) {
	srv := &fake.Server{}
	fakeCtrl := &fakeControlClient{}
	cfg := newTestConfig(t, srv, &userclass.Config{
		APIStub:  fakeCtrl,
		Atespace: "bench-test",
		Dyn: dynconfig.Static(gluttonKnobs{
			Lifecycle: dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeSync},
		}),
	})

	u := &gluttonUser{actors: []*gluttonActor{{
		cfg:          cfg,
		actorName:    "stopped-actor",
		actorRunning: false,
	}}}

	rt := &taskRuntime{cfg: cfg}
	rt.users.Store(boomerutil.GoroutineID(), u)
	rt.shutdown(context.Background())

	calls := fakeCtrl.recordedCalls()
	if len(calls) != 1 || calls[0] != "DeleteActor" {
		t.Errorf("expected only DeleteActor call, got %v", calls)
	}
}

// newReplacementRuntime builds a one-actor-per-VU suspend-mode runtime whose
// ResumeActor returns resumeErrs in order.
func newReplacementRuntime(t *testing.T, resumeErrs ...error) (*taskRuntime, *fakeControlClient) {
	t.Helper()
	fakeCtrl := &fakeControlClient{resumeErrs: resumeErrs}
	cfg := newTestConfig(t, &fake.Server{}, &userclass.Config{
		APIStub:  fakeCtrl,
		Atespace: "bench-test",
		Dyn: dynconfig.Static(gluttonKnobs{
			Lifecycle: dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeSync},
		}),
	})
	return &taskRuntime{cfg: cfg}, fakeCtrl
}

func countCalls(calls []string, name string) int {
	n := 0
	for _, c := range calls {
		if c == name {
			n++
		}
	}
	return n
}

// FailedPrecondition is the left-in-SUSPENDING case: replaced on the first
// failure.
func TestGluttonIterate_ReplacesActorOnTerminalResumeFailure(t *testing.T) {
	rt, fakeCtrl := newReplacementRuntime(t, status.Error(codes.FailedPrecondition, "AssignWorker prerequisite not met (got: ACTOR_STATE_SUSPENDING)"))

	rt.iterate()

	calls := fakeCtrl.recordedCalls()
	if got := countCalls(calls, "CreateActor"); got != 2 {
		t.Errorf("CreateActor count = %d, want 2 (initial + replacement); calls = %v", got, calls)
	}
	if got := countCalls(calls, "DeleteActor"); got != 1 {
		t.Errorf("DeleteActor count = %d, want 1 (deleted broken actor); calls = %v", got, calls)
	}
}

// A saturated pool reports ResourceExhausted to every VU at once, so the
// actor must survive however long the shortage lasts.
func TestGluttonIterate_KeepsActorOnTransientResumeFailure(t *testing.T) {
	const iterations = maxConsecutiveFailures + 2
	errs := make([]error, iterations)
	for i := range errs {
		errs[i] = status.Error(codes.ResourceExhausted, "no worker has room for the actor")
	}
	rt, fakeCtrl := newReplacementRuntime(t, errs...)

	for range iterations {
		rt.iterate()
	}

	calls := fakeCtrl.recordedCalls()
	if got := countCalls(calls, "DeleteActor"); got != 0 {
		t.Errorf("DeleteActor count = %d, want 0 (capacity shortage is not the actor's fault); calls = %v", got, calls)
	}
	if got := countCalls(calls, "CreateActor"); got != 1 {
		t.Errorf("CreateActor count = %d, want 1 (the initial actor only); calls = %v", got, calls)
	}
}

// An exhausted conflict-retry budget only replaces the actor once it has
// repeated maxConsecutiveFailures times.
func TestGluttonIterate_ReplacesActorAfterRepeatedConflicts(t *testing.T) {
	errs := make([]error, boomerutil.ConflictRetryAttempts*maxConsecutiveFailures)
	for i := range errs {
		errs[i] = conflictErr()
	}
	rt, fakeCtrl := newReplacementRuntime(t, errs...)

	for i := range maxConsecutiveFailures {
		rt.iterate()
		got := countCalls(fakeCtrl.recordedCalls(), "DeleteActor")
		want := 0
		if i == maxConsecutiveFailures-1 {
			want = 1
		}
		if got != want {
			t.Errorf("after iteration %d: DeleteActor count = %d, want %d", i+1, got, want)
		}
	}
}

// A retryable suspend failure strands the actor RUNNING/SUSPENDING: the next
// iteration re-drives the suspend rather than resume, which would fail
// FailedPrecondition and cost the actor for a transient error.
func TestGluttonIterate_RetriesStrandedHibernate(t *testing.T) {
	fakeCtrl := &fakeControlClient{
		suspendErrs: []error{status.Error(codes.Unavailable, "ate-api-server restarting")},
	}
	cfg := newTestConfig(t, &fake.Server{}, &userclass.Config{
		APIStub:  fakeCtrl,
		Atespace: "bench-test",
		Dyn: dynconfig.Static(gluttonKnobs{
			Lifecycle: dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeSync},
		}),
	})
	rt := &taskRuntime{cfg: cfg}

	rt.iterate() // resume, ping, suspend → suspend fails
	before := fakeCtrl.recordedCalls()
	rt.iterate() // must re-drive the suspend, not resume

	after := fakeCtrl.recordedCalls()
	if got := after[len(after)-1]; got != "SuspendActor" {
		t.Errorf("last call = %q, want SuspendActor; calls = %v", got, after)
	}
	if got, want := countCalls(after, "ResumeActor"), countCalls(before, "ResumeActor"); got != want {
		t.Errorf("ResumeActor count = %d, want %d (no resume from a stranded actor); calls = %v", got, want, after)
	}
	if got := countCalls(after, "DeleteActor"); got != 0 {
		t.Errorf("DeleteActor count = %d, want 0 (Unavailable is not the actor's fault); calls = %v", got, after)
	}

	rt.iterate() // the suspend succeeded, so the normal cycle resumes
	final := fakeCtrl.recordedCalls()
	if got, want := countCalls(final, "ResumeActor"), countCalls(after, "ResumeActor")+1; got != want {
		t.Errorf("ResumeActor count = %d, want %d after the suspend cleared; calls = %v", got, want, final)
	}
}

func TestNoteFailureResetsOnSuccess(t *testing.T) {
	a := &gluttonActor{actorName: "sb-1"}
	for range maxConsecutiveFailures - 1 {
		if a.noteFailure(conflictErr()) {
			t.Fatal("noteFailure = true before the threshold")
		}
	}
	a.noteSuccess()
	if a.noteFailure(conflictErr()) {
		t.Error("noteFailure = true right after a success; the count must reset")
	}
}

// retryLater must not push an actor toward the threshold, or a long capacity
// shortage would replace every actor at once.
func TestNoteFailureIgnoresRetryLater(t *testing.T) {
	a := &gluttonActor{actorName: "sb-1"}
	for range maxConsecutiveFailures * 2 {
		if a.noteFailure(status.Error(codes.Unavailable, "down")) {
			t.Fatal("noteFailure = true for a cluster-wide transient error")
		}
	}
	if a.consecutiveFailures != 0 {
		t.Errorf("consecutiveFailures = %d, want 0", a.consecutiveFailures)
	}
}

// requestCount reads the locust_requests_total success count for name.
func requestCount(t *testing.T, name string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("Gather() = %v", err)
	}
	var total float64
	for _, mf := range families {
		if mf.GetName() != "locust_requests_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			if labels["name"] == name && labels["status"] == "success" && labels["user_class"] == userClass {
				total += m.GetCounter().GetValue()
			}
		}
	}
	return total
}

func TestGluttonIterate_FirstCycleRows(t *testing.T) {
	tests := []struct {
		name         string
		mode         string
		template     string
		wantTemplate string
		want         map[string]float64
	}{
		{
			name:         "sync",
			mode:         dynconfig.LifecycleModeSync,
			wantTemplate: templateName,
			want: map[string]float64{
				"ColdStart":                     1,
				"ResumeActorFirstResume":        1,
				"SuspendActorFirstSuspend":      1,
				"ResumeActorAfterFirstSuspend":  1,
				"SuspendActor":                  2,
				"ResumeActor":                   1,
				"SuspendActorAsyncFirstSuspend": 0,
			},
		},
		{
			name:         "async with template",
			mode:         dynconfig.LifecycleModeAsync,
			template:     "glutton-node",
			wantTemplate: "glutton-node",
			want: map[string]float64{
				"ColdStart":                     1,
				"ResumeActorFirstResume":        1,
				"SuspendActorAsyncFirstSuspend": 1,
				"ResumeActorAfterFirstSuspend":  1,
				"SuspendActorAsync":             2,
				"ResumeActor":                   1,
				"SuspendActorFirstSuspend":      0,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			before := map[string]float64{}
			for name := range tc.want {
				before[name] = requestCount(t, name)
			}
			srv := &fake.Server{}
			fakeCtrl := &fakeControlClient{}
			cfg := newTestConfig(t, srv, &userclass.Config{
				APIStub:  fakeCtrl,
				Atespace: "bench-test",
				Dyn: dynconfig.Static(gluttonKnobs{
					Lifecycle: dynconfig.Lifecycle{LifecycleMode: tc.mode},
					Template:  tc.template,
				}),
			})

			rt := &taskRuntime{cfg: cfg}
			for range 3 {
				rt.iterate()
			}

			for name, want := range tc.want {
				if got := requestCount(t, name) - before[name]; got != want {
					t.Errorf("%s rows = %v, want %v", name, got, want)
				}
			}
			if got := fakeCtrl.templates; !slices.Equal(got, []string{tc.wantTemplate}) {
				t.Errorf("CreateActor templates = %v, want [%s]", got, tc.wantTemplate)
			}
		})
	}
}

func TestGluttonIterate_MultiActorPerUserPacesCreation(t *testing.T) {
	srv := &fake.Server{}
	fakeCtrl := &fakeControlClient{}
	cfg := newTestConfig(t, srv, &userclass.Config{
		APIStub:       fakeCtrl,
		Atespace:      "bench-test",
		ActorsPerUser: 3,
		Dyn: dynconfig.Static(gluttonKnobs{
			Lifecycle: dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeSync},
		}),
	})

	rt := &taskRuntime{cfg: cfg}
	for i := 1; i <= 3; i++ {
		rt.iterate()
		calls := fakeCtrl.recordedCalls()
		if got := countCalls(calls, "CreateActor"); got != i {
			t.Fatalf("after iteration %d: CreateActor count = %d, want %d; calls = %v", i, got, i, calls)
		}
		if got := countCalls(calls, "ResumeActor"); got != i {
			t.Fatalf("after iteration %d: ResumeActor count = %d, want %d; calls = %v", i, got, i, calls)
		}
	}

	rt.iterate()
	calls := fakeCtrl.recordedCalls()
	if got := countCalls(calls, "CreateActor"); got != 3 {
		t.Fatalf("after warm iteration 4: CreateActor count = %d, want 3; calls = %v", got, calls)
	}
	if got := countCalls(calls, "ResumeActor"); got != 4 {
		t.Fatalf("after warm iteration 4: ResumeActor count = %d, want 4; calls = %v", got, calls)
	}
}

func TestGluttonStartUser_MultiWorkerDisjointColdActorsAndPreseededThreshold(t *testing.T) {
	srv := &fake.Server{}
	makeRuntime := func(workerIdx, workerCount, preseeded int) *taskRuntime {
		cfg := newTestConfig(t, srv, &userclass.Config{
			APIStub:             &fakeControlClient{},
			Atespace:            "bench-test",
			ActorsPerUser:       4, // 1 hot + 3 cold per VU
			WorkerIndex:         workerIdx,
			WorkerCount:         workerCount,
			PreseededColdActors: preseeded,
			Dyn: dynconfig.Static(gluttonKnobs{
				HotActorProb: 0.8,
			}),
		})
		return &taskRuntime{cfg: cfg}
	}

	// Single worker (WorkerCount=1) assigns contiguous sb-cold-1..sb-cold-6 across 2 VUs.
	singleRT := makeRuntime(0, 1, 0)
	u0, err := singleRT.startUser(context.Background())
	if err != nil {
		t.Fatalf("single worker VU 0: %v", err)
	}
	u1, err := singleRT.startUser(context.Background())
	if err != nil {
		t.Fatalf("single worker VU 1: %v", err)
	}
	wantSingle := []string{"sb-cold-1", "sb-cold-2", "sb-cold-3", "sb-cold-4", "sb-cold-5", "sb-cold-6"}
	var gotSingle []string
	for _, a := range append(u0.actors[1:], u1.actors[1:]...) {
		gotSingle = append(gotSingle, a.actorName)
		if !a.uncreated {
			t.Errorf("PreseededColdActors=0: %s has uncreated=false, want true", a.actorName)
		}
	}
	if !slices.Equal(gotSingle, wantSingle) {
		t.Errorf("single worker cold actors = %v, want %v", gotSingle, wantSingle)
	}

	// Three distributed workers must produce completely disjoint sb-cold-* slices,
	// and PreseededColdActors=5 must mark coldID <= 5 as pre-created (uncreated=false)
	// and coldID > 5 as lazily created (uncreated=true).
	seen := make(map[string]int)
	for w := range 3 {
		rt := makeRuntime(w, 3, 5)
		for range 2 {
			u, err := rt.startUser(context.Background())
			if err != nil {
				t.Fatalf("worker %d startUser: %v", w, err)
			}
			for _, a := range u.actors[1:] {
				if prev, dup := seen[a.actorName]; dup {
					t.Fatalf("cold actor %s collided across workers %d and %d", a.actorName, prev, w)
				}
				seen[a.actorName] = w
				wantUncreated := a.actorName != "sb-cold-1" && a.actorName != "sb-cold-2" &&
					a.actorName != "sb-cold-3" && a.actorName != "sb-cold-4" && a.actorName != "sb-cold-5"
				if a.uncreated != wantUncreated {
					t.Errorf("%s uncreated = %v, want %v (PreseededColdActors=5)", a.actorName, a.uncreated, wantUncreated)
				}
			}
		}
	}
	if len(seen) != 18 {
		t.Errorf("distinct cold actors across 3 workers x 2 VUs x 3 cold = %d, want 18", len(seen))
	}
}
