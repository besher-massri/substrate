//go:build linux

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

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateworker/cgroup"
	"go.ate.dev/substrate/internal/resources"
)

// Re-admitting an actor that is already hosted keeps its slot, so it succeeds
// on a full worker and a retry cannot lose its place to another actor.
func TestAdmitActorKeepsAHostedActorsSlot(t *testing.T) {
	s := &AteWorkerService{actors: map[string]*hostedActor{}, maxActors: 1}
	first, _, err := s.admitActor(resources.ActorAttribution{UID: "actor-a"}, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	again, _, err := s.admitActor(resources.ActorAttribution{UID: "actor-a"}, false, 0)
	if err != nil {
		t.Fatalf("re-admitting a hosted actor on a full worker: %v", err)
	}
	if again == first {
		t.Error("re-admission kept the old record; readers could not tell the incarnations apart")
	}
	// ResourceExhausted, so the control plane treats it as a capacity miss.
	if _, _, err := s.admitActor(resources.ActorAttribution{UID: "actor-b"}, false, 0); apierror.Code(err) != codes.ResourceExhausted {
		t.Errorf("admitting past the ceiling: got %v, want ResourceExhausted", err)
	}
	if got := len(s.hostedActors()); got != 1 {
		t.Errorf("hosting %d actors, want 1", got)
	}
}

func readCgroupValue(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	v, _, _ := strings.Cut(string(b), "\n")
	return v
}

func TestActorTransitionCPULimits(t *testing.T) {
	root := t.TempDir()
	const uid = "actor-transition"
	leaf, err := cgroup.OpenActorLeafUnder(root, uid, 0, 0)
	if err != nil {
		t.Fatalf("OpenActorLeafUnder: %v", err)
	}
	defer leaf.Close()

	leafDir := filepath.Join(root, uid)
	cpuMaxPath := filepath.Join(leafDir, "cpu.max")
	cpuWeightPath := filepath.Join(leafDir, "cpu.weight")
	// Pre-populate synthetic cgroupfs interface files with transition defaults.
	if err := os.WriteFile(cpuMaxPath, []byte("max 100000\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cpuWeightPath, []byte("10000\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	s := &AteWorkerService{}

	// Transition from boot/restore into steady state: applies cpu.max and DefaultCPUWeight.
	s.lowerActorToSteady(t.Context(), leaf, 1000)
	if got := readCgroupValue(t, cpuMaxPath); got != "100000 100000" {
		t.Errorf("cpu.max after lowerActorToSteady = %q, want \"100000 100000\"", got)
	}
	if got := readCgroupValue(t, cpuWeightPath); got != "100" {
		t.Errorf("cpu.weight after lowerActorToSteady = %q, want \"100\"", got)
	}

	// Raise for checkpoint/teardown transition: lifts cpu.max and sets TransitionCPUWeight.
	restore := s.raiseActorForTransitionUnder(t.Context(), root, uid)
	if got := readCgroupValue(t, cpuMaxPath); got != "max 100000" {
		t.Errorf("cpu.max during transition = %q, want \"max 100000\"", got)
	}
	if got := readCgroupValue(t, cpuWeightPath); got != "10000" {
		t.Errorf("cpu.weight during transition = %q, want \"10000\"", got)
	}

	// Failed checkpoint fallback restores both the prior cpu.max and DefaultCPUWeight.
	restore()
	if got := readCgroupValue(t, cpuMaxPath); got != "100000 100000" {
		t.Errorf("cpu.max after transition restore = %q, want \"100000 100000\"", got)
	}
	if got := readCgroupValue(t, cpuWeightPath); got != "100" {
		t.Errorf("cpu.weight after transition restore = %q, want \"100\"", got)
	}
}
