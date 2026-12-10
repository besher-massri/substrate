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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/ch"
	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/child"
	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/kata"
	"go.ate.dev/substrate/internal/actorlock"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateworker/cgroup"
	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

// writeSnapshotConfig writes a config.json holding the given fs devices (plus the
// vsock and console entries every snapshot has) into a fresh snapshot dir. The
// serial device is the debug-mode one, present here so the rewrite is exercised
// against a snapshot that has both.
func writeSnapshotConfig(t *testing.T, fsDevices []map[string]any) string {
	t.Helper()
	dir := t.TempDir()
	cfg := map[string]any{
		"vsock":   map[string]any{"cid": 3, "socket": "/run/vc/vm/golden/clh.sock"},
		"console": map[string]any{"mode": "File", "file": "/run/vc/vm/golden/console.log"},
		"serial":  map[string]any{"mode": "File", "file": "/run/vc/vm/golden/serial.log"},
		"fs":      fsDevices,
		"payload": map[string]any{"kernel": "/var/lib/ate/actors/golden/sandbox-assets/kata-kernel", "cmdline": "console=hvc0"},
		"pmem":    []map[string]any{{"id": guestImagePmemID, "file": "/var/lib/ate/actors/golden/sandbox-assets/kata-image", "discard_writes": true}},
	}
	b, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshaling config: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.json"), b, 0o600); err != nil {
		t.Fatalf("writing config.json: %v", err)
	}
	return dir
}

// mutateSnapshotConfig rewrites dir's config.json through mutate.
func mutateSnapshotConfig(t *testing.T, dir string, mutate func(cfg map[string]any)) {
	t.Helper()
	cfgPath := filepath.Join(dir, "config.json")
	b, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	var cfg map[string]any
	if err := json.Unmarshal(b, &cfg); err != nil {
		t.Fatal(err)
	}
	mutate(cfg)
	b, err = json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// readFsSockets returns the rewritten config's fs sockets keyed by device tag.
func readFsSockets(t *testing.T, dir string) map[string]string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "config.json"))
	if err != nil {
		t.Fatalf("reading config.json: %v", err)
	}
	var cfg struct {
		Vsock  map[string]any `json:"vsock"`
		Serial map[string]any `json:"serial"`
		Fs     []struct {
			Tag    string `json:"tag"`
			Socket string `json:"socket"`
		} `json:"fs"`
	}
	if err := json.Unmarshal(b, &cfg); err != nil {
		t.Fatalf("parsing rewritten config: %v", err)
	}
	got := map[string]string{}
	for _, f := range cfg.Fs {
		got[f.Tag] = f.Socket
	}
	return got
}

func TestRewriteSnapshotPaths(t *testing.T) {
	const id = "actor-uid"
	// The restoring actor's own staged kernel and guest image.
	const (
		kernel = "/var/lib/ate/actors/actor-uid/sandbox-assets/kata-kernel"
		image  = "/var/lib/ate/actors/actor-uid/sandbox-assets/kata-image"
	)

	t.Run("overlay lower only", func(t *testing.T) {
		dir := writeSnapshotConfig(t, []map[string]any{
			{"tag": kata.FsTag, "socket": "/run/vc/vm/golden/virtiofsd.sock"},
		})
		if err := rewriteSnapshotPaths(dir, id, kernel, image); err != nil {
			t.Fatalf("rewriteSnapshotPaths: %v", err)
		}
		if got, want := readFsSockets(t, dir)[kata.FsTag], kata.VirtiofsdSocketPath(id); got != want {
			t.Errorf("%s socket = %q, want %q", kata.FsTag, got, want)
		}
	})

	t.Run("unknown tag is an error", func(t *testing.T) {
		// "ateUpper", "ateDurable", and "ateCSI" are retired multi-share tags:
		// they never appear in snapshots this code produces, and one showing up
		// must fail loudly rather than be silently repointed.
		for _, tag := range []string{"somethingElse", "ateUpper", "ateDurable", "ateCSI"} {
			dir := writeSnapshotConfig(t, []map[string]any{
				{"tag": tag, "socket": "/run/vc/vm/golden/other.sock"},
			})
			if err := rewriteSnapshotPaths(dir, id, kernel, image); err == nil {
				t.Fatalf("rewriteSnapshotPaths accepted fs tag %q, want an error", tag)
			}
		}
	})

	// A snapshot config that lacks or mangles the two per-actor boot paths
	// is broken: skipping their rewrite would restore with the source
	// actor's, so each shape is an error.
	for name, mutate := range map[string]func(cfg map[string]any){
		"missing payload":            func(cfg map[string]any) { delete(cfg, "payload") },
		"malformed payload":          func(cfg map[string]any) { cfg["payload"] = "vmlinux" },
		"malformed pmem entry":       func(cfg map[string]any) { cfg["pmem"] = []any{"not a device"} },
		"missing pmem list":          func(cfg map[string]any) { delete(cfg, "pmem") },
		"missing guest image device": func(cfg map[string]any) { cfg["pmem"] = []any{} },
	} {
		t.Run(name+" is an error", func(t *testing.T) {
			dir := writeSnapshotConfig(t, []map[string]any{
				{"tag": kata.FsTag, "socket": "/run/vc/vm/golden/virtiofsd.sock"},
			})
			mutateSnapshotConfig(t, dir, mutate)
			if err := rewriteSnapshotPaths(dir, id, kernel, image); err == nil {
				t.Fatalf("rewriteSnapshotPaths accepted a config with %s, want an error", name)
			}
		})
	}

	t.Run("unknown pmem device is an error", func(t *testing.T) {
		dir := writeSnapshotConfig(t, []map[string]any{
			{"tag": kata.FsTag, "socket": "/run/vc/vm/golden/virtiofsd.sock"},
		})
		cfgPath := filepath.Join(dir, "config.json")
		b, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		var cfg map[string]any
		if err := json.Unmarshal(b, &cfg); err != nil {
			t.Fatal(err)
		}
		cfg["pmem"] = []map[string]any{{"id": "scratch-disk", "file": "/somewhere/else"}}
		b, err = json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cfgPath, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := rewriteSnapshotPaths(dir, id, kernel, image); err == nil {
			t.Fatal("rewriteSnapshotPaths accepted a pmem device it does not know, want an error")
		}
	})

	t.Run("vsock, console, kernel and image are repointed", func(t *testing.T) {
		dir := writeSnapshotConfig(t, []map[string]any{
			{"tag": kata.FsTag, "socket": "/run/vc/vm/golden/virtiofsd.sock"},
		})
		if err := rewriteSnapshotPaths(dir, id, kernel, image); err != nil {
			t.Fatalf("rewriteSnapshotPaths: %v", err)
		}
		b, err := os.ReadFile(filepath.Join(dir, "config.json"))
		if err != nil {
			t.Fatalf("reading config.json: %v", err)
		}
		var cfg struct {
			Vsock   struct{ Socket string } `json:"vsock"`
			Console struct{ File string }   `json:"console"`
			Serial  struct{ File string }   `json:"serial"`
			Payload struct{ Kernel string } `json:"payload"`
			Pmem    []struct {
				ID   string `json:"id"`
				File string `json:"file"`
			} `json:"pmem"`
		}
		if err := json.Unmarshal(b, &cfg); err != nil {
			t.Fatalf("parsing rewritten config: %v", err)
		}
		if want := kata.VsockSocketPath(id); cfg.Vsock.Socket != want {
			t.Errorf("vsock socket = %q, want %q", cfg.Vsock.Socket, want)
		}
		// The source actor's staged kernel and image may be gone; the
		// snapshot must boot from this actor's.
		if cfg.Payload.Kernel != kernel {
			t.Errorf("payload kernel = %q, want %q", cfg.Payload.Kernel, kernel)
		}
		if len(cfg.Pmem) != 1 || cfg.Pmem[0].ID != guestImagePmemID || cfg.Pmem[0].File != image {
			t.Errorf("pmem = %+v, want the %q device at %q", cfg.Pmem, guestImagePmemID, image)
		}
		if want := kata.ConsoleLogPath(id); cfg.Console.File != want {
			t.Errorf("console file = %q, want %q", cfg.Console.File, want)
		}
		if want := kata.SerialLogPath(id); cfg.Serial.File != want {
			t.Errorf("serial file = %q, want %q", cfg.Serial.File, want)
		}
	})

	// atelet stages a local checkpoint into the restore dir by hard-linking it, so
	// the config.json rewritten here can share an inode with the actor's cached
	// pause snapshot. Writing in place would rewrite that snapshot's config too.
	t.Run("a hardlinked config is not written through", func(t *testing.T) {
		dir := writeSnapshotConfig(t, []map[string]any{
			{"tag": kata.FsTag, "socket": "/run/vc/vm/golden/virtiofsd.sock"},
		})
		cfgPath := filepath.Join(dir, "config.json")
		before, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatalf("reading config.json: %v", err)
		}
		cached := filepath.Join(t.TempDir(), "config.json")
		if err := os.Link(cfgPath, cached); err != nil {
			t.Fatalf("linking config.json: %v", err)
		}

		if err := rewriteSnapshotPaths(dir, id, kernel, image); err != nil {
			t.Fatalf("rewriteSnapshotPaths: %v", err)
		}
		if got, want := readFsSockets(t, dir)[kata.FsTag], kata.VirtiofsdSocketPath(id); got != want {
			t.Errorf("%s socket = %q, want %q", kata.FsTag, got, want)
		}
		got, err := os.ReadFile(cached)
		if err != nil {
			t.Fatalf("reading the linked config.json: %v", err)
		}
		if !bytes.Equal(got, before) {
			t.Errorf("the linked config.json was rewritten: got %q, want the original %q", got, before)
		}
		// Nothing may be left behind for atelet to ship as part of the snapshot.
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if e.Name() != "config.json" {
				t.Errorf("stray file left in the restore dir: %q", e.Name())
			}
		}
	})

	t.Run("unchanged socket paths leave config.json untouched", func(t *testing.T) {
		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "config.json")
		cfg := map[string]any{
			"vsock":   map[string]any{"cid": 3, "socket": kata.VsockSocketPath(id)},
			"console": map[string]any{"mode": "File", "file": kata.ConsoleLogPath(id)},
			"serial":  map[string]any{"mode": "File", "file": kata.SerialLogPath(id)},
			"fs": []map[string]any{
				{"tag": kata.FsTag, "socket": kata.VirtiofsdSocketPath(id)},
			},
			"payload": map[string]any{"kernel": kernel, "cmdline": "console=hvc0"},
			"pmem":    []map[string]any{{"id": guestImagePmemID, "file": image, "discard_writes": true}},
		}
		b, err := json.Marshal(cfg)
		if err != nil {
			t.Fatalf("marshaling config: %v", err)
		}
		if err := os.WriteFile(cfgPath, b, 0o600); err != nil {
			t.Fatalf("writing config.json: %v", err)
		}
		fiBefore, err := os.Stat(cfgPath)
		if err != nil {
			t.Fatalf("stat before: %v", err)
		}
		inoBefore := fiBefore.Sys().(*syscall.Stat_t).Ino

		if err := rewriteSnapshotPaths(dir, id, kernel, image); err != nil {
			t.Fatalf("rewriteSnapshotPaths: %v", err)
		}

		fiAfter, err := os.Stat(cfgPath)
		if err != nil {
			t.Fatalf("stat after: %v", err)
		}
		inoAfter := fiAfter.Sys().(*syscall.Stat_t).Ino
		if inoAfter != inoBefore {
			t.Errorf("config.json inode changed (%d -> %d); expected no rewrite when socket paths already match", inoBefore, inoAfter)
		}
	})
}

func TestRestoreWorkloadRejectsEmptyRestoreDir(t *testing.T) {
	s := &AteWorkerService{
		locks:    actorlock.New(),
		inFlight: actorlock.NewInFlight(),
	}

	noDirs := validRestoreRequest()
	noDirs.ActorDirs = nil
	noRestoreDir := validRestoreRequest()
	noRestoreDir.ActorDirs.RestoreDir = ""
	for _, tc := range []struct {
		name string
		req  *ateworkerpb.RestoreWorkloadRequest
		want string
	}{
		{name: "nil actor_dirs", req: noDirs, want: "actor_dirs"},
		{name: "empty restore_dir", req: noRestoreDir, want: "restore_dir"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := s.RestoreWorkload(context.Background(), tc.req)
			if apierror.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("RestoreWorkload() = %v, want InvalidArgument naming %s", err, tc.want)
			}
		})
	}
}

func TestMaybeDropStagedMemoryImage(t *testing.T) {
	for _, tc := range []struct {
		name               string
		memMode            string
		preserveRestoreDir bool
		wantRemoved        bool
	}{
		{
			name:               "eager staging dir removes memory-ranges",
			memMode:            ch.MemRestoreEager,
			preserveRestoreDir: false,
			wantRemoved:        true,
		},
		{
			name:               "eager preserved dir keeps memory-ranges",
			memMode:            ch.MemRestoreEager,
			preserveRestoreDir: true,
			wantRemoved:        false,
		},
		{
			name:               "on-demand staging dir keeps memory-ranges",
			memMode:            ch.MemRestoreOnDemand,
			preserveRestoreDir: false,
			wantRemoved:        false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			memPath := filepath.Join(dir, "memory-ranges")
			if err := os.WriteFile(memPath, []byte("ram"), 0o600); err != nil {
				t.Fatalf("writing memory-ranges: %v", err)
			}

			maybeDropStagedMemoryImage(context.Background(), dir, tc.memMode, tc.preserveRestoreDir)

			_, err := os.Stat(memPath)
			if tc.wantRemoved && !os.IsNotExist(err) {
				t.Errorf("memory-ranges still exists (stat err = %v), want removed", err)
			}
			if !tc.wantRemoved && err != nil {
				t.Errorf("memory-ranges missing (stat err = %v), want preserved", err)
			}
		})
	}
}

func TestMergeOnDemandDeltaPreservesRestoreSource(t *testing.T) {
	const pageSize = 4096
	const fileSize = 2 * pageSize

	basePage0 := bytes.Repeat([]byte{0xAA}, pageSize)
	deltaPage1 := bytes.Repeat([]byte{0xBB}, pageSize)
	wantMerged := append(append([]byte{}, basePage0...), deltaPage1...)

	writePages := func(t *testing.T, path string, off int64, data []byte) {
		t.Helper()
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if err := f.Truncate(fileSize); err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteAt(data, off); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("preserveRestoreSource=true keeps single-link base in restoreSourceDir", func(t *testing.T) {
		restoreDir := t.TempDir()
		checkpointDir := t.TempDir()
		basePath := filepath.Join(restoreDir, "memory-ranges")
		deltaPath := filepath.Join(checkpointDir, "memory-ranges")

		writePages(t, basePath, 0, basePage0)
		writePages(t, deltaPath, pageSize, deltaPage1)

		if err := mergeOnDemandDelta(context.Background(), restoreDir, checkpointDir, true); err != nil {
			t.Fatalf("mergeOnDemandDelta: %v", err)
		}

		// The preserved local snapshot's memory-ranges must still exist and hold
		// its original contents.
		gotBase, err := os.ReadFile(basePath)
		if err != nil {
			t.Fatalf("base memory-ranges was removed from preserved restoreDir: %v", err)
		}
		wantBase := append(append([]byte{}, basePage0...), make([]byte, pageSize)...)
		if !bytes.Equal(gotBase, wantBase) {
			t.Errorf("base memory-ranges was mutated in preserved restoreDir")
		}

		gotMerged, err := os.ReadFile(deltaPath)
		if err != nil {
			t.Fatalf("reading merged memory-ranges: %v", err)
		}
		if !bytes.Equal(gotMerged, wantMerged) {
			t.Errorf("merged memory-ranges mismatch")
		}
	})

	t.Run("preserveRestoreSource=false merges expendable base in place and links into checkpointDir", func(t *testing.T) {
		restoreDir := t.TempDir()
		checkpointDir := t.TempDir()
		basePath := filepath.Join(restoreDir, "memory-ranges")
		deltaPath := filepath.Join(checkpointDir, "memory-ranges")

		writePages(t, basePath, 0, basePage0)
		writePages(t, deltaPath, pageSize, deltaPage1)

		if err := mergeOnDemandDelta(context.Background(), restoreDir, checkpointDir, false); err != nil {
			t.Fatalf("mergeOnDemandDelta: %v", err)
		}

		bi, err := os.Stat(basePath)
		if err != nil {
			t.Fatalf("stat base memory-ranges in restoreDir: %v", err)
		}
		di, err := os.Stat(deltaPath)
		if err != nil {
			t.Fatalf("stat merged memory-ranges in checkpointDir: %v", err)
		}
		if !os.SameFile(bi, di) {
			t.Errorf("expected basePath and deltaPath to share an inode after in-place merge")
		}
		gotMerged, err := os.ReadFile(deltaPath)
		if err != nil {
			t.Fatalf("reading merged memory-ranges: %v", err)
		}
		if !bytes.Equal(gotMerged, wantMerged) {
			t.Errorf("merged memory-ranges mismatch")
		}
	})
}

func TestNewReseedNonce(t *testing.T) {
	a, err := newReseedNonce()
	if err != nil {
		t.Fatalf("newReseedNonce: %v", err)
	}
	if len(a) != 32 {
		t.Fatalf("nonce length = %d, want 32", len(a))
	}
	// The reseed only makes clones of one snapshot diverge if each restore mixes in
	// distinct bytes, so two nonces must never be equal.
	b, err := newReseedNonce()
	if err != nil {
		t.Fatalf("newReseedNonce (second call): %v", err)
	}
	if bytes.Equal(a, b) {
		t.Fatal("two nonces are identical; reseed would not make clones diverge")
	}
}

func TestRestoreGuestReadyError(t *testing.T) {
	// Child timeouts in dialAgentRetry and reseedGuestCRNG wrap a real
	// context.DeadlineExceeded.
	cause := fmt.Errorf("agent ReseedRandomDev: %w", context.DeadlineExceeded)

	t.Run("live caller context reports Unavailable even when cause wraps child DeadlineExceeded", func(t *testing.T) {
		err := restoreGuestReadyError(t.Context(), "reseeding guest CRNG", cause)
		if got := apierror.Code(err); got != codes.Unavailable {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Unavailable, err)
		}
		if !errors.Is(err, cause) {
			t.Errorf("err = %v, want it to wrap %v", err, cause)
		}
	})

	t.Run("canceled caller context reports Canceled without child DeadlineExceeded shadowing it", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := restoreGuestReadyError(ctx, "dialing kata-agent after resume", cause)
		if got := apierror.Code(err); got != codes.Canceled {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Canceled, err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want it to wrap context.Canceled", err)
		}
	})

	t.Run("stopped guest reports Internal, not Unavailable", func(t *testing.T) {
		stopped := fmt.Errorf("%w (cloud-hypervisor removed %q): %w", errGuestStopped, "/run/vsock.sock", fs.ErrNotExist)
		err := restoreGuestReadyError(t.Context(), "dialing kata-agent after resume", stopped)
		if got := apierror.Code(err); got != codes.Internal {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Internal, err)
		}
		if !errors.Is(err, errGuestStopped) {
			t.Errorf("err = %v, want it to wrap errGuestStopped", err)
		}
	})

	t.Run("guest stopped during the reseed reports Unavailable", func(t *testing.T) {
		reseedErr := guestStoppedReseedErr(t)
		err := restoreGuestReadyError(t.Context(), "reseeding guest CRNG", reseedErr)
		if got := apierror.Code(err); got != codes.Unavailable {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Unavailable, err)
		}
	})
}

// restoreErrFrom issues vm.restore to a socket served by serve, or to a stale
// socket file with no listener when serve is nil, and returns its error.
func restoreErrFrom(t *testing.T, serve func(net.Listener)) error {
	t.Helper()
	sock := shortSocketPath(t)
	if serve == nil {
		lis, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
		if err != nil {
			t.Fatal(err)
		}
		lis.SetUnlinkOnClose(false)
		lis.Close()
	} else {
		lis, err := net.Listen("unix", sock)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { lis.Close() })
		go serve(lis)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	return ch.NewClient(sock).RestoreWithNetFDs(ctx, t.TempDir(), nil, "")
}

func TestRestoreVMMError(t *testing.T) {
	closesConn := func(lis net.Listener) {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}
	refuses := func(lis net.Listener) {
		_ = http.Serve(lis, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "Error restoring VM: corrupt snapshot", http.StatusInternalServerError)
		}))
	}
	for _, tc := range []struct {
		name      string
		step      string
		err       func(*testing.T) error
		retryable bool
	}{
		{"VMM api-socket not ready after launch", "launching VMM for restore",
			func(t *testing.T) error { return fmt.Errorf("while waiting for VMM api-socket: %w", notReadyErr(t)) }, true},
		{"nobody on the socket", "restoring VM with net FDs",
			func(t *testing.T) error { return restoreErrFrom(t, nil) }, true},
		{"VMM closes the connection", "restoring VM with net FDs",
			func(t *testing.T) error { return restoreErrFrom(t, closesConn) }, true},
		{"socket error that would repeat", "restoring VM with net FDs",
			func(*testing.T) error { return &net.OpError{Op: "dial", Net: "unix", Err: syscall.EINVAL} }, false},
		{"CH refuses the snapshot", "restoring VM with net FDs",
			func(t *testing.T) error { return restoreErrFrom(t, refuses) }, false},
		{"cloud-hypervisor fails to start", "launching VMM for restore",
			func(*testing.T) error {
				return fmt.Errorf("while starting cloud-hypervisor: %w", &os.PathError{Op: "fork/exec", Path: "/nope", Err: os.ErrNotExist})
			}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cause := tc.err(t)
			if cause == nil {
				t.Fatal("scenario produced no error")
			}
			want := codes.Internal
			if tc.retryable {
				want = codes.Unavailable
			}
			err := restoreVMMError(t.Context(), tc.step, cause)
			if got := apierror.Code(err); got != want {
				t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, want, err)
			}
			if !errors.Is(err, cause) {
				t.Errorf("err = %v, want it to wrap %v", err, cause)
			}

			ended, cancel := context.WithCancel(t.Context())
			cancel()
			if got := apierror.Code(restoreVMMError(ended, tc.step, cause)); tc.retryable && got != codes.Canceled {
				t.Errorf("caller gone: apierror.Code(err) = %v, want %v", got, codes.Canceled)
			}
		})
	}
}

func TestRestoreVMMRunningError(t *testing.T) {
	closes := restoreErrFrom(t, func(lis net.Listener) {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	})
	exited := fakeVM(t)
	<-exited.chProc.Done()
	for _, tc := range []struct {
		name   string
		chProc *child.Process
		want   codes.Code
	}{
		{"VMM exited", exited.chProc, codes.Internal},
		{"VMM running", liveVM(t).chProc, codes.Unavailable},
		{"no VMM", nil, codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := restoreVMMRunningError(t.Context(), tc.chProc, "restoring VM with net FDs", closes)
			if got := apierror.Code(err); got != tc.want {
				t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, tc.want, err)
			}
			if !errors.Is(err, closes) {
				t.Errorf("err = %v, want it to wrap %v", err, closes)
			}
		})
	}
}

func TestRPCsRejectUntrustedRuntimeAssetPaths(t *testing.T) {
	s := &AteWorkerService{}
	s.epoch.Store(1)
	ctx := context.Background()
	assets := map[string]string{assetCH: "/bin/sh"}
	for name, call := range map[string]func() error{
		"RunWorkload": func() error {
			req := validRunRequest()
			req.RuntimeAssetPaths = assets
			_, err := s.RunWorkload(ctx, req)
			return err
		},
		"RestoreWorkload": func() error {
			req := validRestoreRequest()
			req.RuntimeAssetPaths = assets
			_, err := s.RestoreWorkload(ctx, req)
			return err
		},
	} {
		err := call()
		if apierror.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "runtime_asset_paths") {
			t.Errorf("%s() = %v, want InvalidArgument naming runtime_asset_paths", name, err)
		}
	}
}

// TestValidateRuntimeAssetPathsRequiresTheActorsOwnDir pins that the root
// the asset paths are checked against is derived from the actor UID, not
// taken from the request.
func TestValidateRuntimeAssetPathsRequiresTheActorsOwnDir(t *testing.T) {
	orig := nodepath.ActorsDir
	nodepath.ActorsDir = t.TempDir()
	t.Cleanup(func() { nodepath.ActorsDir = orig })
	stage := func(t *testing.T, actorUID string) string {
		t.Helper()
		dir := nodepath.ActorSandboxAssetsDir(actorUID)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, assetCH), nil, 0o555); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	own, other := stage(t, "actor-a"), stage(t, "actor-b")
	for _, tc := range []struct {
		name    string
		dir     string
		asset   string
		wantErr bool
	}{
		{"asset in the actor's own dir", own, filepath.Join(own, assetCH), false},
		{"asset outside the actor's dir", own, "/bin/sh", true},
		{"another actor's dir named as the root", other, filepath.Join(other, assetCH), true},
		{"the root named as the root", "/", "/bin/sh", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateRuntimeAssetPaths("actor-a", &ateworkerpb.ActorDirs{SandboxAssetsDir: tc.dir}, map[string]string{assetCH: tc.asset})
			if (err != nil) != tc.wantErr {
				t.Errorf("validateRuntimeAssetPaths(actor-a, %q, %q) = %v, wantErr %v", tc.dir, tc.asset, err, tc.wantErr)
			}
		})
	}
}

// TestRestoreMemoryFidelityRequiresKernelAndImage pins that a memory restore
// without the kernel or the guest image among its asset paths fails before
// it prepares or cleans up anything: the snapshot's boot paths are repointed
// at them, so there is nothing to restore with.
func TestRestoreMemoryFidelityRequiresKernelAndImage(t *testing.T) {
	// A zero service cannot prepare egress or clean up sandbox state; the
	// check must come first for this test to return at all.
	s := &AteWorkerService{}
	for name, paths := range map[string]map[string]string{
		"no assets":  nil,
		"no kernel":  {assetImage: "/node/actors/actor-a/sandbox-assets/kata-image"},
		"no image":   {assetKernel: "/node/actors/actor-a/sandbox-assets/kata-kernel"},
		"empty path": {assetKernel: "", assetImage: "/node/actors/actor-a/sandbox-assets/kata-image"},
	} {
		t.Run(name, func(t *testing.T) {
			p := actorBootParams{actorUID: "actor-a", assetPaths: paths}
			err := s.restoreMemoryFidelity(t.Context(), p, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, t.TempDir(), false, time.Now())
			if err == nil || !strings.Contains(err.Error(), assetKernel) || !strings.Contains(err.Error(), assetImage) {
				t.Fatalf("restoreMemoryFidelity with %s = %v, want an error naming %q and %q", name, err, assetKernel, assetImage)
			}
		})
	}
}

func TestDifferentialSnapshotCheckpointAndRestoreRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name               string
		preserveRestoreDir bool
	}{
		{name: "compact_extent_in_place", preserveRestoreDir: false},
		{name: "compact_extent_preserved_dir", preserveRestoreDir: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(envMicroVMDiffSnapshot, "true")
			ctx := context.Background()
			tmpRoot := t.TempDir()
			origActorsDir := nodepath.ActorsDir
			nodepath.ActorsDir = filepath.Join(tmpRoot, "actors")
			t.Cleanup(func() { nodepath.ActorsDir = origActorsDir })

			s := &AteWorkerService{}
			const (
				baseID   = "golden-base-1"
				actorUID = "warm-actor-1"
				size     = 64 * 1024
				pageSize = 4096
			)
			actorDirs := &ateworkerpb.ActorDirs{RootDir: filepath.Join(nodepath.ActorsDir, actorUID)}
			deflateDir := func(dir string) error {
				return s.maybeDeflateCheckpointAgainstGoldenBase(ctx, baseID, actorUID, dir)
			}

			// 1. Cold restore populates the node-local golden base cache without hard-linking the source.
			coldRestoreDir := filepath.Join(tmpRoot, "cold-restore")
			if err := os.MkdirAll(coldRestoreDir, 0o700); err != nil {
				t.Fatal(err)
			}
			baseBytes := make([]byte, size)
			for i := range baseBytes {
				baseBytes[i] = byte((i/pageSize + 1) * 7)
			}
			coldMemPath := filepath.Join(coldRestoreDir, "memory-ranges")
			if err := os.WriteFile(coldMemPath, baseBytes, 0o600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := s.reconstructDeltaIfNeeded(ctx, actorUID, baseID, coldRestoreDir, actorDirs, false); err != nil {
				t.Fatalf("cold reconstructDeltaIfNeeded: %v", err)
			}
			if fi, err := os.Stat(coldMemPath); err != nil || fi.Sys().(*syscall.Stat_t).Nlink != 1 {
				t.Fatalf("coldMemPath Nlink = %d (err=%v), want 1 so restore source does not share inode with golden cache", fi.Sys().(*syscall.Stat_t).Nlink, err)
			}
			if sum, err := os.ReadFile(goldenBaseSumPath(baseID)); err != nil || strings.TrimSpace(string(sum)) != fmt.Sprintf("%x", sha256.Sum256(baseBytes)) {
				t.Fatalf("golden base checksum file = %q (err=%v), want sha256 of the cached base", sum, err)
			}

			// 2. Warm checkpoint modifies 2 pages and deflates against the cached golden base.
			checkpointDir := filepath.Join(tmpRoot, "warm-checkpoint")
			if err := os.MkdirAll(checkpointDir, 0o700); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"config.json", "state.json"} {
				if err := os.WriteFile(filepath.Join(checkpointDir, name), []byte("{}"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(checkpointDir, baseIDFile), []byte(baseID), 0o600); err != nil {
				t.Fatal(err)
			}
			modifiedBytes := append([]byte(nil), baseBytes...)
			for i := pageSize; i < 2*pageSize; i++ {
				modifiedBytes[i] = 0xAA
			}
			for i := 5 * pageSize; i < 6*pageSize; i++ {
				modifiedBytes[i] = 0xBB
			}
			wantHash := sha256.Sum256(modifiedBytes)
			if err := os.WriteFile(filepath.Join(checkpointDir, "memory-ranges"), modifiedBytes, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := deflateDir(checkpointDir); err != nil {
				t.Fatalf("deflateDir: %v", err)
			}
			if !isDeltaSnapshot(checkpointDir) {
				t.Fatal("expected checkpointDir to be marked as delta snapshot")
			}

			// 3. Warm restore reconstructs byte-for-byte identical memory-ranges.
			vmmDir, vmmPreserve, err := s.reconstructDeltaIfNeeded(ctx, actorUID, baseID, checkpointDir, actorDirs, tc.preserveRestoreDir)
			if err != nil {
				t.Fatalf("warm reconstructDeltaIfNeeded: %v", err)
			}
			if vmmPreserve {
				t.Fatal("expected vmmPreserve=false after delta reconstruction")
			}
			if tc.preserveRestoreDir {
				if vmmDir != deltaRestoreStagingDir(actorDirs) {
					t.Fatalf("vmmDir = %q, want %q", vmmDir, deltaRestoreStagingDir(actorDirs))
				}
				if !isDeltaSnapshot(checkpointDir) {
					t.Fatal("expected preserved delta snapshot directory to retain delta markers")
				}
			}

			gotBytes, err := os.ReadFile(filepath.Join(vmmDir, "memory-ranges"))
			if err != nil {
				t.Fatalf("reading reconstructed memory-ranges: %v", err)
			}
			if gotHash := sha256.Sum256(gotBytes); gotHash != wantHash {
				t.Fatalf("reconstructed SHA256 = %x, want %x", gotHash, wantHash)
			}

			// 4. Subsequent OnDemand checkpoint merges against vmmDir (not the raw delta checkpointDir)
			// and deflates cleanly against the golden base.
			secondCheckpointDir := filepath.Join(tmpRoot, "second-checkpoint")
			if err := os.MkdirAll(secondCheckpointDir, 0o700); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"config.json", "state.json"} {
				if err := os.WriteFile(filepath.Join(secondCheckpointDir, name), []byte("{}"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			secondDeltaPath := filepath.Join(secondCheckpointDir, "memory-ranges")
			f, err := os.OpenFile(secondDeltaPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.Truncate(size); err != nil {
				f.Close()
				t.Fatal(err)
			}
			page7 := bytes.Repeat([]byte{0xCC}, pageSize)
			if _, err := f.WriteAt(page7, 7*pageSize); err != nil {
				f.Close()
				t.Fatal(err)
			}
			f.Close()

			wantSecondBytes := append([]byte(nil), modifiedBytes...)
			copy(wantSecondBytes[7*pageSize:8*pageSize], page7)
			wantSecondHash := sha256.Sum256(wantSecondBytes)

			if err := mergeOnDemandDelta(ctx, vmmDir, secondCheckpointDir, vmmPreserve); err != nil {
				t.Fatalf("second OnDemand mergeOnDemandDelta: %v", err)
			}
			if err := deflateDir(secondCheckpointDir); err != nil {
				t.Fatalf("second deflateDir: %v", err)
			}
			vmmDir2, _, err := s.reconstructDeltaIfNeeded(ctx, actorUID, baseID, secondCheckpointDir, actorDirs, tc.preserveRestoreDir)
			if err != nil {
				t.Fatalf("second warm reconstructDeltaIfNeeded: %v", err)
			}
			gotSecondBytes, err := os.ReadFile(filepath.Join(vmmDir2, "memory-ranges"))
			if err != nil {
				t.Fatalf("reading second reconstructed memory-ranges: %v", err)
			}
			if gotSecondHash := sha256.Sum256(gotSecondBytes); gotSecondHash != wantSecondHash {
				t.Fatalf("second reconstructed SHA256 = %x, want %x", gotSecondHash, wantSecondHash)
			}
		})
	}
}

func TestDeltaRestoreChecksGoldenBaseSum(t *testing.T) {
	const (
		baseID   = "golden-base-1"
		actorUID = "warm-actor-1"
		size     = 64 * 1024
		pageSize = 4096
	)
	for _, tc := range []struct {
		name string
		// mutate changes the node's golden base cache after the delta was made.
		mutate func(t *testing.T, base []byte)
		// wantErr is a substring of the restore error, or "" for success.
		wantErr string
	}{
		{
			name:   "matching base",
			mutate: func(*testing.T, []byte) {},
		},
		{
			name: "checksum file missing",
			mutate: func(t *testing.T, _ []byte) {
				if err := os.Remove(goldenBaseSumPath(baseID)); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "different cached base",
			mutate: func(t *testing.T, base []byte) {
				other := bytes.Repeat([]byte{0x5A}, len(base))
				if err := os.WriteFile(goldenBaseMemoryRangesPath(baseID), other, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := writeGoldenBaseSum(baseID, sha256.Sum256(other)); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: "golden base " + baseID,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(envMicroVMDiffSnapshot, "true")
			ctx := context.Background()
			tmpRoot := t.TempDir()
			origActorsDir := nodepath.ActorsDir
			nodepath.ActorsDir = filepath.Join(tmpRoot, "actors")
			t.Cleanup(func() { nodepath.ActorsDir = origActorsDir })
			s := &AteWorkerService{}
			actorDirs := &ateworkerpb.ActorDirs{RootDir: filepath.Join(nodepath.ActorsDir, actorUID)}

			base := make([]byte, size)
			for i := range base {
				base[i] = byte(i/pageSize + 1)
			}
			coldMemPath := filepath.Join(tmpRoot, "cold-memory-ranges")
			if err := os.WriteFile(coldMemPath, base, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := ensureGoldenBaseCached(ctx, baseID, coldMemPath); err != nil {
				t.Fatal(err)
			}

			checkpointDir := filepath.Join(tmpRoot, "checkpoint")
			if err := os.MkdirAll(checkpointDir, 0o700); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"config.json", "state.json"} {
				if err := os.WriteFile(filepath.Join(checkpointDir, name), []byte("{}"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			modified := append([]byte(nil), base...)
			copy(modified[3*pageSize:4*pageSize], bytes.Repeat([]byte{0xAA}, pageSize))
			if err := os.WriteFile(filepath.Join(checkpointDir, "memory-ranges"), modified, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := s.maybeDeflateCheckpointAgainstGoldenBase(ctx, baseID, actorUID, checkpointDir); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(checkpointDir, memoryRangesDiffMetaFile)); err != nil {
				t.Fatalf("checkpoint has no delta: %v", err)
			}

			tc.mutate(t, base)
			vmmDir, _, err := s.reconstructDeltaIfNeeded(ctx, actorUID, baseID, checkpointDir, actorDirs, false)
			if tc.wantErr != "" {
				if !errors.Is(err, ch.ErrDeltaBaseMismatch) || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("reconstructDeltaIfNeeded = %v, want ch.ErrDeltaBaseMismatch naming %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("reconstructDeltaIfNeeded: %v", err)
			}
			got, err := os.ReadFile(filepath.Join(vmmDir, "memory-ranges"))
			if err != nil || !bytes.Equal(got, modified) {
				t.Fatalf("reconstructed memory-ranges differs from the checkpointed guest memory (err=%v)", err)
			}
			if sum, err := os.ReadFile(goldenBaseSumPath(baseID)); err != nil || strings.TrimSpace(string(sum)) != fmt.Sprintf("%x", sha256.Sum256(base)) {
				t.Fatalf("golden base checksum file = %q (err=%v), want sha256 of the cached base", sum, err)
			}
		})
	}
}

// Standalone actors (actorUID == baseID) must never populate the golden-base
// cache on restore or deflate against themselves on checkpoint, so their
// snapshots stay self-contained across nodes and never trigger tmpfs prewarming.
func TestStandaloneActorNeverCachesOrDeflatesAgainstItself(t *testing.T) {
	t.Setenv(envMicroVMDiffSnapshot, "true")
	ctx := context.Background()
	tmpRoot := t.TempDir()
	origActorsDir := nodepath.ActorsDir
	nodepath.ActorsDir = filepath.Join(tmpRoot, "actors")
	t.Cleanup(func() { nodepath.ActorsDir = origActorsDir })

	s := &AteWorkerService{}
	const actorUID = "standalone-actor-1"
	actorDirs := &ateworkerpb.ActorDirs{RootDir: filepath.Join(nodepath.ActorsDir, actorUID)}

	restoreDir := filepath.Join(tmpRoot, "restore")
	if err := os.MkdirAll(restoreDir, 0o700); err != nil {
		t.Fatal(err)
	}
	mem := bytes.Repeat([]byte{0x42}, 16*1024)
	if err := os.WriteFile(filepath.Join(restoreDir, "memory-ranges"), mem, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.reconstructDeltaIfNeeded(ctx, actorUID, actorUID, restoreDir, actorDirs, false); err != nil {
		t.Fatalf("standalone reconstructDeltaIfNeeded: %v", err)
	}
	if _, err := os.Stat(goldenBaseMemoryRangesPath(actorUID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("standalone restore unexpectedly populated golden-base-cache (stat err=%v)", err)
	}

	// Even if a cache entry existed under actorUID, checkpoint must never self-deflate.
	if err := ensureGoldenBaseCached(ctx, actorUID, filepath.Join(restoreDir, "memory-ranges")); err != nil {
		t.Fatalf("ensureGoldenBaseCached: %v", err)
	}
	checkpointDir := filepath.Join(tmpRoot, "checkpoint")
	if err := os.MkdirAll(checkpointDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(checkpointDir, "memory-ranges"), mem, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.maybeDeflateCheckpointAgainstGoldenBase(ctx, actorUID, actorUID, checkpointDir); err != nil {
		t.Fatalf("maybeDeflateCheckpointAgainstGoldenBase: %v", err)
	}
	if _, err := os.Stat(filepath.Join(checkpointDir, "memory-ranges")); err != nil {
		t.Fatalf("standalone checkpoint deleted memory-ranges: %v", err)
	}
	if _, err := os.Stat(filepath.Join(checkpointDir, memoryRangesDiffMetaFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("standalone checkpoint unexpectedly wrote diff metadata (stat err=%v)", err)
	}
}

// Restoring a deflated warm snapshot on a node that has not cached its golden
// base must return codes.Unavailable so the control plane can retry elsewhere.
func TestReconstructDeltaMissingGoldenBaseReturnsUnavailable(t *testing.T) {
	ctx := context.Background()
	tmpRoot := t.TempDir()
	origActorsDir := nodepath.ActorsDir
	nodepath.ActorsDir = filepath.Join(tmpRoot, "actors")
	t.Cleanup(func() { nodepath.ActorsDir = origActorsDir })

	restoreDir := filepath.Join(tmpRoot, "delta-restore")
	if err := os.MkdirAll(restoreDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := writeGoldenDeltaMarker(restoreDir); err != nil {
		t.Fatal(err)
	}
	actorDirs := &ateworkerpb.ActorDirs{RootDir: filepath.Join(nodepath.ActorsDir, "warm-actor-missing")}
	s := &AteWorkerService{}

	_, _, err := s.reconstructDeltaIfNeeded(ctx, "warm-actor-missing", "missing-golden-base", restoreDir, actorDirs, false)
	if err == nil {
		t.Fatal("reconstructDeltaIfNeeded() = nil, want Unavailable")
	}
	if got := apierror.Code(err); got != codes.Unavailable {
		t.Errorf("reconstructDeltaIfNeeded code = %v, want Unavailable (err=%v)", got, err)
	}

	prevRoot := goldenTmpfsRoot
	goldenTmpfsRoot = t.TempDir()
	t.Cleanup(func() { goldenTmpfsRoot = prevRoot })
	_, _, _, err = s.reconstructDeltaWithSlot(ctx, "warm-actor-missing", "missing-golden-base", restoreDir, actorDirs, false)
	if err == nil {
		t.Fatal("reconstructDeltaWithSlot() = nil, want Unavailable")
	}
	if got := apierror.Code(err); got != codes.Unavailable {
		t.Errorf("reconstructDeltaWithSlot code = %v, want Unavailable (err=%v)", got, err)
	}
}

// Differential checkpoint writes must stay off by default so warm checkpoints
// remain self-contained across nodes and N+1 -> N rollbacks unless
// ATEWORKER_MICROVM_DIFF_SNAPSHOT is explicitly enabled.
func TestDifferentialSnapshotWritesDisabledByDefault(t *testing.T) {
	for _, val := range []string{"", "false", "0"} {
		t.Run("env="+val, func(t *testing.T) {
			t.Setenv(envMicroVMDiffSnapshot, val)
			ctx := context.Background()
			tmpRoot := t.TempDir()
			origActorsDir := nodepath.ActorsDir
			nodepath.ActorsDir = filepath.Join(tmpRoot, "actors")
			t.Cleanup(func() { nodepath.ActorsDir = origActorsDir })

			const (
				baseID   = "golden-base-default-off"
				actorUID = "warm-actor-default-off"
			)
			base := bytes.Repeat([]byte{0x11}, 16*1024)
			coldPath := filepath.Join(tmpRoot, "cold-mem")
			if err := os.WriteFile(coldPath, base, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := ensureGoldenBaseCached(ctx, baseID, coldPath); err != nil {
				t.Fatal(err)
			}

			checkpointDir := filepath.Join(tmpRoot, "checkpoint")
			if err := os.MkdirAll(checkpointDir, 0o700); err != nil {
				t.Fatal(err)
			}
			mem := append([]byte(nil), base...)
			mem[0] = 0x22
			memPath := filepath.Join(checkpointDir, "memory-ranges")
			if err := os.WriteFile(memPath, mem, 0o600); err != nil {
				t.Fatal(err)
			}

			s := &AteWorkerService{}
			if err := s.maybeDeflateCheckpointAgainstGoldenBase(ctx, baseID, actorUID, checkpointDir); err != nil {
				t.Fatalf("maybeDeflateCheckpointAgainstGoldenBase: %v", err)
			}
			if got, err := os.ReadFile(memPath); err != nil || !bytes.Equal(got, mem) {
				t.Fatalf("memory-ranges altered when diff snapshots disabled (err=%v)", err)
			}
			if _, err := os.Stat(filepath.Join(checkpointDir, memoryRangesDiffMetaFile)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unexpected diff metadata when diff snapshots disabled (stat err=%v)", err)
			}
		})
	}
}

func TestReadaheadSparseMemoryRanges(t *testing.T) {
	// Missing file should be a safe no-op.
	readaheadSparseMemoryRanges(t.Context(), filepath.Join(t.TempDir(), "nonexistent"))

	memPath := filepath.Join(t.TempDir(), "memory-ranges")
	f, err := os.Create(memPath)
	if err != nil {
		t.Fatal(err)
	}
	const size = 512 * 1024
	if err := f.Truncate(size); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if _, err := f.WriteAt(bytes.Repeat([]byte{0x42}, 64*1024), 64*1024); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if _, err := f.WriteAt(bytes.Repeat([]byte{0x24}, 192*1024), 256*1024); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	readaheadSparseMemoryRanges(t.Context(), memPath)

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	readaheadSparseMemoryRanges(canceledCtx, memPath)
}

func TestRestoreMemoryFidelityParallelPrepCleanupOnError(t *testing.T) {
	t.Run("stops early-launched VMM when bundle prep fails", func(t *testing.T) {
		cgroupDir := t.TempDir()
		origOpenLeaf := openRestoreActorLeaf
		openRestoreActorLeaf = func(uid string, milliCPU, memHigh int64) (*cgroup.ActorLeaf, error) {
			return cgroup.OpenActorLeafUnder(cgroupDir, uid, milliCPU, memHigh)
		}
		t.Cleanup(func() { openRestoreActorLeaf = origOpenLeaf })

		vmBase := t.TempDir()
		origVMDir := restoreVMDir
		restoreVMDir = func(id string) string { return filepath.Join(vmBase, id) }
		t.Cleanup(func() { restoreVMDir = origVMDir })

		var launchedPID atomic.Int64
		var launchedProc atomic.Pointer[child.Process]
		vmmStarted := make(chan struct{})
		origLaunch := launchRestoreVMM
		launchRestoreVMM = func(_ context.Context, o ch.LaunchVMMOptions) (*child.Process, *ch.Client, error) {
			cmd := exec.Command("sleep", "60")
			proc, err := child.Start(cmd)
			if err != nil {
				return nil, nil, err
			}
			launchedPID.Store(int64(cmd.Process.Pid))
			launchedProc.Store(proc)
			close(vmmStarted)
			return proc, ch.NewClient(o.APISocket), nil
		}
		t.Cleanup(func() { launchRestoreVMM = origLaunch })

		dir := writeSnapshotConfig(t, []map[string]any{
			{"tag": kata.FsTag, "socket": "/run/vc/vm/golden/virtiofsd.sock"},
		})
		s := &AteWorkerService{}
		p := actorBootParams{
			actorUID: "actor-parallel-vmm-cleanup",
			actorDirs: &ateworkerpb.ActorDirs{
				RootDir:      t.TempDir(),
				RestoreDir:   dir,
				OciBundleDir: t.TempDir(),
			},
			assetPaths: map[string]string{
				assetKernel: "/var/lib/ate/actors/actor-parallel-vmm-cleanup/sandbox-assets/kata-kernel",
				assetImage:  "/var/lib/ate/actors/actor-parallel-vmm-cleanup/sandbox-assets/kata-image",
			},
			containers: []*ateworkerpb.Container{{Name: "missing-bundle"}},
		}
		err := s.restoreMemoryFidelity(t.Context(), p, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, dir, false, time.Now())
		if err == nil {
			t.Fatal("restoreMemoryFidelity succeeded with missing bundle, want error")
		}
		select {
		case <-vmmStarted:
		default:
			t.Fatal("earlyVMMCh did not start VMM before returning")
		}
		select {
		case <-launchedProc.Load().Done():
		case <-time.After(5 * time.Second):
			t.Fatal("early-launched VMM process was not stopped and reaped on bundle failure")
		}
		pid := int(launchedPID.Load())
		if killErr := syscall.Kill(pid, 0); !errors.Is(killErr, syscall.ESRCH) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
			t.Fatalf("early-launched VMM pid %d still alive after bundle failure (kill(0) = %v)", pid, killErr)
		}
	})

	t.Run("aborts acquired slot lease and removes staged dir on later stage error", func(t *testing.T) {
		t.Setenv(envMicroVMDiffSnapshot, "true")

		cgroupDir := t.TempDir()
		origOpenLeaf := openRestoreActorLeaf
		openRestoreActorLeaf = func(uid string, milliCPU, memHigh int64) (*cgroup.ActorLeaf, error) {
			return cgroup.OpenActorLeafUnder(cgroupDir, uid, milliCPU, memHigh)
		}
		t.Cleanup(func() { openRestoreActorLeaf = origOpenLeaf })

		tmpRoot := t.TempDir()
		origActorsDir := nodepath.ActorsDir
		nodepath.ActorsDir = filepath.Join(tmpRoot, "actors")
		t.Cleanup(func() { nodepath.ActorsDir = origActorsDir })

		tmpfsRoot := useTmpfsSlots(t)

		vmBase := filepath.Join(tmpRoot, "vm")
		origVMDir := restoreVMDir
		restoreVMDir = func(id string) string { return filepath.Join(vmBase, id) }
		t.Cleanup(func() { restoreVMDir = origVMDir })

		origLaunch := launchRestoreVMM
		launchRestoreVMM = func(ctx context.Context, _ ch.LaunchVMMOptions) (*child.Process, *ch.Client, error) {
			<-ctx.Done()
			return nil, nil, ctx.Err()
		}
		t.Cleanup(func() { launchRestoreVMM = origLaunch })

		const (
			baseID   = "golden-slot-cleanup-base"
			actorUID = "warm-slot-cleanup-actor"
		)
		base := bytes.Repeat([]byte{0x11}, 32*1024)
		coldPath := filepath.Join(tmpRoot, "cold-mem")
		if err := os.WriteFile(coldPath, base, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := ensureGoldenBaseCached(t.Context(), baseID, coldPath); err != nil {
			t.Fatalf("ensureGoldenBaseCached: %v", err)
		}
		baseFile := goldenBaseMemoryRangesPath(baseID)
		goldenPrewarmStarted.Store(baseFile, struct{}{})
		t.Cleanup(func() { goldenPrewarmStarted.Delete(baseFile) })
		pool := getOrCreateBaseSlotPool(baseFile, tmpfsRoot)
		if !pool.ready(t.Context()) {
			t.Fatal("tmpfs slot pool not ready")
		}
		pool.replenishOneSlot()
		seeded := waitIdleSlots(t, pool, 1)
		slotPath := seeded[0].path
		pool.idle <- seeded[0]

		restoreDir := writeSnapshotConfig(t, []map[string]any{
			{"tag": kata.FsTag, "socket": "/run/vc/vm/golden/virtiofsd.sock"},
		})
		if err := os.WriteFile(filepath.Join(restoreDir, baseIDFile), []byte(baseID), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(restoreDir, "state.json"), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
		warmMem := append([]byte(nil), base...)
		warmMem[0] = 0x99
		if err := os.WriteFile(filepath.Join(restoreDir, "memory-ranges"), warmMem, 0o600); err != nil {
			t.Fatal(err)
		}
		srcUpper := t.TempDir()
		if _, _, err := kata.MkdirUpperWorkDirs(srcUpper, "app"); err != nil {
			t.Fatal(err)
		}
		s := &AteWorkerService{}
		if err := s.tarRootfsUpper(t.Context(), srcUpper, restoreDir, []string{"app"}); err != nil {
			t.Fatalf("tarRootfsUpper: %v", err)
		}
		if err := s.maybeDeflateCheckpointAgainstGoldenBase(t.Context(), baseID, actorUID, restoreDir); err != nil {
			t.Fatalf("maybeDeflateCheckpointAgainstGoldenBase: %v", err)
		}

		// Track linkSlotFunc so the test proves prepDone actually acquired and
		// bound the seeded tmpfs slot before the later stage failed.
		var slotBound atomic.Bool
		origLinkSlot := linkSlotFunc
		linkSlotFunc = func(slotPath, outFile string) (bool, error) {
			slotBound.Store(true)
			return origLinkSlot(slotPath, outFile)
		}
		t.Cleanup(func() { linkSlotFunc = origLinkSlot })

		// Provide a valid bundle dir (including /etc for WriteRootfsEtcFiles) so
		// buildActorContainers, untarDone, and prepDone all complete
		// (deterministically acquiring the tmpfs slot) before
		// stageMergedRootfs/buildTaps fail later in the pipeline.
		bundleDir := filepath.Join(tmpRoot, "bundles")
		if err := os.MkdirAll(filepath.Join(bundleDir, "app", "rootfs", "etc"), 0o755); err != nil {
			t.Fatal(err)
		}
		actorRoot := filepath.Join(nodepath.ActorsDir, actorUID)
		if err := os.MkdirAll(actorRoot, 0o700); err != nil {
			t.Fatal(err)
		}
		p := actorBootParams{
			actorUID: actorUID,
			actorDirs: &ateworkerpb.ActorDirs{
				RootDir:      actorRoot,
				RestoreDir:   restoreDir,
				OciBundleDir: bundleDir,
			},
			assetPaths: map[string]string{
				assetKernel: "/var/lib/ate/actors/" + actorUID + "/sandbox-assets/kata-kernel",
				assetImage:  "/var/lib/ate/actors/" + actorUID + "/sandbox-assets/kata-image",
			},
			containers: []*ateworkerpb.Container{{Name: "app"}},
		}
		err := s.restoreMemoryFidelity(t.Context(), p, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, restoreDir, true, time.Now())
		if err == nil {
			t.Fatal("restoreMemoryFidelity succeeded without rootfs/VMM runtime, want error")
		}
		if !slotBound.Load() {
			t.Fatalf("prepDone never bound tmpfs slot before error: %v", err)
		}
		// abort() asynchronously resets dirty pages on slotPath back to base
		// and returns it to pool.idle (or removes it if pool.idle is full).
		deadline := time.Now().Add(5 * time.Second)
		for foundReset := false; !foundReset; {
			select {
			case returned := <-pool.idle:
				if returned.path == slotPath {
					got, rerr := os.ReadFile(slotPath)
					if rerr != nil || !bytes.Equal(got, base) {
						t.Fatalf("returned slot %q not reset to golden base (err=%v)", slotPath, rerr)
					}
					foundReset = true
				}
			default:
				if _, serr := os.Stat(slotPath); errors.Is(serr, os.ErrNotExist) {
					foundReset = true
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("aborted slot %q was neither returned to pool.idle nor removed", slotPath)
				}
				time.Sleep(2 * time.Millisecond)
			}
		}
		stagedDir := filepath.Join(actorRoot, "delta-restore")
		if _, serr := os.Stat(stagedDir); !errors.Is(serr, os.ErrNotExist) {
			t.Errorf("staged delta restore dir %q still exists after error (stat err=%v)", stagedDir, serr)
		}
	})
}
