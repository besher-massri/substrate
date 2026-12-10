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

package snapshottracker

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"

	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/cmd/atelet/internal/atomicfile"
	"go.ate.dev/substrate/internal/nodepath"
)

// saveLocked writes what atelet tracks of the actor to its snapshot state
// file. An actor whose directory is gone was terminated on this node, so it is
// not written, and requeueLocked drops its entry as it does once the file is
// written. Best-effort: if writing fails, the entry stays in memory and atelet
// carries on from it, and a restart loses what changed.
func (t *Tracker) saveLocked(a *actorSnapshots) {
	if err := t.writeStateLocked(a); err != nil {
		slog.Warn("Failed to save the actor's snapshot state", slog.String("actorUID", a.actorUID), slog.Any("err", err))
	}
}

// writeStateLocked writes the actor's snapshot state file as saveLocked does,
// and returns the error if writing fails.
func (t *Tracker) writeStateLocked(a *actorSnapshots) error {
	if _, err := os.Stat(ateletpath.ActorPath(a.actorUID)); errors.Is(err, os.ErrNotExist) {
		slog.Warn("Dropping the snapshot state of an actor whose directory is gone", slog.String("actorUID", a.actorUID))
		a.unsaved = false
		t.undurableActorsTally.forget(a.actorUID)
		return nil
	}
	// The tally follows the entry, which atelet carries on from even if the
	// write fails.
	t.undurableActorsTally.observe(a)
	data, err := json.Marshal(a.actorSnapshotsRecord)
	if err == nil {
		err = atomicfile.Write(ateletpath.ActorSnapshotStateFile(a.actorUID), data, 0o600)
	}
	a.unsaved = err != nil
	return err
}

// readSnapshotState reads what atelet tracked of the actor from its snapshot
// state file, or returns nil when the file does not exist or cannot be read.
func readSnapshotState(actorUID string) *actorSnapshots {
	data, err := os.ReadFile(ateletpath.ActorSnapshotStateFile(actorUID))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	var rec actorSnapshotsRecord
	if err == nil {
		err = json.Unmarshal(data, &rec)
	}
	if err != nil {
		slog.Warn("Skipping an unreadable snapshot state file", slog.String("actorUID", actorUID), slog.Any("err", err))
		return nil
	}
	return &actorSnapshots{actorUID: actorUID, actorSnapshotsRecord: rec}
}

// removeSnapshotState deletes the actor's snapshot state file. A missing file
// is not an error.
func removeSnapshotState(actorUID string) error {
	if err := os.Remove(ateletpath.ActorSnapshotStateFile(actorUID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("while deleting the actor's snapshot state: %w", err)
	}
	return nil
}

// removeDetachedActorState deletes a detached actor's snapshot state file and
// its now-empty directory once its detach report is no longer due.
func removeDetachedActorState(actorUID string) {
	if err := removeSnapshotState(actorUID); err != nil {
		slog.Warn("Failed to remove the detached actor's snapshot state", slog.String("actorUID", actorUID), slog.Any("err", err))
		return
	}
	if err := os.Remove(ateletpath.ActorPath(actorUID)); err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTEMPTY) && !errors.Is(err, syscall.EEXIST) {
		slog.Warn("Failed to remove the detached actor's directory", slog.String("actorUID", actorUID), slog.Any("err", err))
	}
}

// savedActorUIDs returns the UIDs of the actors with a snapshot state file on
// this node. A node with no actor directories yet has none. An actor whose
// file cannot be checked is included, so reading the file reports why.
func savedActorUIDs() ([]string, error) {
	entries, err := os.ReadDir(nodepath.ActorsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("while listing actor directories: %w", err)
	}
	var actorUIDs []string
	for _, entry := range entries {
		if !entry.IsDir() || ateletpath.IsInternalDir(entry.Name()) {
			continue
		}
		if _, err := os.Stat(ateletpath.ActorSnapshotStateFile(entry.Name())); errors.Is(err, os.ErrNotExist) {
			continue
		}
		actorUIDs = append(actorUIDs, entry.Name())
	}
	return actorUIDs, nil
}

// MigrateSnapshotStateFiles moves each actor's snapshot state file from
// ateletpath.NextSnapshotStateFile, where a future release keeps it, to
// ateletpath.ActorSnapshotStateFile. atelet calls it once at startup, before
// it creates the tracker: only one atelet runs on a node, so a file there was
// written before this atelet started, and from then on only
// ActorSnapshotStateFile is used. It syncs each moved file before removing the
// original, so a crash in between leaves two identical copies, which the next
// startup moves again. A file whose actor directory is gone is removed, as
// saveLocked keeps no state for such an actor. The actor's snapshot directory
// is then removed too if that left it empty, since nothing else removes it once
// the actor has detached or is gone.
func MigrateSnapshotStateFiles() error {
	entries, err := os.ReadDir(nodepath.SnapshotsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("while listing %s: %w", nodepath.SnapshotsDir, err)
	}
	for _, entry := range entries {
		if !entry.IsDir() || ateletpath.IsInternalDir(entry.Name()) {
			continue
		}
		entryDir := filepath.Join(nodepath.SnapshotsDir, entry.Name())
		if len(entry.Name()) == 2 {
			subEntries, err := os.ReadDir(entryDir)
			if err != nil {
				return fmt.Errorf("while listing %s: %w", entryDir, err)
			}
			for _, sub := range subEntries {
				if !sub.IsDir() {
					continue
				}
				if err := migrateSnapshotStateFileAt(sub.Name(), filepath.Join(entryDir, sub.Name())); err != nil {
					return err
				}
			}
		}
		if err := migrateSnapshotStateFileAt(entry.Name(), entryDir); err != nil {
			return err
		}
		if len(entry.Name()) > 2 {
			if err := migrateLegacySnapshotDir(entry.Name(), entryDir); err != nil {
				return err
			}
		}
	}
	return nil
}

// migrateLegacySnapshotDir moves an unsharded <SnapshotsDir>/<actorUID>
// directory left behind by a pre-sharding release into its 256-way sharded
// location <SnapshotsDir>/<actorUID[:2]>/<actorUID> via a same-mount rename.
func migrateLegacySnapshotDir(actorUID, legacyDir string) error {
	dstDir := ateletpath.ActorSnapshotPath(actorUID)
	if dstDir == legacyDir {
		return nil
	}
	if _, err := os.Stat(legacyDir); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("while checking legacy snapshot dir %s: %w", legacyDir, err)
	}
	if err := os.MkdirAll(filepath.Dir(dstDir), 0o700); err != nil {
		return fmt.Errorf("while creating shard bucket %s: %w", filepath.Dir(dstDir), err)
	}
	if err := os.Rename(legacyDir, dstDir); err == nil {
		slog.Info("Moved legacy unsharded snapshot directory into shard bucket",
			slog.String("actorUID", actorUID), slog.String("from", legacyDir), slog.String("to", dstDir))
		return nil
	} else if !errors.Is(err, syscall.ENOTEMPTY) && !errors.Is(err, syscall.EEXIST) {
		return fmt.Errorf("while migrating legacy snapshot dir %s to %s: %w", legacyDir, dstDir, err)
	}
	// Destination already exists (for example after an interrupted upgrade):
	// move any remaining entries into dstDir and remove legacyDir once empty.
	children, err := os.ReadDir(legacyDir)
	if err != nil {
		return fmt.Errorf("while reading legacy snapshot dir %s: %w", legacyDir, err)
	}
	for _, child := range children {
		src := filepath.Join(legacyDir, child.Name())
		dst := filepath.Join(dstDir, child.Name())
		if _, statErr := os.Stat(dst); statErr == nil {
			continue
		}
		if err := os.Rename(src, dst); err != nil && !errors.Is(err, syscall.EEXIST) && !errors.Is(err, syscall.ENOTEMPTY) {
			return fmt.Errorf("while moving %s to %s: %w", src, dst, err)
		}
	}
	if err := os.Remove(legacyDir); err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTEMPTY) && !errors.Is(err, syscall.EEXIST) {
		slog.Warn("Failed to remove legacy snapshot directory after merge", slog.String("actorUID", actorUID), slog.Any("err", err))
	}
	return nil
}

func migrateSnapshotStateFileAt(actorUID, snapDir string) error {
	from := filepath.Join(snapDir, filepath.Base(ateletpath.NextSnapshotStateFile(actorUID)))
	data, err := os.ReadFile(from)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("while reading %s: %w", from, err)
	}
	if _, err := os.Stat(ateletpath.ActorPath(actorUID)); errors.Is(err, os.ErrNotExist) {
		slog.Warn("Removing the snapshot state file of an actor whose directory is gone", slog.String("actorUID", actorUID), slog.String("path", from))
	} else if err != nil {
		return fmt.Errorf("while checking the actor directory: %w", err)
	} else {
		to := ateletpath.ActorSnapshotStateFile(actorUID)
		if err := os.MkdirAll(filepath.Dir(to), 0o700); err != nil {
			return fmt.Errorf("while creating %s: %w", filepath.Dir(to), err)
		}
		if err := atomicfile.WriteSync(to, data, 0o600); err != nil {
			return fmt.Errorf("while writing %s: %w", to, err)
		}
		slog.Info("Moved the actor's snapshot state file", slog.String("actorUID", actorUID), slog.String("from", from), slog.String("to", to))
	}
	if err := os.Remove(from); err != nil {
		return fmt.Errorf("while removing %s: %w", from, err)
	}
	if err := os.Remove(snapDir); err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTEMPTY) && !errors.Is(err, syscall.EEXIST) {
		slog.Warn("Failed to remove the actor's empty snapshot directory", slog.String("actorUID", actorUID), slog.Any("err", err))
	}
	return nil
}
