package upload

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	core "github.com/nostalume/mountweave"
)

type StagePhase string

const (
	StagePreparing   StagePhase = "preparing"
	StageReady       StagePhase = "ready"
	StagePublishing  StagePhase = "publishing"
	StageDiscardable StagePhase = "discardable"
)

// StageRecord identifies a locally owned remote attempt. Only the provider can
// determine whether its native work has stopped and the object can be removed.
type StageRecord struct {
	Scope        string     `json:"scope"`
	Name         string     `json:"name"`
	ObjectID     string     `json:"object_id,omitempty"`
	Parent       string     `json:"parent"`
	TargetParent string     `json:"target_parent"`
	TargetName   string     `json:"target_name"`
	Size         *int64     `json:"size,omitempty"`
	Phase        StagePhase `json:"phase"`
	Updated      time.Time  `json:"updated"`
}

// StageLock leases an attempt name within the host's journal scope. A busy
// nonblocking request returns a nil release function and no error.
type StageLock func(ctx context.Context, name string, wait bool) (release func() error, err error)

type StageJournal struct {
	directory string
	lock      StageLock
}

type StageAttempt struct {
	path    string
	record  StageRecord
	bytes   int
	release func() error
	failed  bool
}

const (
	stagePrefix = "remote-"
	stageSuffix = ".jsonl"
	stageLimit  = 16 << 10
)

var stageJournalIO = errors.New("remote staging journal I/O failed")

// OpenStageJournal uses an existing private directory and an exclusive host
// lock shared by callers that use this directory. Record names are single-use.
func OpenStageJournal(directory string, lock StageLock) (*StageJournal, error) {
	if !filepath.IsAbs(directory) || lock == nil {
		return nil, core.Fail(core.InvalidRequest, errors.New("remote staging requires a private directory and an attempt lock"))
	}
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0 {
		return nil, core.Fail(core.InvalidRequest, errors.New("remote staging journal directory is unavailable"))
	}
	return &StageJournal{directory: directory, lock: lock}, nil
}

func validStageName(name string) bool {
	if len(name) == 0 || len(name) > 128 {
		return false
	}
	for _, r := range name {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '-' && r != '_' {
			return false
		}
	}
	return true
}

func (r StageRecord) valid() bool {
	if !validStageName(r.Name) || r.Scope == "" || r.Parent == "" || r.TargetParent == "" ||
		!core.ValidName(r.TargetName) || r.Updated.IsZero() || r.Size != nil && *r.Size < 0 {
		return false
	}
	switch r.Phase {
	case StagePreparing:
		return true
	case StageReady, StagePublishing, StageDiscardable:
		return r.ObjectID != ""
	default:
		return false
	}
}

func (r StageRecord) follows(previous StageRecord) bool {
	if !r.valid() || r.Scope != previous.Scope || r.Name != previous.Name || r.Parent != previous.Parent ||
		r.TargetParent != previous.TargetParent || r.TargetName != previous.TargetName ||
		(r.Size == nil) != (previous.Size == nil) || r.Size != nil && *r.Size != *previous.Size ||
		previous.ObjectID != "" && r.ObjectID != previous.ObjectID || r.Updated.Before(previous.Updated) {
		return false
	}
	switch previous.Phase {
	case StagePreparing:
		return r.Phase == StageReady || r.Phase == StageDiscardable ||
			r.Phase == StagePreparing && previous.ObjectID == "" && r.ObjectID != ""
	case StageReady:
		return r.Phase == StagePublishing || r.Phase == StageDiscardable
	case StagePublishing:
		return r.Phase == StageDiscardable
	default:
		return false
	}
}

func (j *StageJournal) Begin(ctx context.Context, record StageRecord) (_ *StageAttempt, err error) {
	record.Updated = time.Now().UTC()
	if !record.valid() || record.Phase != StagePreparing || record.ObjectID != "" {
		return nil, core.Fail(core.InvalidRequest, nil)
	}
	release, err := j.lock(ctx, record.Name, true)
	if err != nil {
		return nil, err
	}
	if release == nil {
		return nil, stageJournalIO
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, release())
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a := &StageAttempt{path: filepath.Join(j.directory, stagePrefix+record.Name+stageSuffix), release: release}
	if err := a.append(record, os.O_CREATE|os.O_EXCL|os.O_WRONLY); err != nil {
		return nil, err
	}
	return a, nil
}

// Save syncs a complete transition before returning. The caller can submit a
// native publication only after saving StagePublishing successfully.
func (a *StageAttempt) Save(record StageRecord) error {
	if a.release == nil || a.failed || a.path == "" {
		return os.ErrClosed
	}
	record.Updated = time.Now().UTC()
	if record.Updated.Before(a.record.Updated) {
		record.Updated = a.record.Updated
	}
	if !record.follows(a.record) {
		return core.Fail(core.InvalidRequest, nil)
	}
	return a.append(record, os.O_APPEND|os.O_WRONLY)
}

func (a *StageAttempt) append(record StageRecord, flags int) error {
	row, err := json.Marshal(record)
	if err != nil || a.bytes+len(row)+1 > stageLimit {
		return core.Fail(core.InvalidRequest, errors.New("remote staging record exceeds its budget"))
	}
	f, err := os.OpenFile(a.path, flags, 0600)
	if err != nil {
		return stageJournalIO
	}
	_, err = f.Write(append(row, '\n'))
	if err == nil {
		err = f.Sync()
	}
	if errors.Join(err, f.Close()) != nil {
		a.failed = true
		return stageJournalIO
	}
	a.bytes += len(row) + 1
	if record.Size != nil {
		size := *record.Size
		record.Size = &size
	}
	a.record = record
	return nil
}

// Forget removes a terminal record while the attempt still owns its lock.
func (a *StageAttempt) Forget() error {
	if a.release == nil {
		return os.ErrClosed
	}
	if a.path == "" {
		return nil
	}
	if err := removeStage(a.path); err != nil {
		return err
	}
	a.path = ""
	return nil
}

func (a *StageAttempt) Close() error {
	release := a.release
	if release == nil {
		return nil
	}
	a.release = nil
	return release()
}

// Recover checks at most limit journal records. It skips active or young
// attempts, retains malformed records, and removes only successfully settled
// records. The returned count covers retained records that this pass examined.
func (j *StageJournal) Recover(ctx context.Context, age time.Duration, limit int, reconcile func(context.Context, StageRecord) (bool, error)) (pending int, err error) {
	if age < 0 || limit < 1 || reconcile == nil {
		return 0, core.Fail(core.InvalidRequest, nil)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	dir, err := os.Open(j.directory)
	if err != nil {
		return 0, stageJournalIO
	}
	cursor := filepath.Join(j.directory, "scan.cursor")
	start := stageScanPosition(cursor)
	position := 0
	defer func() {
		if dir.Close() != nil {
			err = errors.Join(err, stageJournalIO)
		}
		if position != start && writeStageScanPosition(cursor, position) != nil {
			err = errors.Join(err, stageJournalIO)
		}
	}()
	cutoff := time.Now().Add(-age)
	for limit > 0 {
		if fail := ctx.Err(); fail != nil {
			return pending, errors.Join(err, fail)
		}
		entries, readErr := dir.ReadDir(1)
		if len(entries) == 0 && readErr == io.EOF {
			position = 0
			break
		}
		if len(entries) == 0 || readErr != nil && readErr != io.EOF {
			return pending, errors.Join(err, stageJournalIO)
		}
		entry := entries[0]
		name, ok := strings.CutPrefix(entry.Name(), stagePrefix)
		if !ok {
			continue
		}
		name, ok = strings.CutSuffix(name, stageSuffix)
		if !ok || !validStageName(name) {
			continue
		}
		position++
		if position <= start {
			continue
		}
		limit--
		keep, fail := j.recoverOne(ctx, name, entry.Name(), cutoff, reconcile)
		if keep {
			pending++
		}
		if fail != nil {
			err = errors.Join(err, fail)
		}
	}
	return pending, err
}

// The cursor schedules local scans only. A missing or interrupted update
// restarts the pass. Record ownership still comes from the attempt lease.
func stageScanPosition(path string) int {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return 0
	}
	f, err := os.Open(path)
	if err != nil {
		return 0
	}
	data, err := io.ReadAll(io.LimitReader(f, 32))
	if errors.Join(err, f.Close()) != nil || len(data) == 0 || data[len(data)-1] != '\n' {
		return 0
	}
	offset, err := strconv.Atoi(string(data[:len(data)-1]))
	if err != nil || offset < 0 {
		return 0
	}
	return offset
}

func writeStageScanPosition(path string, position int) error {
	info, err := os.Lstat(path)
	if err == nil && !info.Mode().IsRegular() || err != nil && !errors.Is(err, os.ErrNotExist) {
		return stageJournalIO
	}
	return os.WriteFile(path, []byte(strconv.Itoa(position)+"\n"), 0600)
}

func (j *StageJournal) recoverOne(ctx context.Context, name, file string, cutoff time.Time,
	reconcile func(context.Context, StageRecord) (bool, error)) (_ bool, err error) {
	release, err := j.lock(ctx, name, false)
	if err != nil || release == nil {
		return err != nil, err
	}
	defer func() { err = errors.Join(err, release()) }()
	path := filepath.Join(j.directory, file)
	record, err := readStage(path, name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return true, err
	}
	if record.Updated.After(cutoff) {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	resolved, err := reconcile(ctx, record)
	if err != nil || !resolved {
		return true, err
	}
	err = removeStage(path)
	return err != nil, err
}

func readStage(path, name string) (StageRecord, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return StageRecord{}, os.ErrNotExist
	}
	if err != nil || !info.Mode().IsRegular() || runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0 {
		return StageRecord{}, stageJournalIO
	}
	f, err := os.Open(path)
	if err != nil {
		return StageRecord{}, stageJournalIO
	}
	data, err := io.ReadAll(io.LimitReader(f, stageLimit+1))
	if errors.Join(err, f.Close()) != nil {
		return StageRecord{}, stageJournalIO
	}
	corrupt := errors.New("remote staging journal contains an incomplete or invalid record")
	if len(data) == 0 || len(data) > stageLimit || data[len(data)-1] != '\n' {
		return StageRecord{}, corrupt
	}
	var previous StageRecord
	for line := range bytes.SplitSeq(data[:len(data)-1], []byte{'\n'}) {
		var record StageRecord
		decoder := json.NewDecoder(bytes.NewReader(line))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&record) != nil || decoder.Decode(new(any)) != io.EOF ||
			record.Name != name || !record.valid() {
			return StageRecord{}, corrupt
		}
		if previous.Phase == "" {
			if record.Phase != StagePreparing || record.ObjectID != "" {
				return StageRecord{}, corrupt
			}
		} else if !record.follows(previous) {
			return StageRecord{}, corrupt
		}
		previous = record
	}
	return previous, nil
}

func removeStage(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return stageJournalIO
	}
	return nil
}
