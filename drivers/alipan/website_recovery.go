package alipan

import (
	"context"
	"errors"
	"time"

	core "github.com/nostalume/mountweave"
	"github.com/nostalume/mountweave/drivers/internal/upload"
)

const (
	stageRecoveryAge     = 24 * time.Hour
	stageRecoveryTimeout = 5 * time.Second
	stageRecoveryLimit   = 16
)

// WebsiteRecoveryOptions selects a private, local journal. Lock must provide
// exclusive ownership of each attempt across local processes, until released.
// With wait=false, a nil release and no error means the attempt is busy.
// Report receives the count still pending and any failure of the bounded sweep.
type WebsiteRecoveryOptions struct {
	Directory string
	Lock      func(ctx context.Context, name string, wait bool) (release func() error, err error)
	Report    func(pending int, err error)
}

func (w *websiteWriter) openRecovery(ctx context.Context, account string, opts *WebsiteRecoveryOptions) error {
	journal, err := upload.OpenStageJournal(opts.Directory, opts.Lock)
	if err != nil {
		return err
	}
	w.journal, w.scope = journal, account+"\x00"+w.d.opts.DriveID
	cleanup, cancel := context.WithTimeout(ctx, stageRecoveryTimeout)
	defer cancel()
	pending, err := journal.Recover(cleanup, stageRecoveryAge, stageRecoveryLimit, w.reconcileStage)
	if opts.Report != nil && (pending != 0 || err != nil) {
		opts.Report(pending, err)
	}
	return ctx.Err()
}

func (w *websiteWriter) abandonStage(ctx context.Context, attempt *upload.StageAttempt, record upload.StageRecord) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), stageRecoveryTimeout)
	defer cancel()
	resolved, err := w.reconcileStage(cleanup, record)
	if resolved {
		return errors.Join(err, attempt.Forget())
	}
	return err
}

func (w *websiteWriter) reconcileStage(ctx context.Context, record upload.StageRecord) (bool, error) {
	if record.Scope != w.scope || record.Parent != w.staging {
		return false, nil
	}
	if record.Phase == upload.StagePreparing || record.ObjectID == "" || record.Size == nil {
		return false, nil
	}

	// This read validates the native file and drive IDs. Only the exact
	// verified staging object may be reclaimed.
	f, err := w.d.websiteFile(ctx, record.ObjectID)
	if core.CodeOf(err) == core.NotFound {
		return record.Phase == upload.StageReady || record.Phase == upload.StageDiscardable, nil
	}
	if err != nil {
		return false, err
	}
	if f.Type != "file" || f.Size == nil || *f.Size != *record.Size {
		return false, nil
	}

	switch record.Phase {
	case upload.StagePublishing:
		// The move can still arrive. Exact target placement confirms success,
		// while an object still under staging cannot prove failure.
		return f.Parent == record.TargetParent && f.Name == record.TargetName, nil
	case upload.StageReady, upload.StageDiscardable:
		if f.Parent != w.staging || f.Name != record.Name {
			return false, nil
		}
		receipt, err := w.d.websiteTrash(ctx, ctx, record.ObjectID)
		return receipt.Effect == core.Applied, err
	default:
		return false, nil
	}
}
