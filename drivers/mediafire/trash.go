package mediafire

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"time"

	core "github.com/nostalume/mountweave"
)

const trashChunkSize = 100

var mediaFireFolderKey = regexp.MustCompile(`^[a-z0-9]{13}$`)

type trashChunk struct {
	Type           string      `json:"content_type"`
	Chunk          json.Number `json:"chunk_number"`
	Size           json.Number `json:"chunk_size"`
	Count          json.Number
	Files, Folders []trashRow
}

type trashRow struct {
	FolderKey, QuickKey, Name, Filename string
	Size                                json.Number
	Date                                string `json:"delete_date"`
}

// EnumerateTrash reads the verified account's personal recycle bin.
func (w *Website) EnumerateTrash(ctx context.Context, address core.NativeAddress) (core.Iterator, error) {
	if err := w.active(ctx); err != nil {
		return nil, err
	}
	browser, ok := w.website.session.(*BrowserSession)
	if !ok || !w.personalRoot || address != core.NativePath("/") {
		return nil, core.Fail(core.UnsupportedOperation, nil)
	}
	return &iterator{scan: listing{d: w.Driver, chunk: 1, trash: browser}}, nil
}

func (s *listing) nextTrash(ctx context.Context) ([]core.Metadata, error) {
	if s.done {
		return nil, io.EOF
	}
	kind := "folders"
	if s.files {
		kind = "files"
	}
	request := WebsiteListRequest{ContentType: kind, Chunk: s.chunk}
	receipt, err := s.d.listWebsite(ctx, request, s.trash)
	if err != nil {
		return nil, err
	}
	page := receipt.TrashContent
	if page == nil || page.Type != kind || s.files && len(page.Folders) != 0 || !s.files && len(page.Files) != 0 {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid MediaFire recycle listing"))
	}
	chunk, chunkErr := page.Chunk.Int64()
	size, sizeErr := page.Size.Int64()
	count, countErr := page.Count.Int64()
	rows := page.Folders
	if s.files {
		rows = page.Files
	}
	// A nonempty chunk must contain exactly the rows owed by the reported count.
	// Division also guards the offset multiplication.
	if chunkErr != nil || chunk != s.chunk || sizeErr != nil || size != trashChunkSize ||
		countErr != nil || count < 0 || chunk-1 > count/trashChunkSize {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid MediaFire recycle chunk"))
	}
	left := count - (chunk-1)*trashChunkSize
	if chunk > 1 && left == 0 || int64(len(rows)) != min(left, trashChunkSize) {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("MediaFire recycle count disagrees with chunk"))
	}
	current := make(map[string]struct{}, len(rows))
	items := make([]core.Metadata, len(rows))
	for i, row := range rows {
		id, meta := row.FolderKey, core.Metadata{Name: row.Name, Kind: core.Directory}
		if s.files {
			id, meta.Name, meta.Kind = row.QuickKey, row.Filename, core.File
			if raw := row.Size; raw != "" {
				size, err := raw.Int64()
				if err != nil || size < 0 {
					return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid MediaFire recycle file size"))
				}
				meta.Size = &size
			}
		}
		if s.files && !mediaFireFileKey.MatchString(id) || !s.files && !mediaFireFolderKey.MatchString(id) {
			return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid MediaFire recycle identity"))
		}
		_, seen := current[id]
		_, prior := s.previous[id]
		if seen || prior {
			return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("repeated MediaFire recycle identity"))
		}
		if !core.ValidName(meta.Name) {
			return nil, core.Fail(core.UnrepresentableName, nil)
		}
		// The native examples use a wall-clock date. Keep only timestamps with a known offset.
		if at, err := time.Parse(time.RFC3339, row.Date); err == nil {
			meta.Recycle = &core.RecycleInfo{DeletedAt: &at}
		}
		current[id], items[i] = struct{}{}, meta
	}
	more := left > int64(len(rows))
	if more {
		s.previous = current
	}
	return items, s.advance(more)
}
