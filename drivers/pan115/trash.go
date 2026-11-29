package pan115

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"

	core "github.com/nostalume/mountweave"
	"github.com/nostalume/mountweave/drivers/internal/httpcontent"
)

const recyclePageLimit = 200

// EnumerateTrash lists the recycle bin of a verified 115 account root.
func (d *Driver) EnumerateTrash(ctx context.Context, address core.NativeAddress) (core.Iterator, error) {
	if err := d.check(ctx, address); err != nil {
		return nil, err
	}
	if address.Value() != "/" || d.root.ID != "0" {
		return nil, core.Fail(core.UnsupportedOperation, nil)
	}
	if d.website != nil {
		if _, ok := d.website.session.(websiteTrashLister); !ok {
			return nil, core.Fail(core.UnsupportedOperation, nil)
		}
	}
	life, cancel := context.WithCancel(context.WithoutCancel(ctx))
	return &iterator{d: d, trash: true, life: life, cancel: cancel}, nil
}

type recyclePage struct {
	offset, limit *int64
	total         json.Number
	rows          []core.Metadata
	ids           map[string]struct{}
}

type recycledItem struct {
	ID     nativeID    `json:"id"`
	Parent *nativeID   `json:"cid"`
	Name   string      `json:"file_name"`
	Type   string      `json:"type"`
	Size   json.Number `json:"file_size"`
	Status string      `json:"status"`
}

func (p *recyclePage) UnmarshalJSON(data []byte) error {
	d := json.NewDecoder(bytes.NewReader(data))
	if opening, err := d.Token(); err != nil || opening != json.Delim('{') {
		return errors.New("115 recycle response did not contain a data object")
	}
	fields := map[string]any{"offset": &p.offset, "limit": &p.limit, "count": &p.total}
	p.ids = make(map[string]struct{})
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return err
		}
		name := key.(string) // An object member name is always a string.
		if out, ok := fields[name]; ok {
			if out == nil {
				return errors.New("repeated 115 recycle pagination field")
			}
			fields[name] = nil
			if err := d.Decode(out); err != nil {
				return err
			}
			continue
		}
		if !httpcontent.ValidDecimalID(name) {
			var extra json.RawMessage
			if err := d.Decode(&extra); err != nil {
				return err
			}
			continue
		}
		if _, repeated := p.ids[name]; repeated || len(p.rows) == recyclePageLimit {
			return errors.New("repeated identity or oversized 115 recycle page")
		}
		var row recycledItem
		if err := d.Decode(&row); err != nil {
			return err
		}
		meta, err := row.metadata(name)
		if err != nil {
			return err
		}
		p.rows = append(p.rows, meta)
		p.ids[name] = struct{}{}
	}
	_, err := d.Token()
	return err
}

func (r recycledItem) metadata(key string) (core.Metadata, error) {
	if r.ID == "0" || string(r.ID) != key || !core.ValidName(r.Name) || r.Status != "0" && r.Status != "-1" {
		return core.Metadata{}, errors.New("invalid 115 recycle identity, name or state")
	}
	var bytes int64
	switch r.Type {
	case "1":
		size, err := r.Size.Int64()
		if err != nil || size < 0 {
			return core.Metadata{}, errors.New("invalid 115 recycle file size")
		}
		bytes = size
	case "2":
	default:
		return core.Metadata{}, errors.New("invalid 115 recycle entry type")
	}
	return trashMetadata(r.Name, r.Type == "2", bytes, r.Parent != nil && *r.Parent == "0"), nil
}

func (i *iterator) nextTrash(ctx context.Context, n int) ([]core.Metadata, error) {
	n = min(n, recyclePageLimit)
	if i.d.website != nil {
		return i.nextWebsiteTrash(ctx, n)
	}
	var reply struct {
		Code int64       `json:"code"`
		Data recyclePage `json:"data"`
	}
	if err := i.d.call(ctx, "GET", "/open/rb/list", url.Values{
		"offset": {strconv.FormatInt(i.offset, 10)}, "limit": {strconv.Itoa(n)},
	}, nil, &reply); err != nil {
		return nil, err
	}
	page := reply.Data
	total, err := page.total.Int64()
	if reply.Code != 0 || err != nil || page.offset == nil || *page.offset != i.offset ||
		page.limit == nil {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid 115 recycle page bounds"))
	}
	return i.advanceTrash(ctx, n, *page.limit, total, page.rows, page.ids)
}

func (i *iterator) nextWebsiteTrash(ctx context.Context, n int) ([]core.Metadata, error) {
	b := i.d.website
	view, err := b.session.(websiteTrashLister).ListTrash(ctx, b.account, i.offset, n)
	if err := websiteError(ctx, err); err != nil {
		return nil, err
	}
	if view.Account != b.account {
		return nil, core.Fail(core.UpstreamAccessDenied, ErrWebsiteBindingMismatch)
	}
	if view.ParentID != "0" || view.Offset != i.offset || view.Items == nil || len(view.Items) > n {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid 115 website recycle page"))
	}
	rows := make([]core.Metadata, 0, len(view.Items))
	ids := make(map[string]struct{}, len(view.Items))
	for _, item := range view.Items {
		if _, repeated := ids[item.ID]; repeated || !httpcontent.ValidDecimalID(item.ID) || item.ID == "0" ||
			(item.ParentID != "" && !httpcontent.ValidDecimalID(item.ParentID)) || !core.ValidName(item.Name) || !item.Directory && item.Size < 0 {
			return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid 115 website recycle entry"))
		}
		rows = append(rows, trashMetadata(item.Name, item.Directory, item.Size, item.ParentID == "0"))
		ids[item.ID] = struct{}{}
	}
	return i.advanceTrash(ctx, n, view.Limit, view.Count, rows, ids)
}

func trashMetadata(name string, directory bool, size int64, root bool) core.Metadata {
	meta := core.Metadata{Name: name, Kind: core.Directory}
	if !directory {
		meta.Kind, meta.Size = core.File, &size
	}
	if root {
		meta.Recycle = &core.RecycleInfo{OriginalPath: "/" + name}
	}
	return meta
}

func (i *iterator) advanceTrash(ctx context.Context, requested int, limit, total int64, rows []core.Metadata, ids map[string]struct{}) ([]core.Metadata, error) {
	count := int64(len(rows))
	if limit < 1 || limit > int64(requested) || count > limit || total < i.offset || count > total-i.offset || count == 0 && total > i.offset {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid 115 recycle page bounds"))
	}
	for id := range ids {
		if _, repeated := i.previousTrashIDs[id]; repeated {
			return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("115 repeated a recycle identity across pages"))
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if i.offset+count < total {
		i.previousTrashIDs = ids
	}
	return i.advance(rows, total)
}
