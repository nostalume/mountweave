package pan115cdp

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"

	"github.com/chromedp/cdproto/network"
	"github.com/chromedp/chromedp"
	core "github.com/nostalume/mountweave"
	"github.com/nostalume/mountweave/drivers/pan115"
)

const (
	trashPath     = "/storage/recyclebin"
	trashPageSize = 30
)

func trashQuery(offset int64) string {
	return "asc=0&format=json&limit=" + strconv.Itoa(trashPageSize) + "&o=dtime&offset=" + strconv.FormatInt(offset, 10)
}

func requestTrashPage(ctx context.Context, start int64) error {
	request := `(async url => {
		if (window !== window.top || location.origin !== "` + Origin + `" || location.pathname !== "` + trashPath + `") return -1;
		const r = await fetch(url, {credentials:"include",redirect:"error",cache:"no-store",signal:AbortSignal.timeout(12000)});
		if (!r.ok) return r.status;
		const body = r.body.getReader();
		let received = 0;
		for (;;) {
			const chunk = await body.read();
			if (chunk.done) return r.status;
			received += chunk.value.byteLength;
			if (received > ` + strconv.Itoa(maxListing) + `) { await body.cancel(); return -2; }
		}
	})(`
	target := "https://webapi.115.com/rb?" + trashQuery(start)
	status, err := chromedp.Run(ctx, chromedp.Evaluate[int](request+strconv.Quote(target)+")", chromedp.EvalAwaitPromise))
	if err != nil {
		return directoryFailure(ctx, ctx)
	}
	if status == -1 {
		return core.Fail(core.UpstreamAccessDenied, pan115.ErrWebsiteBindingMismatch)
	}
	if status == -2 {
		return badDirectory("115 website recycle receipt was oversized")
	}
	return nil
}

func readTrashPage(ctx context.Context, event network.EventResponseReceived, offset int64) (pan115.WebsitePage, error) {
	var reply struct {
		State         bool
		Count, Offset json.Number
		Limit         json.Number `json:"page_size"`
		Data          []struct {
			ID     json.Number `json:"id"`
			Parent json.Number `json:"cid"`
			Name   string      `json:"file_name"`
			Type   json.Number `json:"type"`
			Size   json.Number `json:"file_size"`
		}
	}
	if err := readReceipt(ctx, event, &reply); err != nil {
		return pan115.WebsitePage{}, err
	}
	if !reply.State {
		return pan115.WebsitePage{}, core.Fail(core.UpstreamAccessDenied, errors.New("115 website declined the recycle list"))
	}
	count, err := reply.Count.Int64()
	rows := int64(len(reply.Data))
	if err != nil || count < offset || rows != min(trashPageSize, count-offset) || reply.Data == nil ||
		(reply.Offset != json.Number(strconv.FormatInt(offset, 10)) && (offset != 0 || reply.Offset != "")) ||
		(reply.Limit != "" && reply.Limit != json.Number(strconv.Itoa(trashPageSize))) {
		return pan115.WebsitePage{}, badDirectory("115 website recycle page bounds were invalid")
	}
	p := pan115.WebsitePage{ParentID: "0", Offset: offset, Limit: trashPageSize, Count: count, Items: make([]pan115.WebsiteItem, 0, rows)}
	for _, f := range reply.Data {
		item := pan115.WebsiteItem{ID: f.ID.String(), ParentID: f.Parent.String(), Name: f.Name, Directory: f.Type == "2"}
		switch f.Type {
		case "1":
			item.Size, err = f.Size.Int64()
			if err != nil {
				return pan115.WebsitePage{}, badDirectory("115 website recycle file size was invalid")
			}
		case "2":
		default:
			return pan115.WebsitePage{}, badDirectory("115 website recycle entry type was invalid")
		}
		p.Items = append(p.Items, item)
	}
	return p, nil
}
