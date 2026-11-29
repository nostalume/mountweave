package lanzou

import (
	"context"
	"encoding/json"

	core "github.com/nostalume/mountweave"
)

// RemoveWithDisposition recycles one file through the bound LanZou website session.
func (d *Driver) RemoveWithDisposition(ctx context.Context, address core.NativeAddress, opts core.RemoveOptions) (core.Change, error) {
	unchanged := core.Change{Effect: core.Unchanged}
	if opts.Disposition != core.RemoveTrash || !opts.When.Empty() ||
		(opts.Target != "" && opts.Target != core.RemoveNonDirectory) {
		return unchanged, core.Fail(core.UnsupportedOperation, nil)
	}
	if d.account == "" {
		return unchanged, core.Fail(core.UpstreamAccessDenied, ErrWebsiteAccountUnverified)
	}
	file, err := d.resolve(ctx, address)
	if err != nil {
		return unchanged, err
	}
	if file.meta.Kind != core.File {
		return unchanged, core.Fail(core.NotFile, nil)
	}
	if err := ctx.Err(); err != nil {
		return unchanged, err
	}
	args, _ := json.Marshal(struct {
		File    string `json:"file"`
		Account string `json:"account"`
	}{file.id, d.account})
	unknown := core.Change{Effect: core.Unknown}
	raw, err := d.call(ctx, lanZouRecycle, args)
	if err != nil {
		return unknown, err
	}
	var reply struct {
		Code              string
		HTTP              int
		SignIn            bool `json:"sign_in"`
		AccountMismatch   bool `json:"account_mismatch"`
		AccountUnverified bool `json:"account_unverified"`
	}
	if len(raw) > 512 || json.Unmarshal(raw, &reply) != nil {
		return unknown, core.Fail(core.InvalidUpstreamResponse, nil)
	}
	switch {
	case reply.SignIn:
		return unchanged, core.Fail(core.UpstreamAccessDenied, ErrWebsiteSignIn)
	case reply.AccountMismatch:
		return unchanged, core.Fail(core.UpstreamAccessDenied, ErrWebsiteBindingMismatch)
	case reply.AccountUnverified:
		return unchanged, core.Fail(core.UpstreamAccessDenied, ErrWebsiteAccountUnverified)
	case reply.HTTP == 401 || reply.HTTP == 403 || reply.Code == "9":
		return unknown, core.Fail(core.UpstreamAccessDenied, ErrWebsiteSignIn)
	case reply.HTTP == 429 || reply.Code == "4":
		return unknown, core.Fail(core.UpstreamThrottled, nil)
	case reply.HTTP != 0:
		return unknown, core.Fail(core.UpstreamFailure, nil)
	case reply.Code != "1":
		return unknown, core.Fail(core.InvalidUpstreamResponse, nil)
	}
	return core.Change{Effect: core.Applied, Before: core.TargetPresent}, ctx.Err()
}

const lanZouRecycle = `async ({file, account}) => {
	if (location.origin !== "` + websiteOrigin + `" || location.pathname !== "/mydisk.php")
		return '{"sign_in":true}';
	` + lanZouManager + lanZouRoute + lanZouJSON + `
	if (!/^[1-9][0-9]{0,18}$/.test(file)) return "{}";
	const frame = manager();
	const observed = frame && observedRoute(frame);
	if (!observed) return '{"account_unverified":true}';
	if (observed.searchParams.get("uid") !== account) return '{"account_mismatch":true}';
	try {
		const res = await frame.fetch("/doupload.php", {
			method:"POST", body:new URLSearchParams({task:"6", file_id:file}),
			credentials:"same-origin", redirect:"error",
			headers:{"Accept":"application/json","X-Requested-With":"XMLHttpRequest"},
			signal:AbortSignal.timeout(6500)
		});
		if (!res.ok) return JSON.stringify({http:res.status});
		const {data} = await readJSON(res, 16384);
		const code = String(data?.zt ?? "");
		return /^\d{1,3}$/.test(code) ? JSON.stringify({code}) : "{}";
	} catch { return "{}"; }
}`

var _ core.DispositionRemover = (*Driver)(nil)
