# Driver development

Use this guide for a storage source. For a server that exposes mounted files,
see [Export development](protocol-development.md).
Pick a source from the [capability table](drivers.md) to find its typed options,
native behavior and tests. A source should work when embedded in any Go host.

## Add a source

1. Identify the native root, names, listing stop condition and original-byte
   path. Choose the closest existing Driver for those contracts.
2. Add a package under [drivers](../drivers/). Use typed options for the native
   endpoint, root and transport. Put dependencies in the owning module. A new
   module is appropriate when independent versioning or optional dependencies
   let consumers keep a smaller dependency set. The [Local Driver](../drivers/local/)
   shows a package in the root module.
3. Mount the source with Core and test only the native behavior it promises.
   Add a README with constructor inputs, permissions, limits and supported file
   actions. Record the capability in the [Driver matrix](drivers.md).
4. If the source ships in the CLI, add its connection contract and version
   there after the Core module is available to resolve. Keep prompt flow,
   local credential persistence and browser process ownership in the CLI.
   [CLI contribution guide](https://github.com/nostalume/mountweave-cli/blob/main/CONTRIBUTING.md)

## Follow one file through the Driver

1. **Construct and bind.** Accept the settings needed by the upstream service.
   Identify the authorized account or endpoint and one root. Explain whether
   a constructor resolves a path to an ID or accepts a native path or object
   prefix. Reject an invalid or mismatched root. Preserve the caller's ability
   to clean up a partially constructed Driver.
2. **Locate and list.** Implement the [Driver interface](../types.go) using
   rooted addresses. Keep native IDs and pagination inside the Driver. Support
   a lazy [iterator](../list.go) with the provider's termination rule and a
   cancellable `Next`. Path lookup must account for later pages if they can
   change the result, including duplicate names. Let Core own its public cursor.
3. **Open the body.** Bind the download to the selected file. Record the length
   and actual range from the native response where known. Keep the service's
   control credentials with authorized recipients. Treat a signed media URL as
   a separate receiver with its own rules. Keep sensitive URLs and credentials
   out of public errors.
4. **Add guarantees when proven.** A read-only Driver needs `Stat`, `Enumerate`,
   `Open` and `Close`. Use an existing optional interface for native creation,
   conditional publication or bound access. A preflight check alone cannot
   prove an exclusive change at commit. Return the observed effect and keep
   failed cleanup with its owner.

[URL tree](../drivers/urltree/README.md) shows a static path source.
[Guangya Pan](../drivers/guangyapan/README.md) shows a directory by ID with paged
lookup and a separate download grant. [S3](../drivers/s3/README.md) shows literal
object keys and native conditions. [Quark](../drivers/quark/README.md) shows how
a host supplies an authenticated website session and owns profile management.

## Shared responsibilities

| Function | Shared code | Source-specific decisions |
| --- | --- | --- |
| Authorization and binding | The host owns saved authorization records and leases. The rotating credential source owns its checkpoint and writer lifetime. | Drivers identify the account, permitted roots and credential recipients. |
| Lookup and listing | [`childscan`](../drivers/internal/childscan/scan.go) handles exact-name lookup, path traversal, repeated markers and cancellable page calls. Core owns public cursors. | Drivers interpret native page tokens, end signals and item identity. |
| Reading and cleanup | [`httpcontent`](../drivers/internal/httpcontent/content.go) handles terminal download status, body and range verification, HTTP isolation, and retrying failed response closes. | Drivers confirm download grants and decide where credentials and redirects are allowed. |
| Write and publish | [`upload`](../drivers/internal/upload) owns input, staging, memory budgets, streaming multipart framing and shared input errors. [`onedrive`](../drivers/internal/onedrive/upload.go) handles confirmed ranges for compatible upload sessions. | Drivers interpret name conflicts, native completion receipts and compensation. |

Reuse a shared operation when its inputs, failure behavior and resource
lifetime apply to the source. Verify differences in its existing fixture.

## Change and verify a source

Use `core.ParseReadSelection` to decode the optional argument to `Stat`.
Then apply the source's version and condition rules. For a paged tree,
`childscan.Resolve` walks one validated path segment at a time and
`childscan.Find` checks native identity until the scan finishes. A final
page can contain entries and `io.EOF` together.

For a pagination change, begin in the source's iterator. Compare the native
cursor or offset, terminal response and malformed reply. Keep the public
`List` contract. Extend the existing fixture so a desired file or duplicate
name occurs on a later page and the old implementation would fail. Check
cancellation or cleanup when the change can affect it.

For example, Guangya Pan's closed fixture binds an account and root, follows
provider pages and checks the delivered body. From the repository root set
`GOWORK=off` as described in the [contribution guide](../CONTRIBUTING.md#verify-without-a-workspace), then run the tests.

```sh
go -C drivers/guangyapan test -mod=readonly -count=1 -v -run TestWebsiteMountBindingPaginationAndOrdinaryBody ./...
go -C drivers/guangyapan test -mod=readonly ./...
go -C drivers/guangyapan vet -mod=readonly ./...
```

Use loopback or controlled transports and synthetic credentials. Reuse fixtures
and keep one test per distinct guarantee. When editing a shared Core interface,
check the affected consumers too. Check rejected construction, cancellation
and release when your change acquires native resources. Verify an optional
mutation using the returned effect as well as the error.
See the [contribution rules](../CONTRIBUTING.md) and [release guide](releases.md).
