# Export development

An export accepts requests from protocol clients and serves the host's existing
Core. It maps protocol identities, names, requests and replies. Core admits and
executes file operations under the host's authorization policy. The same export
can serve different Drivers mounted in Core.

The CLI's configuration and listener lifecycle have their own
[contribution guide](https://github.com/nostalume/mountweave-cli/blob/main/CONTRIBUTING.md).
For an outgoing storage client, see [Driver development](driver-development.md).

## Choose a reference adapter

| Export | Boundary | Existing fixture |
| --- | --- | --- |
| [WebDAV](../protocols/webdav/handler.go) | An HTTP handler with a tree root, an export prefix and a host authentication function | [Basic file workflow](../protocols/webdav/handler_test.go) |
| [JSON HTTP](../protocols/httpapi/doc.go) | An HTTP handler with a bearer verifier and a versioned [wire schema](../api/openapi.json) | [File delivery and publication](../protocols/httpapi/workflow_test.go) |
| [S3](../protocols/s3/server.go) | An HTTP handler with SigV4 identity verification and bucket and key mapping | [AWS client workflow](../protocols/s3/server_test.go) |
| [FTP](../protocols/ftp/doc.go) | A control connection that receives a host authentication policy and manages bounded data transfers | [Transfer and abort](../protocols/ftp/server_test.go) |
| [SFTP](../protocols/sftp/doc.go) | An SSH subsystem handler that takes an authenticated principal and the channel supplied by the host | [File and directory workflow](../protocols/sftp/server_test.go) |

## Add or extend an export

1. Define a wire profile and a constructor for the protocol-specific options.
   Place the adapter under [protocols](../protocols/). An adapter that adds
   optional dependencies can live in its own Go module, as S3 and SFTP do.
2. Bind each request to an authenticated principal and an admitted Core
   address. Apply the configured export root or bucket mapping. Validate
   wire selectors and request budgets before file admission. Core still
   authorizes the actual action and address. [File service specification](specification.md#names-identity-and-authority)
3. Use Core operations for file semantics. Project optional guarantees,
   ranges, cursor lifetimes and mutation effects into protocol replies.
   Preserve the difference between authorization refused, operation
   unsupported and an operation with partial or uncertain effects.
4. Define ownership for connections, cursors, readers and in-flight work.
   Close resources under their owning request or session. After committing a
   response, preserve the protocol's termination behavior on failure.
   Report original causes to the host through the adapter's failure hook
   where available. Keep replies free of secrets and native addresses.
5. Verify a regular request and the failure path with a local client. Document
   the boundary in the adapter's package contract. Update [OpenAPI](../api/openapi.json)
   if JSON HTTP wire behavior changed. For a CLI export, add its configuration
   and listener wiring in that repository.

## Run a focused fixture

Set `GOWORK=off` from the Core checkout root as described in the
[contribution guide](../CONTRIBUTING.md#verify-without-a-workspace). Run the
case closest to the change. For an SFTP request or lifetime change, use the wire workflow.

```sh
go -C protocols/sftp test -mod=readonly -count=1 -v -run TestWireFileAndDirectoryWorkflow ./...
go -C protocols/sftp vet -mod=readonly ./...
```

For shared HTTP range or body behavior, use the existing S3 fixture that
also exercises WebDAV and JSON HTTP. It checks selected range bytes, short
reads, and close failure before and after response commitment.

```sh
go -C protocols/s3 test -mod=readonly -count=1 -v -run TestContentBodyContract ./...
```

Use ephemeral files and listeners and synthetic identities. In a cancellation
or partial-effect case, check the client result and resulting file state.
Check resource ownership after the failure. Run the affected module's full
suite before integration. [Module release guide](releases.md)
