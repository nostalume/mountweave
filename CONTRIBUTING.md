# Contributing to Mountweave Core

Use this page to find the owner of a change, build a local checkout and prepare a
module candidate. Core itself requires Go 1.24 or newer. Use Go 1.27 or newer
for the full repository. Each optional module declares its own minimum.

| I want to | Start here |
| --- | --- |
| Embed Core in a Go application | [Go host guide](docs/go-host.md) |
| Change common behavior or resource ownership | [Architecture](docs/architecture.md) and [file service specification](docs/specification.md) |
| Add or change a storage source | [Driver development](docs/driver-development.md) and [native capabilities](docs/drivers.md) |
| Add or change an incoming protocol | [Export development](docs/protocol-development.md) and the owning adapter's package contract |
| Prepare and verify an independently consumable version | [Module release guide](docs/releases.md) |
| Change CLI configuration, credential storage or command behavior | [CLI contribution guide](https://github.com/nostalume/mountweave-cli/blob/main/CONTRIBUTING.md) |

## Work on Core and CLI together

Put the Core and CLI checkouts in sibling directories named `core` and `cli`.
From their parent directory, create a local Go workspace and add the optional
Core modules. These commands work in a shell or PowerShell once Go is on PATH.
Reuse an existing workspace by running the `go work use` command in its directory.

```sh
go work init ./core ./cli
go work use -r ./core
go -C ./core env GOWORK
go -C ./cli env GOWORK
go -C ./core test -mod=readonly ./...
go -C ./cli test -mod=readonly -tags=arrow_json_stdlib ./...
```

The two `env` commands should report the same workspace file. If a shell sets
`GOWORK=off`, clear it first. Use `unset GOWORK` in a POSIX shell or
`Remove-Item Env:GOWORK` in PowerShell. Keep the workspace files local. The
root test command covers packages in the root module. Run the tests in each
changed nested module separately. If Go requests an unpublished dependency,
use the candidate proxy supplied by its maintainer or work from a published
baseline whose requirements are available.

## Verify without a workspace

Set `GOWORK=off` in the test process to check the module manifests on their own.
Run from the Core checkout root. Use `export GOWORK=off` in a POSIX shell or
`$env:GOWORK = 'off'` in PowerShell before running these commands.

```sh
go test -mod=readonly ./...
go vet -mod=readonly ./...
go -C drivers/guangyapan test -mod=readonly ./...
go -C protocols/sftp test -mod=readonly ./...
```

Use the affected module directories in place of these examples. For
concurrency, cancellation or resource ownership changes run `go test -race`
on a platform with a supported C toolchain. Check that any platform-specific
case you rely on ran by reading verbose or JSON output.

For the full test and vet sweep, use the tracked module loop in
[Core CI](.github/workflows/ci.yml). For changes to released dependencies,
also verify from a separate Go module. The verifier checks version selection
and Go ZIP checksums without the checkout's relative replacements. [Module release guide](docs/releases.md#prepare-a-candidate)

## Reuse the shipped fixtures

Use temporary storage, loopback services and synthetic credentials. Start
with an existing case through the public entry point. For each injected
failure, check the error, observed effect and resource cleanup. Use
`-count=1 -v` to see the case execute.

| Change | Fixture |
| --- | --- |
| Native root, later pages or authorized file bytes | [Guangya Pan source workflow](drivers/guangyapan/guangyapan_test.go) |
| Cross-protocol range, short-read or close behavior | [S3, WebDAV and JSON HTTP body contract](protocols/s3/body_contract_test.go) |
| SFTP file operations or cancellation | [Client wire workflows](protocols/sftp/server_test.go) and [SFTP source through the export](protocols/sftp/source_test.go) |
| Browser profile recovery or native process cleanup | The isolated browser fixtures in the [CLI contribution guide](https://github.com/nostalume/mountweave-cli/blob/main/CONTRIBUTING.md) |

## Prepare a contribution

- Keep optional dependencies in the modules that use them.
- Use English for code, comments, schemas and public documentation.
- Update the contract at its owner. Change a Driver reference for native options
  or capabilities, the common specification for shared behavior, and
  [OpenAPI](api/openapi.json) for JSON HTTP wire changes.
- Document API compatibility and test settings that affect the result. Keep
  credentials, private notes and generated caches out of the contribution.

Submit material you can contribute under the project's MIT license. Keep required
attribution and license text with adapted material. When distributing a build,
include the license and notices for its dependencies. [Project license](LICENSE)
