# Embed Mountweave in a Go host

Core serves mounted storage through an API. The host supplies authentication,
authorization, connection settings and shutdown policy. Start with a private
local directory, then use the same file operations with other Drivers.

## Install the library

Use Go 1.24 or newer for the root module. From your application directory,
initialize a module if needed, then resolve a published version.

```sh
go mod init example.com/mountweave-host
go get github.com/nostalume/mountweave@latest
go list -m github.com/nostalume/mountweave
```

For a maintained application, review the selected version and record it in
`go.mod`. Drivers and adapters with a nested `go.mod` have their own versions
and minimum Go releases. The Local Driver ships in the root module. [Module tags](https://github.com/nostalume/mountweave/tags) · [Core API](https://pkg.go.dev/github.com/nostalume/mountweave)

## Mount and read a local directory

Create a directory named `data` with a text file named `hello.txt`. Save this
program as `main.go` in the application module, then run `go run .`.
The example authorizes one local principal to read that one file.

```go
package main

import (
    "context"
    "errors"
    "fmt"
    "io"
    "log"
    "os"
    "time"

    core "github.com/nostalume/mountweave"
    "github.com/nostalume/mountweave/drivers/local"
)

func main() {
    if err := readFile(); err != nil {
        log.Fatal(err)
    }
}

func readFile() (err error) {
    file := core.Path("/files/hello.txt")
    const reader core.Principal = "local-reader"
    files, err := core.New(core.Options{
        Authorize: func(_ context.Context, p core.Principal, action core.Action, address core.Address) error {
            if p == reader && action == core.ReadAction && address == file {
                return nil
            }
            return fmt.Errorf("read access to %s is required", file.Value())
        },
    })
    if err != nil {
        return err
    }
    defer func() {
        ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        defer cancel()
        err = errors.Join(err, files.Close(ctx))
    }()

    source, err := local.New("data")
    if err != nil {
        return err
    }
    if _, err := files.Install("/files", source); err != nil {
        return errors.Join(err, source.Close())
    }

    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    content, err := files.Open(ctx, reader, file, core.OpenOptions{})
    if err != nil {
        return err
    }
    _, readErr := io.Copy(os.Stdout, content.Body)
    return errors.Join(readErr, content.Body.Close())
}
```

`Install` hands the Driver to Core on success. A caller closes a rejected
Driver. `Open` with zero options returns a sequential body. Its caller reads
and closes it. Close Core when the host shuts down. An application serving users
supplies their authenticated principals and a policy for each operation.
[File service specification](specification.md) · [Driver capabilities](drivers.md)

## Consume a local candidate

To run the example against current source, put the application and the Core
checkout beside one another. From their parent directory, use a workspace
with both module directories as in the [contribution guide](../CONTRIBUTING.md#work-on-core-and-cli-together).

To verify a specific candidate version, start outside any workspace with
`GOWORK=off` and an empty Go module cache. Use the maintainer's candidate
module proxy and version. Compare the resolved versions and checksums to the
release receipt. A local workspace run tests the checked-out source. An
independent consumer run exercises module resolution from the packaged revision.
[Module release guide](releases.md)
