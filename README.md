# asbe

An in-memory Azure Service Bus emulator for local development. It speaks AMQP 1.0 on port 5672 like
Microsoft's emulator, but needs no SQL Server sidecar and takes its topology from configuration
rather than a mounted `Config.json`.

It also serves a read-only Atom-XML management plane on port 5300, which is useful for asserting that
the topology a consumer actually got is the one it expected.

## Consuming the published image

The image is published to Codat's integration registry by `azure-pipelines.yaml` on every merge to
`main`:

```
codatintgregistry.azurecr.io/asbe:<version>   # immutable, e.g. 2026.8.11.1
codatintgregistry.azurecr.io/asbe:latest      # moving
```

```bash
az acr login --name codatintgregistry
docker pull codatintgregistry.azurecr.io/asbe:latest
```

**Pin an explicit version in your AppHost rather than tracking `latest`.** Two reasons: the emulator's
behaviour is load-bearing for an entire local stack, so an upgrade deserves to be a reviewable change;
and Docker caches `latest` while Aspire's default `Missing` pull policy never re-pulls it, so a
consumer on `latest` can silently sit on a stale emulator. If you do track `latest`, set
`ImagePullPolicy.Always`.

## Running it directly

```bash
docker run --rm -p 5672:5672 -p 5300:5300 codatintgregistry.azurecr.io/asbe:latest
```

Clients connect with an emulator-form connection string:

```
Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

Topology comes from the `Asbe` configuration section — `appsettings.json`, or env vars such as
`Asbe__Queues__0__Name`. See `src/asbe/AsbeOptions.cs`. Note the topology is built **once at boot**:
there is no runtime `CreateEntity`, so restart the container after changing it.

## Using it from an Aspire AppHost

`src/Aspire.Hosting.Asbe/` is a hosting integration exposing `builder.AddAsbe("sb")` plus
`AddQueue`/`AddTopic`/`AddSubscription`. It is not yet published as a NuGet package — reference the
project directly, or swap the image underneath an existing `AzureServiceBusResource` if you need to
keep that type for compatibility with other hosting packages. See [docs/ASPIRE.md](docs/ASPIRE.md).

## Building and testing locally

Uses [Task](https://taskfile.dev):

```bash
task build         # build the solution
task test          # run the test suite
task image:build   # build asbe:latest into the local Docker daemon
task sample        # run the sample Aspire AppHost
```

The test suite is parameterised over two transports, `Local` and `Azure`, so the same assertions run
against this emulator and against a real Service Bus namespace — that parity is the point of the
project. The `Azure` cases skip themselves unless `tests/asbe.Tests/appsettings.test.json` supplies a
connection string; `task sb:up` provisions a namespace and prints one.

## Known divergences from Azure Service Bus

- **Queues are auto-created on AMQP attach.** Real Service Bus and Microsoft's emulator return
  `MessagingEntityNotFound` for an entity that was never declared. Here a typo'd entity name yields a
  silent no-op instead of an error.
- **`AcceptNextSessionAsync` on an empty session-enabled queue** reports
  `MessagingEntityNotFound: No unlocked session with pending messages` where real Service Bus times
  out. Harmless, but it shows up as recurring noise in session consumers' logs.
- **No TLS** — plain AMQP on 5672 only.
- **No `$Transfer`/`$DeadLetterQueue` transfer semantics**, and no SQL-filter arithmetic.
- **A subscription's dead-letter queue has no `$management` link**, so peek and lock renewal against
  one fail. Queue dead-letter queues are fine.

Entity names *are* resolved case-insensitively, matching Azure Service Bus — see
`src/asbe/Server/Queue/EntityNames.cs` for the evidence behind that and why it matters.

## Ownership

Athena (Platform) — `#team-tech-athena`.
