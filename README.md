# EventStore Playground

A hands-on CQRS and event sourcing playground in .NET 10, built around a shopping cart.
Events are stored in [KurrentDB](https://www.kurrent.io/) (formerly EventStoreDB), read models
go in PostgreSQL, and the containers run with `wslc`, the WSL container CLI.

Each lesson is a single runnable C# file: an annotated walkthrough you run, read, change and run again.

## Prerequisites

Runs on x64 and ARM64 Windows.

- .NET 10 SDK: `winget install Microsoft.DotNet.SDK.10`
- WSL 3.x with `wslc`: check with `wslc version`
- PowerShell 7 (`winget install Microsoft.PowerShell`) is recommended for the `infra/` scripts.
  Windows PowerShell 5.1 works too, but blocks scripts by default; run them with
  `powershell -ExecutionPolicy Bypass -File infra/up.ps1` (this affects that one run only).

## Quick start

```powershell
./infra/up.ps1                  # KurrentDB + PostgreSQL (add -WithAdminer for a DB UI)
dotnet test                     # domain rules and serialization, no infrastructure needed
dotnet run lessons/01-in-memory-event-store.cs   # ...then 02, 03, and so on, in order
./infra/down.ps1                # stop (data kept);  -Purge to wipe everything
```

| Service    | Address                 | Notes                                        |
|------------|-------------------------|----------------------------------------------|
| KurrentDB  | http://localhost:2113   | Web UI for browsing streams. Insecure dev mode, no login |
| PostgreSQL | localhost:5432          | `cart` / `cart`, database `cart_read`        |
| Adminer    | http://localhost:8080   | Only with `-WithAdminer`. Log in with System `PostgreSQL`, Server `postgres`, Username `cart`, Password `cart`, Database `cart_read` |

## Browsing streams in the web UI

The UI that opens at http://localhost:2113 has no stream view of its own: its **Navigator** page
only links to Kurrent Navigator, a separate desktop app. In the browser, streams are in the
legacy admin UI:

1. Open http://localhost:2113 and click **Legacy UI** in the left menu, or go straight to
   http://localhost:2113/web/index.html#/streams.
2. **Stream Browser** lists recently created and recently changed streams. Click one to open it.
3. To open a specific stream, type its name in the box at the top right (it starts as `$all`)
   and press Enter.

Any stream can also be opened directly: `http://localhost:2113/web/index.html#/streams/<stream>`.
Most lessons print these links for the streams they write.

| Stream | What's in it |
|--------|--------------|
| `cart-<id>` | One cart's events |
| `$ce-cart` | Every cart's events (the stream the projections read) |
| `order-<id>` | One order's checkout steps (lesson 07) |
| `$ce-order` | Every order's events |
| `$et-<EventType>` | Every event of one type, e.g. `$et-ItemAdded` |

Click an event to see its JSON data and metadata, for example the correlation ID from lesson 02.

## Lessons

| # | File | What it shows |
|---|------|---------------|
| 01 | `lessons/01-in-memory-event-store.cs` | Event sourcing with no database: streams, fold, decide, optimistic concurrency |
| 02 | `lessons/02-append-and-read-kurrentdb.cs` | The raw KurrentDB client: append, read, expected revision, metadata, `$ce-cart` |
| 03 | `lessons/03-cart-aggregate-and-concurrency.cs` | The write side end to end: command handler, rejections, conflicts and retries |
| 04 | `lessons/04-projections-to-postgres.cs` | The read side: projections subscribe to `$ce-cart` and keep PostgreSQL tables current; checkpoints and resuming |
| 05 | `lessons/05-rebuilding-read-models.cs` | Eventual consistency and read-your-writes, duplicate delivery, rebuilding from events, a new projection over old history |
| 06 | `lessons/06-event-versioning.cs` | Tolerant reading and upcasting: renamed, reshaped and unknown events in one stream |
| 07 | `lessons/07-checkout-process-manager.cs` | A checkout process manager: stock, payment, compensation, crash recovery, idempotency |
| 08 | `lessons/08-idempotent-commands.cs` | Idempotent commands: command IDs, deterministic event IDs, KurrentDB's duplicate detection, concurrent retries |
| 09 | `lessons/09-resilient-subscriptions.cs` | Resilient subscriptions: retry with backoff, parking poison events and replaying them, surviving a KurrentDB restart, out-of-order and missing events |
| 10 | `lessons/10-slos-and-observability.cs` | SLOs and observability: metrics with `System.Diagnostics.Metrics`, SLIs, error budgets and burn rate under normal load and a bad day |
| 11 | `lessons/11-snapshots.cs` | Snapshots for long streams: a 5,000-event cart, snapshot streams with `$maxCount = 1`, schema versions, when not to bother |
| 12 | `lessons/12-subscribe-to-all.cs` | Subscribing to `$all` with server-side stream and event-type filters, checkpoints, and how it compares with `$ce-cart` |
| 13 | `lessons/13-persistent-subscriptions.cs` | Persistent subscriptions: competing consumers, round robin vs pinned, retry and parking, redelivery after a crash |
| 14 | `lessons/14-minimal-api.cs` | A minimal API over everything: ETags, If-Match, Idempotency-Key, read-your-writes; `-- --serve` keeps it running |

Lessons 04–07 use data written by earlier lessons, so run them in order the first time.

## Layout

```
infra/                                  wslc scripts (wslc has no compose support yet)
src/ShoppingCart.Domain/                events, commands, Cart state, CartDecider (pure, no I/O)
  Ordering/                             order events and the CheckoutProcess state machine
src/ShoppingCart.Infrastructure/        KurrentDB event store, serializer + upcasters, command handler,
                                        RetryPolicy, DeterministicId (UUID v5), Telemetry (meters),
                                        CartSnapshotStore
  Projections/                          ProjectionRunner, checkpoints, parked events, cart_summary and product_activity
  Ordering/                             order streams and the CheckoutProcessManager
  Demo/                                 product catalog and a shopping-session simulator
tests/ShoppingCart.Domain.Tests/        Given/When/Then specs for the cart and the checkout process
tests/ShoppingCart.Infrastructure.Tests/  serializer round-trips, upcasting, IDs, retry policy, snapshots
lessons/                                runnable single-file walkthroughs
```

## Read models (PostgreSQL)

| Table | Built by | Contents |
|-------|----------|----------|
| `cart_summary`, `cart_line` | `CartSummaryProjection` | One row per cart with totals and status, plus its lines. `version` = stream revision reflected |
| `product_activity` | `ProductActivityProjection` | Per-product adds, removes, units bought and abandoned, gross revenue |
| `discount_usage` | `DiscountUsageProjection` (in lesson 05) | Per-code applications, conversions, revenue |
| `subscription_checkpoint` | `ProjectionRunner`, `CheckoutProcessManager` | How far each subscriber has read in `$ce-cart` |
| `parked_event` | `ProjectionRunner` | Events a projection couldn't handle, with the error, waiting to be replayed (lesson 09) |
| `event_type_count` | `EventTypeCountsProjection` (in lesson 09) | Events seen per type |

Tables ending in `_open_line` or `_cart` are private working state of the projection that owns them.

## The domain

**Commands:** `OpenCart`, `AddItem`, `ChangeQuantity`, `RemoveItem`, `ApplyDiscount`, `Checkout`, `AbandonCart`

**Events:** `CartOpened`, `ItemAdded`, `ItemQuantityChanged`, `ItemRemoved`, `DiscountApplied`, `CartCheckedOut`, `CartAbandoned`

**Rules:**
- A cart must be opened before anything else.
- At most 10 of one product, and at most 20 different products.
- Adding a product that's already in the cart increases its quantity.
- One discount per cart, more than 0% and at most 50%.
- An empty cart can't be checked out.
- Once checked out or abandoned, a cart can't change.

The rules live in `CartDecider` as two pure functions: `Decide(command, state) → events` and
`Evolve(state, event) → state`. Each cart is a KurrentDB stream named `cart-<id>`, so the
`$by_category` projection gathers every cart's events into `$ce-cart`.

**Checkout** (lesson 07) continues in a separate `order-<id>` stream, where the order ID is the cart ID:

```
OrderPlaced ─▶ ReserveStock ─┬─ StockReserved ─▶ TakePayment ─┬─ PaymentTaken ─▶ OrderConfirmed
                             │                                └─ PaymentFailed ─▶ StockReleased ─▶ OrderCancelled
                             └─ StockReservationFailed ─▶ OrderCancelled
```

## Notes

- **Idempotency:** pass a command ID to `CartCommandHandler.HandleAsync`. It goes into each event's
  metadata and the event IDs are derived from it, so a retried command is detected and not applied twice.
- **Snapshots:** off by default. Set `CartCommandHandler.Snapshots` (and `SnapshotEvery`) to load
  from the latest snapshot in `cartsnapshot-<id>`. That category is not `cart`, so snapshots never
  reach `$ce-cart` or the projections.
- **Lesson 14's API** listens on `http://localhost:5080`.
- **Metrics:** the `ShoppingCart` meter (`Telemetry.cs`) records command duration, projection lag,
  retries, parked events and subscription restarts. Lesson 10 reads them with a `MeterListener`; in
  a real service, add `.AddMeter("ShoppingCart")` to your OpenTelemetry setup.
- **Postgres host:** connection strings use `127.0.0.1`, not `localhost`. wslc publishes ports on
  IPv4 only, and Npgsql tries IPv6 `::1` first, which adds about 2 s to every new connection.
- **x64 and ARM64:** `infra/_common.ps1` reads the machine's native architecture from the registry
  (not `$env:PROCESSOR_ARCHITECTURE`, which is wrong for an emulated shell). It picks KurrentDB
  `26.2.3` for that architecture from Kurrent's Docker Hub repository:
  - x64: `kurrentplatform/kurrentdb:26.2.3-x64-10.0-noble`
  - ARM64: `kurrentplatform/kurrentdb:26.2.3-experimental-arm64-10.0-noble` (Kurrent labels its ARM64 builds experimental)

  wslc can't emulate another architecture, so the wrong image fails with `exec format error`.
  Set `KURRENTDB_IMAGE` to override the choice. PostgreSQL and Adminer are multi-architecture
  images, and all the .NET code is architecture-neutral (AnyCPU).
- **Containers gone?** If WSL shuts down, the containers can disappear while the data volumes
  remain. Run `./infra/up.ps1` again: it recreates the containers on the same data.
- **Upgrading KurrentDB:** change `$KurrentVersion` in `infra/_common.ps1` and run `./infra/up.ps1`.
  A container created from a different image is replaced; the data volumes are kept. Going back
  to an older version on the same data isn't supported: use `./infra/down.ps1 -Purge` first.
- **Licence:** none needed. From 26.2, a single node with no licence key gets Kurrent's free
  Community licence: at startup it checks in with Kurrent's licensing service (Keygen), so the
  machine needs internet access. `wslc logs cart-kurrentdb` lists the features it was granted.
  Multi-node clusters need an Enterprise key.
- **Why not notebooks?** Microsoft deprecated Polyglot Notebooks and .NET Interactive in 2026.
  .NET 10 file-based apps (`dotnet run file.cs`, with `#:package` and `#:project` directives)
  are the closest replacement.
