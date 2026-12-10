# EventStore Playground

A hands-on CQRS and event sourcing playground in .NET 10, built around a shopping cart.
Events are stored in [KurrentDB](https://www.kurrent.io/) (formerly EventStoreDB), read models
go in PostgreSQL, and the containers run with `wslc`, the WSL container CLI.

Each lesson is a single runnable C# file: an annotated walkthrough you run, read, change and run again.

## Prerequisites

- .NET 10 SDK: `winget install Microsoft.DotNet.SDK.10`
- WSL 3.x with `wslc`: check with `wslc version`

## Quick start

```powershell
./infra/up.ps1                  # KurrentDB + PostgreSQL (add -WithAdminer for a DB UI)
dotnet test                     # domain rules, no infrastructure needed
dotnet run lessons/01-in-memory-event-store.cs
dotnet run lessons/02-append-and-read-kurrentdb.cs
dotnet run lessons/03-cart-aggregate-and-concurrency.cs
./infra/down.ps1                # stop (data kept);  -Purge to wipe everything
```

| Service    | Address                 | Notes                                        |
|------------|-------------------------|----------------------------------------------|
| KurrentDB  | http://localhost:2113   | Web UI for browsing streams. Insecure dev mode, no login |
| PostgreSQL | localhost:5432          | `cart` / `cart`, database `cart_read`        |
| Adminer    | http://localhost:8080   | Only with `-WithAdminer`; server name `postgres` |

## Lessons

| # | File | What it shows |
|---|------|---------------|
| 01 | `lessons/01-in-memory-event-store.cs` | Event sourcing with no database: streams, fold, decide, optimistic concurrency |
| 02 | `lessons/02-append-and-read-kurrentdb.cs` | The raw KurrentDB client: append, read, expected revision, metadata, `$ce-cart` |
| 03 | `lessons/03-cart-aggregate-and-concurrency.cs` | The write side end to end: command handler, rejections, conflicts and retries |
| 04 | *planned* | Projections: subscribe to `$ce-cart`, build read models in PostgreSQL |
| 05 | *planned* | Rebuilding read models from scratch; eventual consistency |
| 06 | *planned* | Event versioning and upcasting |
| 07 | *planned* | Checkout process manager: reserve stock, take payment, compensate |

## Layout

```
infra/                          wslc scripts (wslc has no compose support yet)
src/ShoppingCart.Domain/        events, commands, Cart state, CartDecider (pure, no I/O)
src/ShoppingCart.Infrastructure/  KurrentDB event store, serializer, command handler
tests/ShoppingCart.Domain.Tests/  Given(events) / When(command) / Then(events) specs
lessons/                        runnable single-file walkthroughs
```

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

## Notes

- **ARM64:** the official `docker.kurrent.io` image has no confirmed ARM64 build, so on ARM64
  Windows `infra/_common.ps1` uses Kurrent's experimental ARM64 tag from Docker Hub.
- **Why not notebooks?** Microsoft deprecated Polyglot Notebooks and .NET Interactive in 2026.
  .NET 10 file-based apps (`dotnet run file.cs`, with `#:package` and `#:project` directives)
  are the closest replacement.
