# Leonix samples

Cross-product samples for the Leonix libraries. Each sample uses the released packages where they exist, and the
pinned source of unpublished libraries.

| Sample | Shows |
|---|---|
| [`OrderFlow.Sample`](src/OrderFlow.Sample) | An order service writes an order and its outgoing webhook in one transaction (DbRelay). The signed webhook (HookShield) goes to a fulfillment receiver, which claims `webhook-id` with OnceGuard, writes the fulfillment and enqueues the next webhook in the same transaction. The next signed webhook goes to a notification receiver, also protected by OnceGuard. A replayed webhook returns 204 and writes nothing. |

## OrderFlow.Sample

Requires .NET 10 and PostgreSQL.

```bash
# PostgreSQL 17 in Docker, for example
docker run --rm -d --name orderflow-pg -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=orderflow_sample -p 5432:5432 postgres:17

export ConnectionStrings__OrderFlow="Host=localhost;Port=5432;Username=postgres;Password=postgres;Database=orderflow_sample"
dotnet run --project src/OrderFlow.Sample -c Release
```

In another terminal:

```bash
# Place an order. The response has the order ID and the ID of the first webhook.
curl -s -X POST http://127.0.0.1:5071/orders -H 'Content-Type: application/json' -d '{"customer":"Ada","total":42.50}'

# Read the state. fulfillments and notifications become 1 when both webhooks are handled.
curl -s http://127.0.0.1:5071/orders/<orderId>

# Replay the first webhook with the same webhook-id and payload. OnceGuard sees a duplicate: status 204, counts stay 1.
curl -s -X POST http://127.0.0.1:5071/orders/<orderId>/replay-webhook

# Outbox message counts.
curl -s http://127.0.0.1:5071/outbox/stats
```

The outbox dispatcher polls every 250 ms by default here, so both webhooks are usually handled within a second.

### What the code shows

| File | Part |
|---|---|
| `src/OrderFlow.Sample/Program.cs`, `POST /orders` | Business row and outbox row in one caller-owned transaction. The destination is the receiver URL. |
| `src/OrderFlow.Sample/Program.cs`, `/hooks/orders` | `MapHookShieldOnceGuardWebhook`: verifies the signature, claims `webhook-id` with OnceGuard, writes the fulfillment and enqueues `orders.fulfilled` in the same transaction. |
| `src/OrderFlow.Sample/Program.cs`, `/hooks/fulfilled` | A second OnceGuard-protected receiver that records a notification. |
| `src/OrderFlow.Sample/Program.cs`, `replay-webhook` | Signs the same ID and payload again to show replay protection. |
| `src/OrderFlow.Sample/appsettings.json` | Port, receiver base URL and a sample-only webhook secret. |

The sample keeps all tables in one PostgreSQL schema (`orderflow`) so that one database is enough. In a real system,
each service has its own database. Its OnceGuard table and business tables live in that database, and the webhook
crosses the network.

### Dependencies

`DbRelay` 0.4.1 comes from nuget.org. `Leonix.OnceGuard*` and `Leonix.HookShield*` have no NuGet release yet, so
`external/hookshield` is a git submodule, and it carries `external/onceguard`. After the first releases, the project
references in `src/OrderFlow.Sample/OrderFlow.Sample.csproj` become `PackageReference` entries.

### CI

`.github/workflows/ci.yml` restores, checks formatting, builds, then starts the sample against PostgreSQL 17. It posts
an order, waits for both receivers, checks that the counts are 1, replays the first webhook, and checks that the
counts stay 1.

Part of [Leonix](https://github.com/leonix-dev). MIT licensed.
