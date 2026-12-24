// Order flow sample for the Leonix libraries. DbRelay writes and sends the outbox, HookShield signs and verifies the
// webhooks, and OnceGuard protects both webhook receivers from replay.
//
// Flow:
//   1. POST /orders writes the order and its outgoing orders.placed webhook in one transaction.
//   2. The DbRelay dispatcher sends the signed webhook to /hooks/orders. That receiver claims webhook-id with
//      OnceGuard, writes the fulfillment and enqueues the next webhook (orders.fulfilled) in the same transaction.
//   3. The dispatcher sends orders.fulfilled to /hooks/fulfilled, which records a notification, also once per webhook-id.
using System.Data.Common;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Dapper;
using DbRelay;
using DbRelay.PostgreSql;
using Leonix.HookShield;
using Leonix.HookShield.AspNetCore;
using Leonix.HookShield.DbRelay;
using Leonix.HookShield.OnceGuard;
using Leonix.OnceGuard;
using Leonix.OnceGuard.PostgreSql;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);

// The schema holds the business tables, the outbox table and the OnceGuard table. It is a constant, not user input.
const string Schema = "orderflow";
const string OrdersScope = "orderflow.orders";
const string FulfilledScope = "orderflow.fulfilled";

var connectionString = builder.Configuration.GetConnectionString("OrderFlow")
    ?? throw new InvalidOperationException("Set the connection string 'ConnectionStrings:OrderFlow'.");

var secret = builder.Configuration["Webhook:Secret"]
    ?? throw new InvalidOperationException("Set 'Webhook:Secret'.");
var baseUrl = (builder.Configuration["Webhook:BaseUrl"]
    ?? throw new InvalidOperationException("Set 'Webhook:BaseUrl'.")).TrimEnd('/');

// One data source for the business writes, DbRelay and OnceGuard. The DI container owns and disposes it.
var dataSource = NpgsqlDataSource.Create(connectionString);
var signer = new WebhookSigner(secret);
var verifier = new WebhookVerifier(secret);
var httpClient = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };

builder.Services.AddSingleton(dataSource);
builder.Services.AddSingleton(signer);
builder.Services.AddSingleton(verifier);
builder.Services.AddSingleton(httpClient);

// Each webhook receiver claims webhook-id with OnceGuard, inside the receiver's own transaction.
builder.Services.AddOnceGuard(guard =>
{
    guard.UsePostgreSql(dataSource, pg => pg.Schema = Schema);
    guard.Options.DefaultRetention = TimeSpan.FromDays(7);
});

// DbRelay stores the outgoing webhooks and its dispatcher sends them with HookShield's signer.
builder.Services.AddDbRelay(relay =>
{
    relay.UsePostgreSql(dataSource, pg => pg.Schema = Schema);
    relay.UseWebhookDelivery(signer, httpClient);
    relay.ConfigureDispatcher(d => d.PollingInterval = TimeSpan.FromMilliseconds(250));
    relay.ConfigureRetry(r => r.InitialDelay = TimeSpan.FromSeconds(1));
});

builder.Services.AddHealthChecks().AddDbRelay(configure: health => health.MaxOldestDueAge = TimeSpan.FromMinutes(5));

var app = builder.Build();

await app.Services.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync();
await app.Services.GetRequiredService<IOnceGuardSchemaManager>().EnsureCreatedAsync();

await using (var connection = await dataSource.OpenConnectionAsync())
{
    // Both receivers live in this database only to keep the sample to one database. In a real system each service
    // owns its own database, and its OnceGuard table and business tables live there too.
    await connection.ExecuteAsync(
        """
        CREATE TABLE IF NOT EXISTS orderflow.orders (
            id uuid PRIMARY KEY,
            customer text NOT NULL,
            total numeric(12, 2) NOT NULL,
            placed_payload text NOT NULL,
            placed_webhook_id uuid NOT NULL);
        CREATE TABLE IF NOT EXISTS orderflow.fulfillments (
            order_id uuid PRIMARY KEY,
            webhook_id text NOT NULL);
        CREATE TABLE IF NOT EXISTS orderflow.notifications (
            webhook_id text PRIMARY KEY,
            order_id uuid NOT NULL);
        """);
}

var outbox = app.Services.GetRequiredService<IOutbox>();
var guard = app.Services.GetRequiredService<IOnceGuard>();

// Step 1: the order service writes the order and the outgoing webhook in one transaction.
app.MapPost("/orders", async (CreateOrderRequest request, CancellationToken ct) =>
{
    var orderId = Guid.NewGuid();
    var payload = JsonSerializer.SerializeToUtf8Bytes(new OrderPlaced(orderId, request.Customer, request.Total));

    await using var connection = await dataSource.OpenConnectionAsync(ct);
    await using var transaction = await connection.BeginTransactionAsync(ct);

    // The payload is stored as raw bytes, so the receiver gets exactly this JSON text and these bytes are signed.
    var webhookId = await outbox.EnqueueRawAsync(
        connection,
        transaction,
        new RawOutboxMessage("orders.placed", payload, "application/json"),
        new EnqueueOptions { Destination = baseUrl + "/hooks/orders", CorrelationId = orderId.ToString("D") },
        ct);

    await connection.ExecuteAsync(
        "INSERT INTO orderflow.orders (id, customer, total, placed_payload, placed_webhook_id) VALUES (@Id, @Customer, @Total, @Payload, @WebhookId)",
        new
        {
            Id = orderId,
            request.Customer,
            request.Total,
            Payload = Encoding.UTF8.GetString(payload),
            WebhookId = webhookId,
        },
        transaction);

    // The order and the webhook commit together, or neither does.
    await transaction.CommitAsync(ct);
    return Results.Created($"/orders/{orderId}", new { orderId, webhookId });
});

// Step 2: the fulfillment receiver. Verification, the OnceGuard claim, the fulfillment row and the next outbox
// message all commit together. A duplicate delivery returns 204 and writes nothing.
app.MapHookShieldOnceGuardWebhook(
    "/hooks/orders",
    verifier,
    guard,
    dataSource,
    OrdersScope,
    async (webhook, connection, transaction, ct) =>
    {
        var order = JsonSerializer.Deserialize<OrderPlaced>(webhook.Payload)
            ?? throw new InvalidOperationException("The webhook payload is empty.");

        await connection.ExecuteAsync(
            "INSERT INTO orderflow.fulfillments (order_id, webhook_id) VALUES (@OrderId, @WebhookId)",
            new { order.OrderId, WebhookId = webhook.WebhookId },
            transaction);

        var payload = JsonSerializer.SerializeToUtf8Bytes(new OrderFulfilled(order.OrderId, webhook.WebhookId));
        await outbox.EnqueueRawAsync(
            connection,
            transaction,
            new RawOutboxMessage("orders.fulfilled", payload, "application/json"),
            new EnqueueOptions { Destination = baseUrl + "/hooks/fulfilled", CorrelationId = order.OrderId.ToString("D") },
            ct);
    });

// Step 3: the notification receiver. It records each orders.fulfilled webhook once.
app.MapHookShieldOnceGuardWebhook(
    "/hooks/fulfilled",
    verifier,
    guard,
    dataSource,
    FulfilledScope,
    async (webhook, connection, transaction, ct) =>
    {
        var fulfilled = JsonSerializer.Deserialize<OrderFulfilled>(webhook.Payload)
            ?? throw new InvalidOperationException("The webhook payload is empty.");

        await connection.ExecuteAsync(
            "INSERT INTO orderflow.notifications (webhook_id, order_id) VALUES (@WebhookId, @OrderId)",
            new { WebhookId = webhook.WebhookId, fulfilled.OrderId },
            transaction);
    });

// Reads the state of one order: the order, and how many fulfillment and notification rows exist for it.
app.MapGet("/orders/{id:guid}", async (Guid id, CancellationToken ct) =>
{
    await using var connection = await dataSource.OpenConnectionAsync(ct);
    var order = await connection.QuerySingleOrDefaultAsync<OrderRow>(
        "SELECT id AS \"Id\", customer AS \"Customer\", total AS \"Total\" FROM orderflow.orders WHERE id = @Id",
        new { Id = id });
    if (order is null)
    {
        return Results.NotFound();
    }

    var fulfillments = await connection.ExecuteScalarAsync<long>(
        "SELECT count(*) FROM orderflow.fulfillments WHERE order_id = @Id", new { Id = id });
    var notifications = await connection.ExecuteScalarAsync<long>(
        "SELECT count(*) FROM orderflow.notifications WHERE order_id = @Id", new { Id = id });
    return Results.Ok(new { order.Id, order.Customer, order.Total, fulfillments, notifications });
});

// Replays the first webhook with the same webhook-id and the same payload. The receiver answers 204 and writes
// nothing, so the counts stay at one. A different payload with the same webhook-id would answer 409.
app.MapPost("/orders/{id:guid}/replay-webhook", async (Guid id, CancellationToken ct) =>
{
    await using var connection = await dataSource.OpenConnectionAsync(ct);
    var placed = await connection.QuerySingleOrDefaultAsync<PlacedRow>(
        "SELECT placed_payload AS \"PlacedPayload\", placed_webhook_id AS \"PlacedWebhookId\" FROM orderflow.orders WHERE id = @Id",
        new { Id = id });
    if (placed is null)
    {
        return Results.NotFound();
    }

    var headers = signer.Sign(placed.PlacedWebhookId.ToString("D"), placed.PlacedPayload, DateTimeOffset.UtcNow);
    using var request = new HttpRequestMessage(HttpMethod.Post, baseUrl + "/hooks/orders")
    {
        Content = new StringContent(placed.PlacedPayload, Encoding.UTF8, "application/json"),
    };
    request.Headers.TryAddWithoutValidation(SignedWebhookHeaders.IdHeader, headers.WebhookId);
    request.Headers.TryAddWithoutValidation(SignedWebhookHeaders.TimestampHeader, headers.Timestamp.ToString(CultureInfo.InvariantCulture));
    request.Headers.TryAddWithoutValidation(SignedWebhookHeaders.SignatureHeader, headers.Signature);

    using var response = await httpClient.SendAsync(request, ct);
    return Results.Ok(new { replayStatus = (int)response.StatusCode });
});

app.MapGet("/outbox/stats", (IOutboxAdmin admin, CancellationToken ct) => admin.GetStatisticsAsync(ct));
app.MapHealthChecks("/health");

app.Run();

internal sealed record CreateOrderRequest(string Customer, decimal Total);

internal sealed record OrderPlaced(Guid OrderId, string Customer, decimal Total);

internal sealed record OrderFulfilled(Guid OrderId, string OrderWebhookId);

internal sealed record OrderRow(Guid Id, string Customer, decimal Total);

internal sealed record PlacedRow(string PlacedPayload, Guid PlacedWebhookId);
