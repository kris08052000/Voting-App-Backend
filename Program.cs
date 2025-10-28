using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text;

var builder = WebApplication.CreateBuilder(args);
var app = builder.Build();
app.UseWebSockets();

var webSocket = new ConcurrentBag<WebSocket>();
var pollResults = new ConcurrentDictionary<string, int>();
pollResults["option A"] = 0;
pollResults["option B"] = 0;
pollResults["option C"] = 0;

app.Map("/ws", async context =>
{
    if (context.WebSockets.IsWebSocketRequest)
    {
        var webSockets = await context.WebSockets.AcceptWebSocketAsync();
        webSocket.Add(webSockets);

        await BroadcastResults();

        await ReceiveMessages(webSockets);
    }
    else
    {
        context.Response.StatusCode = StatusCodes.Status400BadRequest;
    }
});

app.MapPost("poll/vote", async (string option) =>
{
    pollResults.AddOrUpdate(option, 1, (key, oldvalue) => oldvalue + 1);
    await BroadcastResults();
    return Results.StatusCode(200);
});

async Task BroadcastResults()
{
    var data = Encoding.UTF8.GetBytes(System.Text.Json.JsonSerializer.Serialize(pollResults));
    foreach (var ws in webSocket.Where(s => s.State == WebSocketState.Open).ToList())
    {
        await ws.SendAsync(data, WebSocketMessageType.Text, true, CancellationToken.None);
    }
}

async Task ReceiveMessages(WebSocket webSocket)
{
    var buffer = new byte[1024 * 4];
    var result = await webSocket.ReceiveAsync(new ArraySegment<byte>(buffer), CancellationToken.None);

    while (!result.CloseStatus.HasValue)
    {
        var message = Encoding.UTF8.GetString(buffer, 0, result.Count);
        Console.WriteLine($"Received message: {message}");

        result = await webSocket.ReceiveAsync(new ArraySegment<byte>(buffer), CancellationToken.None);
    }
    webSocket.Abort();
}

app.MapGet("/poll/results", () =>
{
    return Results.Ok(pollResults);
});

app.Run();

