using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

var builder = WebApplication.CreateBuilder(args);
var app = builder.Build();

// Включаем поддержку WebSockets
app.UseWebSockets(new WebSocketOptions
{
    KeepAliveInterval = TimeSpan.FromSeconds(120)
});

// Пул активных WebSocket-подключений текущего инстанса: UserId -> Список сокетов
var userConnections = new ConcurrentDictionary<string, List<WebSocket>>();

// Инициализация подключения к RabbitMQ
var factory = new ConnectionFactory { HostName = "localhost" };
using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

// Настройка топологии очередей
const string FeedExchange = "posts.feed.exchange";
const string CelebrityExchange = "celebrity.jobs.exchange";

await channel.ExchangeDeclareAsync(exchange: FeedExchange, type: ExchangeType.Topic, durable: true);
await channel.ExchangeDeclareAsync(exchange: CelebrityExchange, type: ExchangeType.Direct, durable: true);

// Создаем эксклюзивную временную очередь для этого инстанса WebSocket-сервера
var queueDeclareResult = await channel.QueueDeclareAsync(queue: "", durable: false, exclusive: true, autoDelete: true);
string instanceQueueName = queueDeclareResult.QueueName;

// Настраиваем фоновое прослушивание очереди инстанса
var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (model, ea) =>
{
    var body = ea.Body.ToArray();
    var routingKeyParts = ea.RoutingKey.Split('.');
    
    if (routingKeyParts.Length >= 2)
    {
        string targetUserId = routingKeyParts[1];

        // Если этот пользователь подключен именно к нашему серверу — пушим ему в сокет
        if (userConnections.TryGetValue(targetUserId, out var sockets))
        {
            var buffer = new ArraySegment<byte>(body);
            lock (sockets)
            {
                foreach (var socket in sockets.Where(s => s.State == WebSocketState.Open))
                {
                    _ = socket.SendAsync(buffer, WebSocketMessageType.Text, true, CancellationToken.None);
                }
            }
        }
    }
    await Task.CompletedTask;
};
await channel.BasicConsumeAsync(queue: instanceQueueName, autoAck: true, consumer: consumer);


// =========================================================================
// 1. ВЫСОКОНАГРУЖЕННОЕ HTTP REST API: Создание поста (/post/create)
// =========================================================================
app.MapPost("/post/create", async (CreatePostRequest request) =>
{
    if (string.IsNullOrWhiteSpace(request.Text) || string.IsNullOrWhiteSpace(request.AuthorId))
    {
        return Results.BadRequest("AuthorId и Text обязательны.");
    }

    string newPostId = Guid.NewGuid().ToString("N")[..8]; 
    Console.WriteLine($"\n📝 [БД] Пост {newPostId} успешно сохранен в базу за O(1).");

    var postEvent = new
    {
        PostId = newPostId,
        AuthorId = request.AuthorId,
        Text = request.Text,
        CreatedAt = DateTime.UtcNow
    };
    
    string messageJson = JsonSerializer.Serialize(postEvent);
    var body = Encoding.UTF8.GetBytes(messageJson);

    // Признак селебрити берется из сессии/токена автора — НИКАКИХ тяжелых проверок миллионов строк в БД!
    if (request.IsAuthorCelebrity)
    {
        // СЕЛЕБРИТИ-МОДЕЛЬ: Вместо спама миллионам подписчиков, шлем ровно ОДНУ задачу 
        // в тяжелую очередь для фонового распила на порции (батчи) по 5,000 друзей.
        await channel.BasicPublishAsync(
            exchange: CelebrityExchange,
            routingKey: "celebrity.new_post",
            body: body
        );
        Console.WriteLine($"👑 [RabbitMQ] Автор {request.AuthorId} — звезда. Отправлена ОДНА изолированная задача миграции.");
    }
    else
    {
        // ОБЫЧНАЯ МОДЕЛЬ: У пользователя мало друзей. Мы сразу шлем пост в стандартный обменник живой ленты.
        // Имитируем, что у него один друг онлайн — наш WebSocket-тестировщик
        string testFriendId = "e4d2e6b0-cde2-42c5-aac3-0b8316f21e58";
        string routingKey = $"user.{testFriendId}.feed";
        
        await channel.BasicPublishAsync(
            exchange: FeedExchange,
            routingKey: routingKey,
            body: body
        );
        Console.WriteLine($"👤 [RabbitMQ] Пользователь {request.AuthorId} — обычный. Пост отправлен другу напрямую: {routingKey}");
    }

    return Results.Ok(new { PostId = newPostId, Status = "Accepted" });
});


// =========================================================================
// 2. АСИНХРОННОЕ API: Живая трансляция WebSocket (/post/feed/posted)
// =========================================================================
app.Map("/post/feed/posted", async (HttpContext context) =>
{
    if (!context.WebSockets.IsWebSocketRequest)
    {
        context.Response.StatusCode = StatusCodes.Status400BadRequest;
        return;
    }

    if (!context.Request.Query.TryGetValue("userId", out var userIdValues) || string.IsNullOrEmpty(userIdValues.ToString()))
    {
        context.Response.StatusCode = StatusCodes.Status401Unauthorized;
        return;
    }
    string userId = userIdValues.ToString();

    using var webSocket = await context.WebSockets.AcceptWebSocketAsync();
    
    string userRoutingKey = $"user.{userId}.feed";
    await channel.QueueBindAsync(queue: instanceQueueName, exchange: FeedExchange, routingKey: userRoutingKey);

    userConnections.AddOrUpdate(userId, 
        _ => [webSocket], 
        (_, list) => { lock(list) { list.Add(webSocket); } return list; });

    Console.WriteLine($"🔌 Клиент {userId} подключился. Подписка {userRoutingKey} оформлена в памяти RabbitMQ.");

    var buffer = new byte[1024 * 4];
    while (webSocket.State == WebSocketState.Open)
    {
        var result = await webSocket.ReceiveAsync(new ArraySegment<byte>(buffer), CancellationToken.None);
        if (result.MessageType == WebSocketMessageType.Close)
        {
            await webSocket.CloseAsync(result.CloseStatus!.Value, result.CloseStatusDescription, CancellationToken.None);
        }
    }

    if (userConnections.TryGetValue(userId, out var activeSockets))
    {
        lock (activeSockets) { activeSockets.Remove(webSocket); }
        if (activeSockets.Count == 0)
        {
            userConnections.TryRemove(userId, out _);
            await channel.QueueUnbindAsync(queue: instanceQueueName, exchange: FeedExchange, routingKey: userRoutingKey);
            Console.WriteLine($"❌ Клиент {userId} отключился. Подписка {userRoutingKey} удалена из RabbitMQ.");
        }
    }
});

app.Run();

// Контракт запроса создания поста
public record CreatePostRequest(string AuthorId, string Text, bool IsAuthorCelebrity);
