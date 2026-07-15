using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using ProGaudi.Tarantool.Client;
using ProGaudi.Tarantool.Client.Model;
using SocialNetwork.DialogService.Infrastructure;

var builder = WebApplication.CreateBuilder(args);

// Регистрируем Snowflake ID
builder.Services.AddSingleton(_ => new SnowflakeIdGenerator(workerId: 1));

var app = builder.Build();

const int TotalBuckets = 1024;
var tarantoolShards = new ConcurrentDictionary<int, Box>();

async Task<Box> GetTarantoolConnectionAsync(int port)
{
    if (tarantoolShards.TryGetValue(port, out var existingBox)) return existingBox;

    var box = new Box(new ClientOptions($"net_user:net_password@localhost:{port}"));
    await box.Connect();
    
    tarantoolShards.TryAdd(port, box);
    return box;
}

(string DialogId, int BucketId, int TargetPort) GetRoutingData(Guid userA, Guid userB)
{
    var first = userA.CompareTo(userB) < 0 ? userA : userB;
    var second = first == userA ? userB : userA;
    byte[] hashBytes = MD5.HashData(Encoding.UTF8.GetBytes($"{first:N}_{second:N}"));
    Guid dialogGuid = new Guid(hashBytes);
    
    int hash = BitConverter.ToInt32(dialogGuid.ToByteArray(), 0);
    int bucketId = Math.Abs(hash) % TotalBuckets;
    int targetPort = bucketId < 512 ? 3301 : 3302;
    
    return (dialogGuid.ToString(), bucketId, targetPort);
}

// 1. ОТПРАВКА СООБЩЕНИЯ (ЗАПИСЬ)
app.MapPost("/dialog/{userId}/send", async (Guid userId, SendMessageRequest request, SnowflakeIdGenerator idGen) =>
{
    if (string.IsNullOrWhiteSpace(request.Text)) return Results.BadRequest("Пустой текст");
    
    var (dialogId, bucketId, targetPort) = GetRoutingData(request.SenderId, userId);
    long messageId = idGen.NextId();
    long timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    Box box = await GetTarantoolConnectionAsync(targetPort);
    var schema = box.GetSchema();
    var space = await schema.GetSpace("messages");

    await space.Insert(Tuple.Create(
        (ulong)messageId, 
        (uint)bucketId, 
        dialogId, 
        request.SenderId.ToString(), 
        userId.ToString(), 
        request.Text, 
        (ulong)timestamp
    ));

    return Results.Ok(new { status = "success", message_id = messageId.ToString() });
});

// 2. ПОЛУЧЕНИЕ ИСТОРИИ (ЧТЕНИЕ ЧЕРЕЗ СТРОКИ)
app.MapGet("/dialog/{userId}/list", async (Guid userId, Guid currentUserId, int limit, string? beforeId) =>
{
    var (dialogId, bucketId, targetPort) = GetRoutingData(currentUserId, userId);
    
    string bIdStr = bucketId.ToString();
    string limitStr = (limit > 0 ? limit : 20).ToString();
    string beforeIdStr = !string.IsNullOrEmpty(beforeId) ? beforeId : "18446744073709551615";

    Box box = await GetTarantoolConnectionAsync(targetPort);

    // ВЫЗЫВАЕМ КОРРЕКТНЫЙ CALL С СЕРИАЛИЗАЦИЕЙ В СТРОКОВЫЕ МАССИВЫ.
    // Это полностью защищено от багов десериализации и бесконечных циклов!
    var responseWrapper = await box.Call<Tuple<string, string, string, string>, string[][]>(
        "get_dialog_list", 
        Tuple.Create(bIdStr, dialogId, limitStr, beforeIdStr)
    );

    var response = new List<object>();

    if (responseWrapper?.Data != null && responseWrapper.Data.Length > 0)
    {
        // Первым элементом возвращается массив массивов строк
        string[][] messagesBatch = responseWrapper.Data[0];

        foreach (string[] m in messagesBatch)
        {
            response.Add(new {
                Id = m[0],
                SenderId = m[1],
                ReceiverId = m[2],
                Text = m[3],
                CreatedAt = m[4]
            });
        }
    }

    return Results.Ok(response);
});

app.Run();

public record SendMessageRequest(Guid SenderId, string Text);
