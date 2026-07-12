using Dapper;
using Npgsql;
using SocialNetwork.DialogService.Infrastructure;

var builder = WebApplication.CreateBuilder(args);

// Регистрация компонентов шардинга и генерации ID
builder.Services.AddSingleton<IShardingRouter, ShardingRouter>();
builder.Services.AddSingleton(_ => new SnowflakeIdGenerator(workerId: 1));

var app = builder.Build();

// 1. Отправка сообщения пользователю: POST /dialog/{user_id}/send
app.MapPost("/dialog/{userId}/send", async (Guid userId, SendMessageRequest request, IShardingRouter router, SnowflakeIdGenerator idGen) =>
{
    if (string.IsNullOrWhiteSpace(request.Text)) 
        return Results.BadRequest("Текст сообщения не может быть пустым.");
    
    // Вычисляем ID диалога и находим нужную строку подключения к шарду
    Guid dialogId = router.GetDialogId(request.SenderId, userId);
    string connectionString = router.GetConnectionString(dialogId);

    // Генерируем Snowflake ID
    long messageId = idGen.NextId();

    await using var connection = new NpgsqlConnection(connectionString);
    const string sql = @"
        INSERT INTO messages (id, dialog_id, sender_id, receiver_id, text, created_at) 
        VALUES (@id, @dialogId, @SenderId, @ReceiverId, @Text, NOW());";

    await connection.ExecuteAsync(sql, new {
        id = messageId,
        dialogId,
        request.SenderId,
        ReceiverId = userId,
        request.Text
    });

    // Возвращаем строковое представление long для предотвращения потери точности в JS на фронтенде
    return Results.Ok(new { MessageId = messageId.ToString(), Status = "Sent" });
});

// 2. Получение диалога между двумя пользователями: GET /dialog/{user_id}/list
app.MapGet("/dialog/{userId}/list", async (Guid userId, Guid currentUserId, int limit, string? beforeId, IShardingRouter router) =>
{
    Guid dialogId = router.GetDialogId(currentUserId, userId);
    string connectionString = router.GetConnectionString(dialogId);

    long? beforeMessageId = null;
    if (!string.IsNullOrEmpty(beforeId) && long.TryParse(beforeId, out long parsedId))
    {
        beforeMessageId = parsedId;
    }

    await using var connection = new NpgsqlConnection(connectionString);
    
    // Эффективная курсорная пагинация (Keyset Pagination)
    string sql = @"
        SELECT id::text as Id, sender_id as SenderId, receiver_id as ReceiverId, text as Text, created_at as CreatedAt 
        FROM messages 
        WHERE dialog_id = @dialogId " + (beforeMessageId.HasValue ? "AND id < @beforeMessageId " : "") + @"
        ORDER BY id DESC 
        LIMIT @limit;";

    var messages = await connection.QueryAsync(sql, new { 
        dialogId, 
        beforeMessageId, 
        limit = limit > 0 ? limit : 20 
    });

    return Results.Ok(messages);
});

app.Run();

public record SendMessageRequest(Guid SenderId, string Text);
