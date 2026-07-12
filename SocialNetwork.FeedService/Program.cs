using MassTransit;
using Npgsql;
using StackExchange.Redis;
using Dapper;
using Microsoft.Extensions.Caching.Hybrid;
using SocialNetwork.FeedService.Consumers;

var builder = WebApplication.CreateBuilder(args);

// Строки подключения (в .NET 10 конфигурация легко мапится из env-переменных)
var pgConnString = builder.Configuration.GetConnectionString("Postgres") 
    ?? "Host=127.0.0.1;Port=5432;Database=otus_db;Username=postgresPassword=my_pass";
var redisConnString = builder.Configuration.GetConnectionString("Redis") ?? "localhost:6379";
var rabbitMqHost = builder.Configuration.GetConnectionString("RabbitMq") ?? "localhost";

// 1. Регистрация базы данных Npgsql 9.x
//builder.Services.AddScoped(_ => new NpgsqlConnection(pgConnString));

// Массив доступных строк подключения к репликам на чтение
string[] slaveConnStrings = [
    "Host=localhost;Port=5433;Database=otus_db;Username=postgres;Password=my_pass",
    "Host=localhost;Port=5434;Database=otus_db;Username=postgres;Password=my_pass"
];

// Счетчик для чередования запросов
long requestCounter = 0;

builder.Services.AddTransient<NpgsqlConnection>(_ =>
{
    // Атомарно увеличиваем счетчик и выбираем слейв (0 или 1)
    var index = Interlocked.Increment(ref requestCounter) % slaveConnStrings.Length;
    return new NpgsqlConnection(slaveConnStrings[index]);
});


// 2. Регистрация нативного Redis Multiplexer
// Добавляем abortConnect=false, чтобы приложение не падало, а мягко ждало поднятия контейнера Redis
var redisConfiguration = $"{redisConnString},abortConnect=false,connectTimeout=5000";
builder.Services.AddSingleton<IConnectionMultiplexer>(ConnectionMultiplexer.Connect(redisConfiguration));


// 3. Настройка революционного HybridCache (.NET 10)
#pragma warning disable EXTEXP0018 // HybridCache на данный момент может требовать подтверждения экспериментального API в некоторых сборках
builder.Services.AddHybridCache(options =>
{
    // Максимальный размер объекта (в байтах), который может быть сохранен в кэше
    options.MaximumPayloadBytes = 1024 * 1024; // 1 MB
    
    // Максимальная длина строки ключа кэша (по умолчанию 1024 символа)
    options.MaximumKeyLength = 512; 

    // Глобальные настройки дефолтного времени жизни для всех записей (если не указано точечно)
    options.DefaultEntryOptions = new HybridCacheEntryOptions 
    { 
        Expiration = TimeSpan.FromDays(7),        // Для распределенного L2 (Redis)
        LocalCacheExpiration = TimeSpan.FromDays(1) // Для локальной памяти L1 (In-Memory)
    };
});

// Настраиваем Redis как L2-бэкенд для HybridCache
builder.Services.AddStackExchangeRedisCache(options =>
{
    options.Configuration = redisConnString;
});
#pragma warning restore EXTEXP0018

// 4. Настройка MassTransit (RabbitMQ)
builder.Services.AddMassTransit(x =>
{
    x.AddConsumer<PostCreatedConsumer>();

    x.UsingRabbitMq((context, cfg) =>
    {
        cfg.Host(rabbitMqHost, "/", h =>
        {
            h.Username("guest");
            h.Password("guest");
        });

        cfg.ReceiveEndpoint("feed-service-post-created", e =>
        {
            e.ConfigureConsumer<PostCreatedConsumer>(context);
        });
    });
});

var app = builder.Build();

// Эндпоинт получения ленты: GET /feed?userId=123&offset=0&limit=10
app.MapGet("/feed", async (Guid userId, int offset, int limit, IConnectionMultiplexer redisMux, HybridCache cache, NpgsqlConnection db) =>
{
    var redisDb = redisMux.GetDatabase();
    string feedKey = $"feed:{userId}"; 

    // 1. Вытаскиваем ID постов из Redis ZSET (L2 кэш для индексов ленты)
    var start = offset;
    var stop = offset + limit - 1;
    var postIdsRaw = await redisDb.SortedSetRangeByRankAsync(feedKey, start, stop, Order.Descending);

    if (postIdsRaw.Length == 0)
    {
        // === ЛОГИКА ПРОГРЕВА КЭША ДЛЯ ДЗ ===
        // 1. Ищем в Postgres ID друзей этого пользователя, а затем последние 1000 их постов
        const string sqlFallback = @"
        SELECT p.id 
        FROM posts p
        JOIN friends f ON p.user_id = f.friend_id
        WHERE f.user_id = @userId
        ORDER BY p.created_at DESC
        LIMIT 1000;";

        var dbPostIds = (await db.QueryAsync<long>(sqlFallback, new { userId })).ToList();

        if (dbPostIds.Count == 0)
        {
            return Results.Ok(Array.Empty<object>()); // У друзей реально нет постов
        }

        // 2. Атомарно закидываем эти ID в Redis Sorted Set, чтобы в следующий раз не ходить в БД
        var batch = redisDb.CreateBatch();
        var timestampMock = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
    
        foreach (var postId in dbPostIds)
        {
            // Каждому следующему посту уменьшаем score, чтобы сохранить сортировку по времени
            batch.SortedSetAddAsync(feedKey, postId, timestampMock--);
        }
        batch.Execute();

        // 3. Перезапрашиваем данные из только что прогретого Redis для текущего ответа
        postIdsRaw = await redisDb.SortedSetRangeByRankAsync(feedKey, start, stop, Order.Descending);
    }


    var feedResult = new List<object>();

    // 2. Гидрация текстов постов через .NET 10 HybridCache
    foreach (var idRaw in postIdsRaw)
    {
        long postId = long.Parse(idRaw!);
        string cacheKey = $"post_content:{postId}";

        // HybridCache сам проверит локальную память (L1), затем Redis (L2),
        // а если там пусто — атомарно выполнит фабрику (запрос к Postgres), защищая от сбоя при лавине запросов.
        string text = await cache.GetOrCreateAsync(
            cacheKey,
            async token => 
            {
                // Данный код выполнится ТОЛЬКО если поста нет ни в L1, ни в L2 кэше
                return await db.ExecuteScalarAsync<string>(
                    "SELECT text FROM posts WHERE id = @postId", new { postId }) ?? "[Удалено]";
            },
            new HybridCacheEntryOptions { Expiration = TimeSpan.FromDays(7) }
        );

        feedResult.Add(new { PostId = postId, Text = text });
    }

    return Results.Ok(feedResult);
});

app.Run();
