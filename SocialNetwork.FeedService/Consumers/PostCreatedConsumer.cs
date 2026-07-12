using MassTransit;
using Dapper;
using Npgsql;
using StackExchange.Redis;
using Microsoft.Extensions.Caching.Hybrid;
using SocialNetwork.Contracts;

namespace SocialNetwork.FeedService.Consumers;

// Применяем Primary Constructor для внедрения зависимостей напрямую в объявление класса
public class PostCreatedConsumer(IConnectionMultiplexer redis, HybridCache cache) : IConsumer<PostCreatedEvent>
{
    private readonly string _pgConnString = "Host=127.0.0.1;Port=5432;Database=otus_db;Username=postgres;Password=my_pass";

    public async Task Consume(ConsumeContext<PostCreatedEvent> context)
    {
        var message = context.Message;
        var redisDb = redis.GetDatabase();

        // Шаг 1. Инвалидируем / Принудительно заселяем данные в HybridCache
        // Это гарантирует, что при чтении ленты текст будет взят моментально
        await cache.SetAsync(
            $"post_content:{message.PostId}", 
            message.Text, 
            new HybridCacheEntryOptions { Expiration = TimeSpan.FromDays(7) }
        );

        // Шаг 2. Вычитываем список друзей из БД
        using var db = new NpgsqlConnection(_pgConnString);
        
        // В SQL-запросе и маппинге Dapper теперь используется Guid
        const string sql = "SELECT user_id FROM friends WHERE friend_id = @AuthorId";
        var subscriberIds = (await db.QueryAsync<Guid>(sql, new { AuthorId = message.AuthorId })).ToList();

        if (subscriberIds.Count == 0) return;

        // Шаг 3. Высокопроизводительный Redis Pipeline (Batch) для Fan-out
        var batch = redisDb.CreateBatch();
        var tasks = new List<Task>(subscriberIds.Count * 2);

        foreach (var subscriberId in subscriberIds)
        {
            string feedKey = $"feed:{subscriberId}";

            // Добавляем ID поста со скором (Временем создания в миллисекундах)
            tasks.Add(batch.SortedSetAddAsync(feedKey, message.PostId, message.Timestamp));

            // Требование ДЗ: Ограничиваем ленту строго 1000 последними элементами
            tasks.Add(batch.SortedSetRemoveRangeByRankAsync(feedKey, 0, -1001));
        }

        // Выполняем пачку команд за один сетевой стык с Redis
        batch.Execute();
        await Task.WhenAll(tasks);
    }
}
