using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

Console.WriteLine("⚙️ Фоновый Воркер обработки постов Селебрити ЗАПУЩЕН...");

var factory = new ConnectionFactory { HostName = "localhost" };
using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

// Объявляем те же обменники, что и в API
const string FeedExchange = "posts.feed.exchange";
const string CelebrityExchange = "celebrity.jobs.exchange";
const string QueueName = "celebrity.jobs.queue";

await channel.ExchangeDeclareAsync(exchange: FeedExchange, type: ExchangeType.Topic, durable: true);
await channel.ExchangeDeclareAsync(exchange: CelebrityExchange, type: ExchangeType.Direct, durable: true);

// Создаем постоянную очередь для тяжелых задач
await channel.QueueDeclareAsync(queue: QueueName, durable: true, exclusive: false, autoDelete: false);
await channel.QueueBindAsync(queue: QueueName, exchange: CelebrityExchange, routingKey: "celebrity.new_post");

// Настраиваем воркер на чтение задач
var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (model, ea) =>
{
    var body = ea.Body.ToArray();
    var messageJson = Encoding.UTF8.GetString(body);
    
    // Читаем, что за пост написала звезда
    var taskData = JsonSerializer.Deserialize<CelebrityTaskDto>(messageJson);
    if (taskData == null) return;

    // --- 🌟 ЛОГИКА БАТЧИНГА (РАСПИЛА НА КУСКИ) ---
    // В реальной БД здесь был бы SQL: 
    // SELECT user_id FROM followers WHERE star_id = @AuthorId LIMIT 5000 OFFSET @Offset;
    
    // Имитируем, что у Леди Гаги ОГРОМНОЕ количество подписчиков, 
    // но мы обрабатываем их строго порциями по 2 человека за раз!
    int currentOffset = taskData.Offset;
    int batchSize = 2; 

    // Имитируем полную базу подписчиков Леди Гаги (всего 6 человек)
    var allFollowers = new List<string> 
    { 
        "e4d2e6b0-cde2-42c5-aac3-0b8316f21e58", // Наш WebSocket-клиент
        "follower_2", "follower_3", "follower_4", "follower_5", "follower_6" 
    };

    // Берем текущую порцию (батч)
    var currentBatch = allFollowers.Skip(currentOffset).Take(batchSize).ToList();

    if (currentBatch.Count > 0)
    {
        Console.WriteLine($"\n📦 [Батч] Обрабатываем порцию подписчиков с {currentOffset} по {currentOffset + currentBatch.Count}...");

        // Рассылаем пост текущей маленькой группке людей
        foreach (var followerId in currentBatch)
        {
            string routingKey = $"user.{followerId}.feed";
            await channel.BasicPublishAsync(exchange: FeedExchange, routingKey: routingKey, body: body);
            Console.WriteLine($"  ➔ Пуш отправлен подписчику: {routingKey}");
        }

        // --- КРИТИЧЕСКИ ВАЖНЫЙ ШАГ HIGHLOAD ---
        // Если подписчики еще остались, воркер НЕ продолжает цикл! Он ставит в RabbitMQ 
        // НОВУЮ задачу для следующего батча и завершает свою работу. 
        // Эту новую задачу может подхватить уже ДРУГОЙ воркер на другом сервере.
        if (currentOffset + batchSize < allFollowers.Count)
        {
            var nextTask = taskData with { Offset = currentOffset + batchSize };
            string nextTaskJson = JsonSerializer.Serialize(nextTask);
            var nextBody = Encoding.UTF8.GetBytes(nextTaskJson);

            await channel.BasicPublishAsync(
                exchange: CelebrityExchange,
                routingKey: "celebrity.new_post",
                body: nextBody
            );
            Console.WriteLine($"🔄 [Рекурсия очереди] В RabbitMQ отправлена задача на следующий батч (Offset: {currentOffset + batchSize})");
        }
    }

    // Говорим RabbitMQ, что задача успешно выполнена
    await channel.BasicAckAsync(deliveryTag: ea.DeliveryTag, multiple: false);
};

// Запускаем прослушивание очереди воркером
await channel.BasicConsumeAsync(queue: QueueName, autoAck: false, consumer: consumer);

// Держим консоль запущенной
Console.WriteLine("Press [Enter] to exit.");
Console.ReadLine();

// DTO для обмена данными
public record CelebrityTaskDto(string PostId, string AuthorId, string Text, int Offset = 0);
