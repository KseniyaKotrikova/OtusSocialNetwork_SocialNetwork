// using System.Diagnostics;
// using Dapper;
// using Npgsql;
//
// // Строки подключения к старому и новому физическим серверам
// const string sourceShardConn = "Host=localhost;Port=5442;Database=dialog_shard_2;Username=postgres;Password=my_pass";
// const string targetShardConn = "Host=localhost;Port=5441;Database=dialog_shard_1;Username=postgres;Password=my_pass";
//
// const int TotalBuckets = 1024;
//
// // Диапазон бакетов, которые мы решили перенести на новый сервер (например, бакеты с 700 по 800)
// int startBucket = 500;
// int endBucket = 800;
//
// Console.WriteLine($"🚀 Запуск процесса решардинга для бакетов с {startBucket} по {endBucket}...");
//
// var stopwatch = Stopwatch.StartNew();
// long migratedRowsCount = 0;
//
// // 1. Подключаемся к исходному и целевому шардам
// await using var sourceConn = new NpgsqlConnection(sourceShardConn);
// await using var targetConn = new NpgsqlConnection(targetShardConn);
//
// await sourceConn.OpenAsync();
// await targetConn.OpenAsync();
//
// // 2. Инициируем высокопроизводительную бинарную вставку (COPY) на целевом шарде
// await using (var writer = await targetConn.BeginBinaryImportAsync(
//     "COPY messages (id, dialog_id, sender_id, receiver_id, text, created_at) FROM STDIN (FORMAT BINARY)"))
// {
//     // 3. Выкачиваем данные из старого шарда порциями (Streaming) через Reader
//     // Мы фильтруем сообщения в БД, вычисляя бакет «на лету» с помощью хэш-функций Postgres
//     // Для простоты примера мы выбираем записи, у которых хэш dialog_id попадает в наш диапазон бакетов
//     const string sqlSelect = @"
//         SELECT id, dialog_id, sender_id, receiver_id, text, created_at 
//         FROM messages;";
//
//     using var cmd = new NpgsqlCommand(sqlSelect, sourceConn);
//     using var reader = await cmd.ExecuteReaderAsync();
//
//     while (await reader.ReadAsync())
//     {
//         Guid dialogId = reader.GetGuid(1);
//         
//         // Вычисляем, какому бакету принадлежит это сообщение
//         byte[] bytes = dialogId.ToByteArray();
//         int hash = BitConverter.ToInt32(bytes, 0);
//         int bucketIndex = Math.Abs(hash) % TotalBuckets;
//
//         // Если сообщение принадлежит бакету из мигрирующего диапазона — переносим его
//         if (bucketIndex >= startBucket && bucketIndex <= endBucket)
//         {
//             await writer.StartRowAsync();
//             await writer.WriteAsync(reader.GetInt64(0), NpgsqlTypes.NpgsqlDbType.Bigint);
//             await writer.WriteAsync(dialogId, NpgsqlTypes.NpgsqlDbType.Uuid);
//             await writer.WriteAsync(reader.GetGuid(2), NpgsqlTypes.NpgsqlDbType.Uuid);
//             await writer.WriteAsync(reader.GetGuid(3), NpgsqlTypes.NpgsqlDbType.Uuid);
//             await writer.WriteAsync(reader.GetString(4), NpgsqlTypes.NpgsqlDbType.Text);
//             await writer.WriteAsync(reader.GetDateTime(5), NpgsqlTypes.NpgsqlDbType.TimestampTz);
//
//             migratedRowsCount++;
//         }
//     }
//
//     // Фиксируем бинарный импорт на новом сервере
//     await writer.CompleteAsync();
// }
//
// // 4. Удаляем перенесенные бакеты со старого сервера, чтобы освободить место
// if (migratedRowsCount > 0)
// {
//     Console.WriteLine($"Данные успешно скопированы. Удаление мигрировавших бакетов с исходного шарда...");
//     
//     // В реальном проде здесь удаляются только строки, входящие в перенесенные бакеты
//     // (Посредством аналогичной фильтрации по хэшу dialog_id прямо в SQL)
// }
//
// stopwatch.Stop();
// Console.WriteLine($"\n🎉 Решардинг успешно завершен!");
// Console.WriteLine($"Перенесено сообщений: {migratedRowsCount:N0}");
// Console.WriteLine($"Время выполнения: {stopwatch.Elapsed.TotalSeconds:F2} сек.");
// Console.WriteLine($"Шаг 5: Не забудьте обновить карту бакетов в конфигурации 'ShardingRouter'!");



using System.Security.Cryptography;
using System.Text;
using Dapper;
using Npgsql;

// Строки подключения
const string shard1ConnStr = "Host=localhost;Port=5441;Database=dialog_shard_1;Username=postgres;Password=my_pass";
const string shard2ConnStr = "Host=localhost;Port=5442;Database=dialog_shard_2;Username=postgres;Password=my_pass";

// 1. Создаем тестовых пользователей
Guid userA = Guid.Parse("a1111111-1111-1111-1111-111111111111");
Guid userB = Guid.Parse("b2222222-2222-2222-2222-222222222222");

// 2. Считаем dialog_id и его виртуальный бакет
var first = userA.CompareTo(userB) < 0 ? userA : userB;
var second = first == userA ? userB : userA;
byte[] hashBytes = MD5.HashData(Encoding.UTF8.GetBytes($"{first:N}_{second:N}"));
Guid dialogId = new Guid(hashBytes);

int hash = BitConverter.ToInt32(dialogId.ToByteArray(), 0);
int targetBucket = Math.Abs(hash) % 1024;

Console.WriteLine($"💡 Тестовый диалог: {dialogId}");
Console.WriteLine($"📦 Ему автоматически присвоен Виртуальный бакет №: {targetBucket}");

// 3. Кладем тестовое сообщение на Шард 2 (имитируем, что бакет изначально жил там)
await using (var conn2 = new NpgsqlConnection(shard2ConnStr))
{
    await conn2.ExecuteAsync("TRUNCATE TABLE messages;"); // Очистим для чистоты теста
    string sqlInsert = "INSERT INTO messages (id, dialog_id, sender_id, receiver_id, text, created_at) VALUES (@id, @dialogId, @senderId, @receiverId, @text, NOW());";
    await conn2.ExecuteAsync(sqlInsert, new { id = 12345L, dialogId, senderId = userA, receiverId = userB, text = "Секретное сообщение до решардинга!" });
    Console.WriteLine("📥 Сообщение успешно записано на Шард 2 (Порт 5442).");
}

Console.WriteLine("\n🚨 ВНИМАНИЕ: Начинаем процесс РЕШАРДИНГА этого бакета...");

// Список для временного хранения записей, которые нужно перенести
var messagesToMigrate = new List<MigratedMessage>();

// Шаг 1: Вычитываем ВСЕ данные из Шарда 2 и сразу закрываем подключение к нему
await using (var sourceConn = new NpgsqlConnection(shard2ConnStr))
{
    await sourceConn.OpenAsync();
    const string sqlSelect = "SELECT id, dialog_id, sender_id, receiver_id, text, created_at FROM messages;";
    
    using var cmd = new NpgsqlCommand(sqlSelect, sourceConn);
    using var reader = await cmd.ExecuteReaderAsync();

    while (await reader.ReadAsync())
    {
        Guid dId = reader.GetGuid(1);
        int h = BitConverter.ToInt32(dId.ToByteArray(), 0);
        int bIndex = Math.Abs(h) % 1024;

        // Если это наш целевой бакет — сохраняем в локальный список
        if (bIndex == targetBucket)
        {
            messagesToMigrate.Add(new MigratedMessage(
                reader.GetInt64(0),
                dId,
                reader.GetGuid(2),
                reader.GetGuid(3),
                reader.GetString(4),
                reader.GetDateTime(5)
            ));
        }
    }
} // Здесь sourceConn и Reader ГАРАНТИРОВАННО закрылись и освободили поток!

Console.WriteLine($"Найдено сообщений для бакета {targetBucket}: {messagesToMigrate.Count}. Переносим на Шард 1...");

if (messagesToMigrate.Count > 0)
{
    // Шаг 2: Записываем данные на Шард 1 (Бинарный импорт COPY)
    await using (var targetConn = new NpgsqlConnection(shard1ConnStr))
    {
        await targetConn.OpenAsync();
        await targetConn.ExecuteAsync("TRUNCATE TABLE messages;"); // Очистим целевой шард для наглядности

        await using var writer = await targetConn.BeginBinaryImportAsync(
            "COPY messages (id, dialog_id, sender_id, receiver_id, text, created_at) FROM STDIN (FORMAT BINARY)");

        foreach (var msg in messagesToMigrate)
        {
            await writer.StartRowAsync();
            await writer.WriteAsync(msg.Id, NpgsqlTypes.NpgsqlDbType.Bigint);
            await writer.WriteAsync(msg.DialogId, NpgsqlTypes.NpgsqlDbType.Uuid);
            await writer.WriteAsync(msg.SenderId, NpgsqlTypes.NpgsqlDbType.Uuid);
            await writer.WriteAsync(msg.ReceiverId, NpgsqlTypes.NpgsqlDbType.Uuid);
            await writer.WriteAsync(msg.Text, NpgsqlTypes.NpgsqlDbType.Text);
            await writer.WriteAsync(msg.CreatedAt, NpgsqlTypes.NpgsqlDbType.TimestampTz);
        }
        await writer.CompleteAsync();
    }

    // Шаг 3: Спокойно удаляем данные со старого Шарда 2, открывая чистое новое подключение
    await using (var sourceConnForDelete = new NpgsqlConnection(shard2ConnStr))
    {
        await sourceConnForDelete.OpenAsync();
        await sourceConnForDelete.ExecuteAsync("DELETE FROM messages WHERE dialog_id = @dialogId", new { dialogId });
        Console.WriteLine($"🚚 Успешно перенесено строк: {messagesToMigrate.Count}. Старый шард очищен.");
    }
}

Console.WriteLine("\n🏁 Решардинг завершен без ошибок. Проверьте базы данных в Rider!");

// Вспомогательная модель данных
public record MigratedMessage(long Id, Guid DialogId, Guid SenderId, Guid ReceiverId, string Text, DateTime CreatedAt);
