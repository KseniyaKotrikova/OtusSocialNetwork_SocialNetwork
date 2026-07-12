using System.Diagnostics;
using Npgsql;
using Dapper; // Добавьте пакет Dapper в Seeder, если еще не добавили

const string pgConnString = "Host=localhost;Port=5432;Database=otus_db;Username=postgres;Password=my_pass";
const string filePath = "posts.txt"; 

Console.WriteLine("Подключение к PostgreSQL...");
await using var connection = new NpgsqlConnection(pgConnString);
await connection.OpenAsync();


// ==========================================
// ПЕРЕД ЗАПУСКОМ: Очищаем старые данные, чтобы избежать коллизий PK
// ==========================================
Console.WriteLine("Очистка таблиц перед импортом...");
// Сначала посты, потом друзья, так как они ссылаются на users
await connection.ExecuteAsync("TRUNCATE TABLE posts, friends RESTART IDENTITY CASCADE;"); 

// 1. Выкачиваем все существующие UUID пользователей из базы данных
Console.WriteLine("Загрузка существующих UUID пользователей...");
var userIds = (await connection.QueryAsync<Guid>("SELECT id FROM users")).ToList();

if (userIds.Count == 0)
{
    Console.WriteLine("❌ Ошибка: В таблице users нет записей! Сначала зарегистрируйте или сгенерируйте пользователей в вашей основной системе.");
    return;
}
Console.WriteLine($"Успешно загружено {userIds.Count:N0} UUID пользователей.");

var random = new Random();
var stopwatch = Stopwatch.StartNew();

// ==========================================
// ЭТАП 1. СВЕРХБЫСТРЫЙ ИМПОРТ ПОСТОВ
// ==========================================
Console.WriteLine("Запуск бинарного импорта постов (COPY)...");
long postCount = 0;

await using (var writer = await connection.BeginBinaryImportAsync("COPY posts (user_id, text, created_at) FROM STDIN (FORMAT BINARY)"))
{
    using var reader = new StreamReader(filePath);
    while (await reader.ReadLineAsync() is { } line)
    {
        if (string.IsNullOrWhiteSpace(line)) continue;

        // Выбираем случайный UUID из списка загруженных
        Guid randomUserId = userIds[random.Next(userIds.Count)]; 
        var randomDate = DateTime.UtcNow.AddMinutes(-random.Next(1, 500000));

        await writer.StartRowAsync();
        await writer.WriteAsync(randomUserId, NpgsqlTypes.NpgsqlDbType.Uuid); // Важно: тип Uuid!
        await writer.WriteAsync(line, NpgsqlTypes.NpgsqlDbType.Text);
        await writer.WriteAsync(randomDate, NpgsqlTypes.NpgsqlDbType.TimestampTz);

        postCount++;
    }
    await writer.CompleteAsync();
}
Console.WriteLine($"🚀 Посты импортированы: {postCount:N0} строк.");

// ==========================================
// ЭТАП 2. ГЕНЕРАЦИЯ СВЯЗЕЙ (ДРУЗЬЯ)
// ==========================================
Console.WriteLine("Запуск генерации друзей (COPY)...");
long friendsCountTotal = 0;

await using (var writer = await connection.BeginBinaryImportAsync("COPY friends (user_id, friend_id, created_at) FROM STDIN (FORMAT BINARY)"))
{
    // Хеш-сет для предотвращения дубликатов пар (user_id, friend_id)
    var existingFriends = new HashSet<Guid>();

    foreach (var userId in userIds)
    {
        existingFriends.Clear();
        
        // Генерируем от 10 до 30 друзей каждому
        int targetFriendsCount = random.Next(10, 31); 

        // Защита: если пользователей в базе меньше, чем мы хотим сгенерировать друзей,
        // ограничиваем максимальное число, чтобы не уйти в бесконечный цикл
        int maxPossibleFriends = Math.Min(targetFriendsCount, userIds.Count - 1);

        while (existingFriends.Count < maxPossibleFriends)
        {
            Guid friendId = userIds[random.Next(userIds.Count)];

            // Исключаем дружбу с самим собой
            if (friendId == userId) continue;

            // HashSet.Add возвращает true, только если такого friendId ЕЩЕ НЕ БЫЛО для текущего userId.
            // Это на 100% страхует от дубликатов в рамках одной транзакции COPY.
            if (existingFriends.Add(friendId))
            {
                await writer.StartRowAsync();
                await writer.WriteAsync(userId, NpgsqlTypes.NpgsqlDbType.Uuid);      
                await writer.WriteAsync(friendId, NpgsqlTypes.NpgsqlDbType.Uuid);    
                await writer.WriteAsync(DateTime.UtcNow, NpgsqlTypes.NpgsqlDbType.TimestampTz);

                friendsCountTotal++;
            }
        }
    }
    
    // Теперь CompleteAsync() выполнится без ошибок UniqueViolation
    await writer.CompleteAsync();
}

stopwatch.Stop();
Console.WriteLine($"🚀 Успешно! Сгенерировано {friendsCountTotal:N0} связей.");
Console.WriteLine($"Общее время работы сидера: {stopwatch.Elapsed.TotalSeconds:F2} сек.");
