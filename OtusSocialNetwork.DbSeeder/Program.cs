using System.Globalization;
using CsvHelper;
using CsvHelper.Configuration;
using Npgsql;

// 1. Настройки (проверьте пароль и порт из docker-compose)
const string connectionString = "Host=127.0.0.1;Port=5432;Database=otus_db;Username=postgres;Password=my_pass";
const string csvPath = "people.v2.csv"; 

Console.WriteLine("🚀 Запуск миграции данных...");

try
{
    using var connection = new NpgsqlConnection(connectionString);
    await connection.OpenAsync();

    // 2. Отключаем индексы для максимальной скорости (Highload trick)
    using (var cmd = new NpgsqlCommand("ALTER TABLE users SET UNLOGGED", connection)) await cmd.ExecuteNonQueryAsync();

    using (var writer = await connection.BeginBinaryImportAsync(
        "COPY users (id, first_name, second_name, birthdate, city, password_hash, gender, biography) FROM STDIN (FORMAT BINARY)"))
    {
        var config = new CsvConfiguration(CultureInfo.InvariantCulture) { HasHeaderRecord = false };
        using var reader = new StreamReader(csvPath);
        using var csv = new CsvReader(reader, config);

        int count = 0;
        while (await csv.ReadAsync())
        {
            // Формат: "Фамилия Имя,Дата,Город"
            var fullRawName = csv.GetField<string>(0); 
            var parts = fullRawName.Split(' ', StringSplitOptions.RemoveEmptyEntries);
            
            string lastName = parts.Length > 0 ? parts[0] : "Unknown";
            string firstName = parts.Length > 1 ? parts[1] : "Unknown";
            
            var birthDate = DateOnly.ParseExact(csv.GetField<string>(1), "yyyy-MM-dd");
            var city = csv.GetField<string>(2);

            await writer.StartRowAsync();
            await writer.WriteAsync(Guid.NewGuid());             // id
            await writer.WriteAsync(firstName);                 // first_name
            await writer.WriteAsync(lastName);                  // second_name
            await writer.WriteAsync(birthDate);                 // birthdate
            await writer.WriteAsync(city);                      // city
            await writer.WriteAsync("$2a$11$q9P8N...");         // password_hash
            await writer.WriteAsync("not_specified");           // gender
            await writer.WriteAsync("Imported from CSV");       // biography

            if (++count % 100000 == 0) Console.WriteLine($"✅ Загружено {count} строк...");
        }

        await writer.CompleteAsync();
    }

    // 3. Включаем логи обратно
    using (var cmd = new NpgsqlCommand("ALTER TABLE users SET LOGGED", connection)) await cmd.ExecuteNonQueryAsync();
    
    Console.WriteLine("🎉 Успех! Миллион пользователей в базе.");
}
catch (Exception ex)
{
    Console.WriteLine($"❌ Ошибка: {ex.Message}");
}

