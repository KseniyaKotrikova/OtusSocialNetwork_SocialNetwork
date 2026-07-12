using System.Security.Cryptography;
using System.Text;

namespace SocialNetwork.DialogService.Infrastructure;

public interface IShardingRouter
{
    Guid GetDialogId(Guid userA, Guid userB);
    string GetConnectionString(Guid dialogId);
}

public class ShardingRouter : IShardingRouter
{
    private readonly string[] _shardConnections;
    private const int TotalBuckets = 1024; // Фиксированное число виртуальных бакетов
    private readonly int[] _bucketToShardMap;

    public ShardingRouter(IConfiguration configuration)
    {
        _shardConnections = configuration.GetSection("ConnectionStrings:DialogShards").Get<string[]>() 
                            ?? throw new InvalidOperationException("Строки подключения к шардам диалогов не настроены.");

        _bucketToShardMap = new int[TotalBuckets];
        int shardsCount = _shardConnections.Length;
        
        // На старте равномерно распределяем 1024 бакета по доступным физическим серверам
        for (int i = 0; i < TotalBuckets; i++)
        {
            _bucketToShardMap[i] = i % shardsCount;
        }
    }

    public Guid GetDialogId(Guid userA, Guid userB)
    {
        // Сортируем UUID, чтобы для пары (А, Б) и (Б, А) ID диалога был одинаковым
        var first = userA.CompareTo(userB) < 0 ? userA : userB;
        var second = first == userA ? userB : userA;

        string combined = $"{first:N}_{second:N}";
        byte[] hash = MD5.HashData(Encoding.UTF8.GetBytes(combined));
        
        return new Guid(hash);
    }

    public string GetConnectionString(Guid dialogId)
    {
        // Мапим хэш ID диалога на виртуальный бакет
        byte[] bytes = dialogId.ToByteArray();
        int hash = BitConverter.ToInt32(bytes, 0);
        int bucketIndex = Math.Abs(hash) % TotalBuckets;

        // По карте бакетов находим индекс физического шарда
        int shardIndex = _bucketToShardMap[bucketIndex];
        return _shardConnections[shardIndex];
    }
}