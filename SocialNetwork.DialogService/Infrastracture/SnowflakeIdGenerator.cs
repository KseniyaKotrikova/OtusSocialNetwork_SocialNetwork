using System.Runtime.CompilerServices;

namespace SocialNetwork.DialogService.Infrastructure;

public class SnowflakeIdGenerator
{
    private const long Epoch = 1704067200000L; // Кастомная эпоха: 2024-01-01 в мс
    private readonly long _workerId;
    private long _sequence = 0L;
    private long _lastTimestamp = -1L;

    public SnowflakeIdGenerator(int workerId)
    {
        _workerId = workerId & 0x3FF; // Поддержка до 1023 независимых инстансов сервиса
    }

    [MethodImpl(MethodImplOptions.Synchronized)]
    public long NextId()
    {
        long timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        if (timestamp < _lastTimestamp) 
            throw new InvalidOperationException("Часы сдвинулись назад!");

        if (_lastTimestamp == timestamp)
        {
            _sequence = (_sequence + 1) & 0xFFF; // Максимум 4095 ID в одну миллисекунду
            if (_sequence == 0) timestamp = TilNextMillis(_lastTimestamp);
        }
        else
        {
            _sequence = 0L;
        }

        _lastTimestamp = timestamp;

        return ((timestamp - Epoch) << 22) | (_workerId << 12) | _sequence;
    }

    private long TilNextMillis(long lastTimestamp)
    {
        long timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        while (timestamp <= lastTimestamp) timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        return timestamp;
    }
}