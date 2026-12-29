using System.Collections.Concurrent;

namespace OrderFlow.Messaging;

/// <summary>
/// Implementação simples de <see cref="IIdempotencyStore"/> em memória.
///
/// Serve para o demo e para testes. Em produção, troque por algo
/// compartilhado e durável (Redis, banco de dados), pois aqui o histórico:
///  - some quando o worker reinicia;
///  - não é compartilhado entre múltiplas instâncias do mesmo worker.
///
/// Mantém um limite de chaves para não crescer indefinidamente (descarta as
/// mais antigas), o que é suficiente para evitar reprocessamento recente.
/// </summary>
public sealed class InMemoryIdempotencyStore : IIdempotencyStore
{
    private readonly int _capacity;
    private readonly ConcurrentDictionary<string, byte> _seen = new();
    private readonly ConcurrentQueue<string> _order = new();

    public InMemoryIdempotencyStore(int capacity = 10_000)
    {
        _capacity = capacity;
    }

    public bool IsProcessed(string key) => _seen.ContainsKey(key);

    public void MarkProcessed(string key)
    {
        if (!_seen.TryAdd(key, 0))
            return; // já estava marcada

        _order.Enqueue(key);

        // Descarta as chaves mais antigas quando passa da capacidade.
        while (_order.Count > _capacity && _order.TryDequeue(out var oldest))
            _seen.TryRemove(oldest, out _);
    }
}
