namespace OrderFlow.Messaging;

/// <summary>
/// Controla quais mensagens (por chave) já foram processadas, para garantir
/// idempotência: no modelo at-least-once, a MESMA mensagem pode chegar mais de
/// uma vez (ex.: worker reiniciou antes do commit). Processá-la duas vezes não
/// pode causar efeito duplicado (cobrar o cliente 2x, mandar 2 e-mails...).
///
/// Uso correto no consumidor: checar <see cref="IsProcessed"/> ANTES de
/// processar e chamar <see cref="MarkProcessed"/> só DEPOIS do sucesso — assim
/// uma mensagem que falhou não é marcada e pode ser reprocessada.
/// </summary>
public interface IIdempotencyStore
{
    /// <summary>Diz se a chave já foi processada com sucesso antes.</summary>
    bool IsProcessed(string key);

    /// <summary>Registra a chave como processada com sucesso.</summary>
    void MarkProcessed(string key);
}
