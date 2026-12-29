using OrderFlow.Messaging;
using Xunit;

namespace OrderFlow.UnitTests;

public class InMemoryIdempotencyStoreTests
{
    [Fact]
    public void Chave_nova_nao_esta_processada()
    {
        var store = new InMemoryIdempotencyStore();

        Assert.False(store.IsProcessed("pedido-1"));
    }

    [Fact]
    public void Apos_marcar_a_chave_fica_processada()
    {
        var store = new InMemoryIdempotencyStore();

        store.MarkProcessed("pedido-1");

        Assert.True(store.IsProcessed("pedido-1"));
    }

    [Fact]
    public void Marcar_a_mesma_chave_duas_vezes_nao_quebra()
    {
        var store = new InMemoryIdempotencyStore();

        store.MarkProcessed("pedido-1");
        store.MarkProcessed("pedido-1");

        Assert.True(store.IsProcessed("pedido-1"));
    }

    [Fact]
    public void Ao_estourar_a_capacidade_as_chaves_mais_antigas_sao_descartadas()
    {
        var store = new InMemoryIdempotencyStore(capacity: 2);

        store.MarkProcessed("a");
        store.MarkProcessed("b");
        store.MarkProcessed("c"); // "a" deve ser descartada

        Assert.False(store.IsProcessed("a"));
        Assert.True(store.IsProcessed("b"));
        Assert.True(store.IsProcessed("c"));
    }
}
