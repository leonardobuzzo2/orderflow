using OrderFlow.Api;
using Xunit;

namespace OrderFlow.UnitTests;

public class CreateOrderRequestTests
{
    private static CreateOrderRequest ValidRequest() => new(
        "leonardo@example.com",
        [new CreateOrderItem("TENIS-001", "Tênis Runner", 2, 150.00m)]);

    [Fact]
    public void Pedido_valido_passa_na_validacao()
    {
        var request = ValidRequest();

        var ok = request.TryValidate(out var error);

        Assert.True(ok);
        Assert.Null(error);
    }

    [Theory]
    [InlineData("sem-arroba")]
    [InlineData("")]
    [InlineData("   ")]
    public void Email_invalido_falha(string email)
    {
        var request = new CreateOrderRequest(
            email,
            [new CreateOrderItem("SKU", "Item", 1, 10m)]);

        var ok = request.TryValidate(out var error);

        Assert.False(ok);
        Assert.NotNull(error);
    }

    [Fact]
    public void Pedido_sem_itens_falha()
    {
        var request = new CreateOrderRequest("leonardo@example.com", []);

        var ok = request.TryValidate(out var error);

        Assert.False(ok);
        Assert.NotNull(error);
    }

    [Fact]
    public void Item_com_quantidade_zero_falha()
    {
        var request = new CreateOrderRequest(
            "leonardo@example.com",
            [new CreateOrderItem("SKU", "Item", 0, 10m)]);

        var ok = request.TryValidate(out _);

        Assert.False(ok);
    }

    [Fact]
    public void Total_soma_quantidade_vezes_preco_de_todos_os_itens()
    {
        var request = new CreateOrderRequest(
            "leonardo@example.com",
            [
                new CreateOrderItem("A", "Item A", 2, 150.00m), // 300,00
                new CreateOrderItem("B", "Item B", 3, 19.90m)   //  59,70
            ]);

        Assert.Equal(359.70m, request.CalculateTotal());
    }
}
