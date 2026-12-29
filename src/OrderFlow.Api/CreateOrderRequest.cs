using System.Diagnostics.CodeAnalysis;

namespace OrderFlow.Api;

/// <summary>Corpo da requisição para criar um pedido.</summary>
public sealed record CreateOrderRequest(string CustomerEmail, List<CreateOrderItem> Items)
{
    /// <summary>Validação mínima do payload recebido.</summary>
    public bool TryValidate([NotNullWhen(false)] out string? error)
    {
        if (string.IsNullOrWhiteSpace(CustomerEmail) || !CustomerEmail.Contains('@'))
        {
            error = "customerEmail inválido.";
            return false;
        }

        if (Items is null || Items.Count == 0)
        {
            error = "O pedido precisa de ao menos um item.";
            return false;
        }

        if (Items.Any(i => i.Quantity <= 0 || i.UnitPrice < 0))
        {
            error = "Itens com quantidade ou preço inválidos.";
            return false;
        }

        error = null;
        return true;
    }

    /// <summary>Soma (quantidade × preço) de todos os itens.</summary>
    public decimal CalculateTotal() => Items.Sum(i => i.Quantity * i.UnitPrice);
}

/// <summary>Item enviado na requisição de criação de pedido.</summary>
public sealed record CreateOrderItem(string Sku, string Name, int Quantity, decimal UnitPrice);
