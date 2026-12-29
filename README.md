# OrderFlow — Processamento de Pedidos *Event-Driven* com Kafka & .NET 9

> API de pedidos que responde em **milissegundos** publicando um evento no **Apache Kafka**, enquanto o trabalho pesado (estoque, notificação, pagamento) acontece de forma **assíncrona e desacoplada** em *workers* independentes.

[![CI](https://github.com/leonardobuzzo2/orderflow/actions/workflows/ci.yml/badge.svg)](https://github.com/leonardobuzzo2/orderflow/actions/workflows/ci.yml)
![.NET](https://img.shields.io/badge/.NET-9.0-512BD4)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-231F20)
![Confluent.Kafka](https://img.shields.io/badge/Confluent.Kafka-2.16-00A3E0)
![Docker](https://img.shields.io/badge/Docker%20Compose-ready-2496ED)
![Testes](https://img.shields.io/badge/testes-11%20passing-brightgreen)

---

## 🎯 Qual é a finalidade?

Demonstrar, com um caso de negócio realista (criação de pedidos de e-commerce), o padrão
**event-driven / produtor-consumidor** e **por que o Kafka melhora o desempenho de uma API**.

O projeto mostra o cenário clássico de uma loja: quando um pedido é criado, vários serviços
precisam reagir — reservar estoque, mandar e-mail de confirmação, cobrar o pagamento. No jeito
tradicional, a API faz tudo isso **antes de responder**, e o cliente fica esperando. Com Kafka,
a API só **publica um evento e responde na hora**; os outros serviços reagem depois, em paralelo.

---

## 🧩 O problema que o Kafka resolve aqui

### ❌ Antes (síncrono / acoplado)

```
Cliente → [ POST /orders ] → reserva estoque (120ms)
                           → envia e-mail     (200ms)
                           → cobra pagamento  (180ms)
                           → responde ao cliente
Tempo de resposta ≈ 500ms+  (soma de TUDO, sequencial)
```

Problemas:
- A API fica **lenta** — o cliente paga pela soma de todos os passos.
- Se o serviço de e-mail estiver **fora do ar**, o pedido **falha** (acoplamento forte).
- Em pico de vendas, tudo compete pelos mesmos recursos → gargalo.

### ✅ Depois (assíncrono / desacoplado com Kafka)

```
Cliente → [ POST /orders ] → publica evento "OrderCreated" no Kafka → responde 202 (≈ alguns ms)

                         Kafka (tópico orders.created)
                                     │
               ┌─────────────────────┼─────────────────────┐
               ▼                     ▼                     ▼
      Inventory.Worker      Notification.Worker         Payment.Worker
      reserva estoque       envia e-mail                autoriza pagamento
```

Ganhos:
- **Latência da API despenca**: ela só serializa e publica o evento.
- **Resiliência**: se um worker cair, o evento fica guardado no Kafka e é processado quando
  ele voltar — o pedido **não se perde**.
- **Escala independente**: posso subir 5 instâncias do worker de estoque sem mexer na API.
- **Extensível**: o `Payment.Worker` foi adicionado depois, assinando o mesmo tópico —
  **a API não mudou uma linha**. É a prova prática do desacoplamento.

### 📊 Comparação de latência (medida neste projeto)

| Caminho | Endpoint | O que o cliente espera | Latência |
|---|---|---|---|
| **Síncrono** (antigo) | `POST /orders/sync` | estoque + e-mail + pagamento | **~520 ms** |
| **Event-driven** (Kafka) | `POST /orders` | só publicar o evento | **poucos ms** |

> O endpoint `/orders/sync` existe **de propósito**, só para comparação: ele faz o trabalho
> inline (`Task.Delay` simulando 120+200+180ms). O `/orders` publica no Kafka e devolve 202 na hora.
> **O ponto-chave:** no caminho síncrono, a latência da API **cresce** conforme você adiciona
> etapas; no event-driven, ela permanece praticamente constante, porque o trabalho sai do
> caminho da requisição.

---

## 🏗️ Arquitetura

![Arquitetura event-driven do OrderFlow](docs/arquitetura.png)

<details>
<summary>Ver como diagrama Mermaid</summary>

```mermaid
flowchart LR
    Client([Cliente / HTTP]) -->|POST /orders| API[OrderFlow.Api<br/>Producer]
    API -->|publica OrderCreated| Topic[(Kafka<br/>tópico: orders.created)]
    API -.->|202 Accepted na hora| Client

    Topic -->|grupo: inventory-service| Inv[OrderFlow.Inventory.Worker<br/>reserva estoque]
    Topic -->|grupo: notification-service| Not[OrderFlow.Notification.Worker<br/>envia e-mail]
    Topic -->|grupo: payment-service| Pay[OrderFlow.Payment.Worker<br/>autoriza pagamento]

    Inv -.->|falhou N vezes| DLT[(orders.created.DLT<br/>Dead Letter Topic)]
    Not -.-> DLT
    Pay -.-> DLT
```

</details>

Cada worker usa um **grupo de consumidores diferente**, então **os três recebem uma cópia de
cada pedido** (fan-out). Se eu rodar duas instâncias do *mesmo* worker (mesmo grupo), o Kafka
divide as mensagens entre elas (escala horizontal). Mensagens que falham repetidamente vão
para o **Dead Letter Topic** em vez de travar a fila.

---

## 📁 Estrutura do projeto

```
orderflow/
├─ docker-compose.yml              # Kafka (KRaft) + Kafka UI
├─ requests.http                   # requisições de exemplo
├─ OrderFlow.sln
├─ src/
│  ├─ OrderFlow.Contracts/         # Eventos compartilhados (OrderCreated) e nomes de tópicos
│  ├─ OrderFlow.Messaging/         # Wrapper reutilizável: produtor + base de consumidor
│  ├─ OrderFlow.Api/               # PRODUCER — recebe o pedido e publica o evento
│  ├─ OrderFlow.Inventory.Worker/  # CONSUMER — reserva estoque (grupo inventory-service)
│  ├─ OrderFlow.Notification.Worker/ # CONSUMER — envia e-mail (grupo notification-service)
│  └─ OrderFlow.Payment.Worker/    # CONSUMER — autoriza pagamento (grupo payment-service)
└─ tests/
   └─ OrderFlow.UnitTests/         # Testes de validação, cálculo e idempotência (xUnit)
```

---

## 🚀 Como rodar

### Pré-requisitos
- [.NET SDK 9](https://dotnet.microsoft.com/download)
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (para subir o Kafka)

### 1) Suba o Kafka + a UI
```bash
docker compose up -d
```
- Broker Kafka em `localhost:9092`
- Kafka UI em **http://localhost:8080** (veja o tópico e as mensagens pela interface)

### 2) Rode a API e os workers (4 terminais)
```bash
dotnet run --project src/OrderFlow.Api
```
```bash
dotnet run --project src/OrderFlow.Inventory.Worker
```
```bash
dotnet run --project src/OrderFlow.Notification.Worker
```
```bash
dotnet run --project src/OrderFlow.Payment.Worker
```

### 3) Crie um pedido
Use o arquivo [`requests.http`](requests.http) (VS / VS Code / Rider) ou o `curl`:
```bash
curl -X POST http://localhost:5080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerEmail": "leonardo@example.com",
    "items": [
      { "sku": "TENIS-001", "name": "Tênis Runner", "quantity": 1, "unitPrice": 299.90 }
    ]
  }'
```
A API responde **na hora** com `202 Accepted`. Nos terminais dos workers você verá os logs
📦 (estoque), ✉️ (e-mail) e 💳 (pagamento) processando o mesmo pedido, **em paralelo**.

> Comparar? Chame `POST /orders/sync` e veja o `elapsedMs` — o jeito antigo, lento.

### 4) Rode os testes (não precisa de Docker/Kafka)
```bash
dotnet test
```

---

## 🔑 Conceitos de Kafka demonstrados

| Conceito | Onde aparece no código | Por quê |
|---|---|---|
| **Tópico** | `Topics.OrdersCreated` = `orders.created` | canal onde os eventos de pedido vivem |
| **Producer** | `KafkaEventProducer` | a API publica eventos |
| **Chave (key)** | `OrderId` como chave da mensagem | garante **ordem por pedido** (mesma partição) |
| **Consumer Group** | `inventory-service`, `notification-service`, `payment-service` | **fan-out**: cada serviço recebe tudo |
| **Offset + commit manual** | `EnableAutoCommit=false` + `Commit()` após processar | entrega **at-least-once** (não perde evento) |
| **Idempotência no produtor** | `EnableIdempotence=true`, `Acks.All` | escrita confiável, sem duplicar, mantendo ordem |
| **Idempotência no consumidor** | `IIdempotencyStore` (checa antes, marca depois) | reprocessar o mesmo pedido **não** gera efeito duplicado |
| **Retry + backoff** | `MaxDeliveryAttempts` no `KafkaConsumerBackgroundService<T>` | tenta de novo antes de desistir |
| **Dead Letter Topic** | `orders.created.DLT` (com headers do erro) | mensagem "envenenada" sai da fila sem travá-la |
| **BackgroundService** | `KafkaConsumerBackgroundService<T>` | workers como *hosted services* do .NET |

---

## 🧠 Decisões de design

- **`OrderFlow.Messaging` separado**: a mecânica do Kafka fica num só lugar, reutilizável.
  A API e os workers não repetem configuração nem conhecem detalhes do Confluent.Kafka.
- **Contratos num projeto próprio** (`OrderFlow.Contracts`): produtor e consumidores
  compartilham exatamente o mesmo formato de evento — sem "contrato implícito".
- **Producer como Singleton**: o `IProducer` é thread-safe e caro de criar; um por requisição
  seria desperdício.
- **Commit só após processar**: priorizamos **não perder** eventos (at-least-once). Como
  consequência, o handler precisa ser **idempotente** — por isso o `IIdempotencyStore`.

---

## 🛡️ Confiabilidade (o que acontece quando dá errado)

A base `KafkaConsumerBackgroundService<T>` trata os três problemas clássicos de um consumidor:

1. **Duplicatas** → antes de processar, consulta o `IIdempotencyStore`; se o pedido já foi
   processado, pula e confirma o offset. Depois do sucesso, marca a chave.
   *(Implementação em memória no demo; em produção use Redis/DB.)*
2. **Falhas temporárias** → repete `HandleAsync` até `MaxDeliveryAttempts` vezes, com
   **backoff crescente** entre as tentativas.
3. **Mensagens "envenenadas"** → se todas as tentativas falham, a mensagem vai para o
   **Dead Letter Topic** (`orders.created.DLT`) com headers do erro (`x-exception`,
   `x-original-topic`, `x-failed-at`), **sem travar** a partição para os próximos pedidos.

---

## 🔭 Como evoluir este projeto

Já implementado neste repositório: ✅ Payment.Worker · ✅ idempotência no consumidor ·
✅ retry/backoff · ✅ Dead Letter Topic · ✅ testes unitários.

Próximos passos (ótimos para continuar o portfólio):

1. **Idempotência durável**: trocar o store em memória por **Redis/DB**, compartilhado entre instâncias.
2. **Schema Registry (Avro/Protobuf)**: versionar os eventos de forma forte, em vez de JSON cru.
3. **Persistência + Transactional Outbox**: a API salva o pedido no **Postgres** e publica o
   evento na mesma transação lógica, garantindo consistência.
4. **Observabilidade**: OpenTelemetry + Grafana/Jaeger para rastrear a jornada do evento ponta a ponta.
5. **Testes de integração**: `Testcontainers` para subir um Kafka efêmero e testar
   produtor/consumidor de verdade.
6. **CI**: GitHub Actions rodando `dotnet build` + `dotnet test` a cada push.

---

## 🛠️ Stack

- **.NET 9** (Minimal API + Worker Service / `BackgroundService`)
- **Apache Kafka** em modo **KRaft** (sem Zookeeper)
- **[Confluent.Kafka](https://github.com/confluentinc/confluent-kafka-dotnet)** 2.16
- **Docker Compose** + **Kafka UI** (kafbat)

---

*Projeto de portfólio — foco em arquitetura event-driven e ganho de desempenho de API com mensageria.*
