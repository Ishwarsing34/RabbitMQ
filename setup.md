## Running Topic Exchange

A Topic Exchange routes messages based on pattern
matching between routing keys and binding keys.

### Wildcards

| Wildcard | Description |
|----------|-------------|
| * | Matches exactly one word |
| # | Matches zero or more words |
| . | Separates words |

### Folder Structure

```text
topic_exchange/
├── producer.js
└── consumer.js
```

### Prerequisites

- RabbitMQ running on localhost:5672.
- Node.js installed.
- amqplib installed.
- Run all commands from the RabbitMQ root directory.

### Start Consumers

Open three separate terminals.

#### Terminal 1 — Order Service

```bash
node topic_exchange/consumer.js order_events_queue "order.#"
```

#### Terminal 2 — Audit Service

```bash
node topic_exchange/consumer.js created_events_queue "*.created"
```

#### Terminal 3 — Payment Service

```bash
node topic_exchange/consumer.js payment_events_queue "payment.#"
```

### Start Producer

Open another terminal.

```bash
node topic_exchange/producer.js order.created "New order"

node topic_exchange/producer.js order.cancelled "Order cancelled"

node topic_exchange/producer.js payment.created "Payment initiated"

node topic_exchange/producer.js payment.failed "Payment failed"

node topic_exchange/producer.js order.created.india "Indian order"
```

### Routing Table

| Routing Key | Order Queue | Audit Queue | Payment Queue |
|-------------|-------------|-------------|---------------|
| order.created | Yes | Yes | No |
| order.cancelled | Yes | No | No |
| payment.created | No | Yes | Yes |
| payment.failed | No | No | Yes |
| order.created.india | Yes | No | No |
| user.deleted | No | No | No |

### Expected Output

Order Service:

```text
Received [order.created]: New order
Received [order.cancelled]: Order cancelled
Received [order.created.india]: Indian order
```

Audit Service:

```text
Received [order.created]: New order
Received [payment.created]: Payment initiated
```

Payment Service:

```text
Received [payment.created]: Payment initiated
Received [payment.failed]: Payment failed
```

### Test Unmatched Routing Key

```bash
node topic_exchange/producer.js user.deleted "User removed"
```

The message is discarded by default if no binding matches.

### RabbitMQ Management Dashboard

Open http://localhost:15672

Exchange name: topic_events

Exchange type: topic

Queues:

- order_events_queue
- created_events_queue
- payment_events_queue

### Exchange Comparison

| Feature | Direct | Fanout | Topic |
|---------|--------|--------|-------|
| Routing | Exact match | Broadcast | Pattern matching |
| Routing key | Used | Ignored | Used |
| Wildcards | No | No | Yes |
| Use case | Targeted routing | Broadcasting | Event-driven systems |

### Important Points

- Start consumers before producers.
- Topic Exchange supports wildcard-based routing.
- Multiple queues can match the same routing key.
- The * wildcard matches exactly one word.
- The # wildcard matches zero or more words.
- A binding key of # matches every routing key.
- Unmatched messages are discarded by default.
- Publisher confirms alone do not guarantee routing.
- Durable queues and bindings remain after consumers stop.
- Reusing a queue with a different binding adds another
  binding unless the previous binding is removed.

### Stop Consumers

Press Ctrl + C in each consumer terminal.

### Stop RabbitMQ

```bash
docker stop rabbitmq
```

### Restart RabbitMQ

```bash
docker start rabbitmq
```