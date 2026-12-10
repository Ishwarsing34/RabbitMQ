# RabbitMQ

RabbitMQ is an open-source message broker (aka message queue).
It helps different parts of a system communicate asynchronously
and decouple producers and consumers.
=========================================

=====Think of it as a post office====

You (Producer) put a letter (Message) into the postbox (Queue)

RabbitMQ (Post Office) ensures it's delivered

Someone else (Consumer) picks it up when ready



==========================================

Main job: Receive messages, route them, store them
temporarily, and deliver them to consumers reliably.

==========================================



# Why do we need RabbitMQ?

Let's take an example:
You place an order on Amazon.

The app needs to:

Confirm order via email
Update inventory
Charge payment
Notify delivery service

Doing all this synchronously (in one request)
would be slow and error-prone.

Instead, the Order Service publishes events
("Order Placed") to RabbitMQ.
Other services (Email, Inventory, Payment, Delivery)
consume the message asynchronously.

If any service is down, RabbitMQ keeps the message safe.



# Benefits

Decoupling (services don't depend directly)

Scalability (add more consumers easily)

Reliability (messages persist even if services crash)

Asynchronous processing

Load balancing

Retry and Dead-lettering Support




# Core Components

1. Producer

Sends (publishes) messages to an Exchange.
It never sends messages directly to a queue.
Instead, it always sends to an Exchange -
because the exchange decides where the message should go.
Technical Behavior
-> Opens a connection and a channel with RabbitMQ.
-> Publishes a message with:
Exchange name
Routing key
Message body (payload)
Properties (headers, persistence flag, priority, etc.)
every message sent by a producer reaches the
exchange in binary form,
The client library transmits messages as binary
(because AMQP is a binary protocol).
But it's the developer's responsibility to serialize
structured data into bytes before sending.


# Responsibilities

Example
--------
channel.publish('orders _. exchange', 'order.created',
Buffer.from(JSON.stringify({
orderId: 101,
user: 'Aniket'
3)), { persistent: true 3);
Serialize data (e.g. JSON)
Define routing key
Ensure persistence and delivery
confirmations


Serialize data (e.g. JSON)
Define routing key
Ensure persistence and delivery
confirmations


2. Exchange + the message router

The Exchange is the brain of RabbitMQ's routing system.
It decides how messages flow from producers to
one or more queues.

When a message arrives, the exchange looks at its type
and bindings to decide which queues should receive the message.

# Responsibilities

Receive messages from producers

Match routing keys against bindings

Route copies of messages into the correct queues


## Main Exchange Types in RabbitMQ

| Type    | Routing Logic                         | Use Case                                      |
|---------|---------------------------------------|-----------------------------------------------|
| Direct  | Exact routing key match               | Logs, targeted routing                        |
| Fanout  | Broadcasts to all bound queues        | Notifications, broadcasts                     |
| Topic   | Pattern-based routing                 | Multi-service routing (`*.created`, `india.*`) |
| Headers | Routing based on message headers      | Advanced filtering                            |





3. Queue - the message buffer

A Queue is a storage unit that holds messages
until they're consumed.
Think of it as a FIFO (first-in, first-out) message buffer.
Messages stay in the queue until:
-> A consumer retrieves and acknowledges them
-> The message expires (TTL)
-> The queue is deleted



Responsibilities
-----------------------
-> Hold messages safely until processed
-> Manage message order and delivery
-> Support reliability (ack, persistence, DLQ)
-> Support scaling (multiple consumers)


Queue Declaration
------------------
await channel.assertQueue(
'orderQueue', €
durable: true,
exclusive: false,
autoDelete: false,
arguments: 13
3);

## Key Queue Properties in RabbitMQ

| Property    | Description                                      |
|-------------|--------------------------------------------------|
| Durable     | Queue survives broker restarts                   |
| Exclusive   | Queue is restricted to a single connection       |
| Auto-delete | Deleted after its last consumer disconnects      |
| TTL         | Controls message or queue expiration             |
| DLX         | Routes dead-lettered messages to another exchange |
| Lazy Mode   | Legacy feature for storing messages on disk      |




# Queue Types (Special Behavior Queues)

RabbitMQ doesn't have "named types" like "direct queue" or "topic queue" -
the exchange defines routing,
but queue types here mean specialized behavior queues based on their arguments.

Let's explore the most important ones

1. Standard Queue (Default)
-------------------------

The most common queue type.

FIFO (First-In-First-Out) order is preserved (except when using priority).

Messages stored in memory or disk (depending on mode).

Can have multiple consumers (for load balancing).
Use case: General background jobs, microservices messaging.

Setup:

2. Priority Queue
--------------------
Messages can have a priority level (integer).

Higher-priority messages are delivered first, even if others arrived earlier.

await channel.assertQueue('priorityQueue', {
arguments: { 'x-max-priority': 10 }
});

Producer:
channel.sendToQueue('priorityQueue',
Buffer.from('Urgent task'),
{ priority: 8 });

Use case: Payment alerts, urgent notifications, critical updates.





3. Dead Letter Queue (DLQ)

Stores failed messages that couldn't be processed
Successfully.

Typically connected via a Dead Letter Exchange (DLX).
await channel.assertQueue('mainQueue', {
arguments: {
'x-dead-letter-exchange': 'dlx_exchange'
'x-dead-letter-routing-key': 'dead.msg'
} } )



await channel.assertQueue('dlqQueue');
await channel.bindQueue('dlqQueue', 'dlx_exchange'
'dead.msg');

Use case: Error handling, retries, message auditing.

4. Lazy Queue

Stores messages on disk immediately instead of memory.

Reduces RAM usage when message volume is high.

Slightly slower, but very memory efficient.
await channel.assertQueue('lazyQueue', {
arguments: { 'x-queue-mode': 'lazy' }
});

Use case: Large queues, background workloads,
high backlog systems.

5. TTL Queue (Time-To-Live)

Messages automatically expire after a certain time.

await channel.assertQueue('ttlQueue', {
arguments: { 'x-message-ttl': 10000 } // 10 seconds
});

Use case: Temporary notifications, caching, expiring tasks.

6. Single Active Consumer Queue

Only one consumer is active at a time.
If it disconnects, another takes over.
Ensures message order and sequential processing.
await channel.assertQueue('sacQueue', {
arguments: { 'x-single-active-consumer': true }
});

Use case: Tasks that must be processed in strict order.



7. Stream Queue (Newer Feature)

Hybrid between queue and Kafka topic.

Messages are retained for a configurable time
(like Kafka).

Consumers can replay messages by offset.
Use case: Event streaming, audit logging, replayable
systems.




# BINDING - the connection between exchange and queue

A Binding is the rule that connects an exchange
to a queue.
It defines which messages go into which queue,
based on routing keys or headers.

Without bindings, exchanges can't route anything
- they'd just drop messages.

Example
channel.bindQueue('emailQueue', 'order_exchange',
'order.email');
Whenever a producer sends a message to
exchange order_exchange with routing key order.email,

It will be routed to emailQueue.

You can have:
One exchange bound to many queues
One queue bound to many exchanges
Multiple bindings for flexible routing

Example:
Exchange: order_events
(key: order.created) -> Queue: inventory
(key: order.created) -> Queue: email


3. consumer

## RabbitMQ Consumer

A consumer is an application or service that receives
messages from a RabbitMQ queue and processes them.

### Consumer Operations

| Operation | Description |
|-----------|-------------|
| channel.consume() | Subscribe to a queue |
| channel.ack(msg) | Acknowledge successful processing |
| channel.nack(msg, false, true) | Reject and requeue message |
| channel.nack(msg, false, false) | Reject without requeue |
| Consumer crash before ACK | Unacknowledged messages are requeued when the channel or connection closes |
| noAck: true | Automatic acknowledgement |
| noAck: false | Manual acknowledgement |
| channel.prefetch(n) | Limit outstanding unacknowledged deliveries |

### Consumer Responsibilities

- Receive and process messages.
- Send ACK after successful processing.
- Send NACK when processing fails.
- Handle retries and dead-letter queues.
- Ensure idempotent processing.
- Scale horizontally for parallel processing.
- Control workload using prefetch.





# RabbitMQ — Virtual Host and Message Structure

## 1. Virtual Host (vHost)

A virtual host is a logical namespace inside a RabbitMQ
broker that provides isolation between applications,
environments and tenants.

- Similar to databases inside a DBMS.
- Similar conceptually to Kubernetes namespaces.
- Each vHost has its own exchanges, queues and bindings.
- Each vHost has independent access permissions.
- The default virtual host is `/`.
- Multiple virtual hosts can exist inside one broker.
- Different vHosts can have queues with identical names.
- Virtual hosts provide logical, not physical, isolation.

## 2. Virtual Host Architecture

```text
RabbitMQ Broker
    |
    |-- Virtual Host: /dev
    |       |-- Exchanges
    |       |-- Queues
    |       |-- Bindings
    |       |-- Permissions
    |
    |-- Virtual Host: /test
    |       |-- Exchanges
    |       |-- Queues
    |       |-- Bindings
    |       |-- Permissions
    |
    |-- Virtual Host: /prod
            |-- Exchanges
            |-- Queues
            |-- Bindings
            |-- Permissions
```

## 3. Benefits of Virtual Hosts

- Application isolation.
- Environment separation.
- Multi-tenant architecture.
- Independent access permissions.
- Avoiding naming conflicts.
- Sharing RabbitMQ infrastructure.

Virtual hosts still share the broker's CPU, RAM and disk.

## 4. Virtual Host Commands

```bash
# Create virtual hosts
rabbitmqctl add_vhost /dev
rabbitmqctl add_vhost /prod

# List virtual hosts
rabbitmqctl list_vhosts

# Grant permissions to an existing user
rabbitmqctl set_permissions -p /dev dev_user ".*" ".*" ".*"
```

## 5. Virtual Host Permissions

| Permission | Description |
|------------|-------------|
| Configure | Declare or delete messaging resources |
| Write | Publish messages and applicable binding operations |
| Read | Consume messages and applicable binding operations |

## 6. Connecting to a Virtual Host

```javascript
const amqp = require("amqplib");

const connection = await amqp.connect({
    protocol: "amqp",
    hostname: "localhost",
    port: 5672,
    username: "dev_user",
    password: process.env.RABBITMQ_PASSWORD,
    vhost: "/dev"
});

const channel = await connection.createChannel();
```

### Connection URL

```text
amqp://username:password@localhost:5672/%2Fdev
```

- One connection belongs to one virtual host.
- All channels inside that connection use the same vHost.
- Different virtual hosts require separate connections.

## 7. Isolation Mechanisms in Different Technologies

| Technology | Isolation Mechanism |
|------------|---------------------|
| PostgreSQL | Database |
| MongoDB | Database |
| Kubernetes | Namespace |
| RabbitMQ | Virtual Host |

## 8. RabbitMQ Message Structure

A RabbitMQ message consists of two major parts:

1. Payload (Body)
2. Metadata (Properties)

### Payload

The actual data that the producer sends and the
consumer processes.

Example:

```json
{
    "orderId": 123,
    "amount": 1500,
    "userId": 456
}
```

RabbitMQ treats the message body as bytes.

The producer serializes the data and the consumer
deserializes it.

### Metadata

Additional information about the message.

Example:

```json
{
    "contentType": "application/json",
    "deliveryMode": 2,
    "messageId": "MSG101",
    "headers": {
        "region": "india"
    }
}
```

## 9. Important Message Properties

| Property | Description |
|----------|-------------|
| contentType | Format of the payload |
| contentEncoding | Encoding of the payload |
| deliveryMode | Message persistence configuration |
| messageId | Application-defined message identifier |
| correlationId | Associates related requests and responses |
| replyTo | Destination for response messages |
| timestamp | Message creation timestamp |
| expiration | Message TTL in milliseconds |
| priority | Message priority |
| headers | Custom metadata |
| type | Application-defined message type |
| appId | Publishing application identifier |

## 10. Delivery Mode

| Delivery Mode | Description |
|---------------|-------------|
| 1 | Non-persistent message |
| 2 | Persistent message |

In amqplib:

```javascript
{
    persistent: true
}
```

For reliable message persistence, use durable queues,
persistent messages and publisher confirms.

## 11. Message ID

A message ID identifies a particular message.

```javascript
{
    messageId: "MSG101"
}
```

Used for:

- Idempotency.
- Duplicate detection.
- Message tracking.
- Debugging.

RabbitMQ does not automatically deduplicate messages
based on messageId.

## 12. Correlation ID

Used to associate related requests and responses.

```javascript
{
    correlationId: "REQ101"
}
```

Useful for:

- RPC communication.
- Request-response workflows.
- Distributed tracing and debugging.

## 13. Headers

Custom metadata attached to a message.

```javascript
{
    headers: {
        region: "india",
        plan: "premium",
        fileType: "pdf"
    }
}
```

Headers can be used by Headers Exchanges for routing.

## 14. Priority

Allows higher-priority waiting messages to be delivered
before lower-priority messages when supported by the queue.

```javascript
await channel.assertQueue("task_queue", {
    durable: true,
    arguments: {
        "x-max-priority": 10
    }
});
```

Publish a priority message:

```javascript
channel.sendToQueue(
    "task_queue",
    Buffer.from("Important task"),
    {
        priority: 5
    }
);
```

Priority does not interrupt messages already being processed.

## 15. Publishing a Message with Metadata

```javascript
const { randomUUID } = require("node:crypto");

const order = {
    orderId: 123,
    amount: 1500
};

channel.sendToQueue(
    "order_queue",

    // Payload
    Buffer.from(JSON.stringify(order)),

    // Metadata
    {
        contentType: "application/json",
        persistent: true,
        messageId: randomUUID(),
        correlationId: "REQ101",
        timestamp: Math.floor(Date.now() / 1000),
        expiration: "60000",
        type: "order.created",
        appId: "order-service",

        headers: {
            region: "india",
            plan: "premium"
        }
    }
);
```

## 16. Accessing Message Data in Consumer

```javascript
channel.consume("order_queue", (msg) => {
    if (!msg) return;

    const order = JSON.parse(msg.content.toString());

    console.log(order);

    console.log(msg.properties.messageId);
    console.log(msg.properties.correlationId);
    console.log(msg.properties.headers);

    console.log(msg.fields.routingKey);
    console.log(msg.fields.redelivered);

    channel.ack(msg);
});
```

## 17. Message Objects in amqplib

| Object | Description |
|--------|-------------|
| msg.content | Actual message payload |
| msg.properties | Message metadata |
| msg.fields | RabbitMQ delivery information |

## 18. Complete RabbitMQ Message Flow

```text
Producer
    |
TCP Connection + AMQP Channel
    |
RabbitMQ Broker
    |
Virtual Host
    |
Exchange
    |
Binding
    |
Queue
    |
Consumer Connection + Channel
    |
Consumer
    |
    |-- Success --> ACK
    |
    |-- Failure --> NACK
                      |
                      |-- Requeue
                      |-- DLX --> DLQ
                      |-- Discard if no DLX
```

## 19. RabbitMQ Components Summary

| Component | Responsibility |
|-----------|----------------|
| Broker | RabbitMQ server |
| Virtual Host | Logical isolation |
| Connection | Actual TCP connection |
| Channel | Lightweight virtual communication path |
| Producer | Publishes messages |
| Exchange | Routes messages |
| Binding | Defines routing rules |
| Routing Key | Helps determine message destination |
| Queue | Stores pending messages |
| Payload | Actual message data |
| Metadata | Additional message information |
| Consumer | Processes messages |
| ACK | Confirms successful processing |
| NACK | Rejects a message |
| DLX | Routes dead-lettered messages |
| DLQ | Stores dead-lettered messages |
| TTL | Controls expiration |
| Prefetch | Limits unacknowledged deliveries |
| Idempotency | Prevents duplicate side effects |

## Key Takeaways

- Virtual hosts isolate applications logically.
- One RabbitMQ broker can contain multiple virtual hosts.
- One connection belongs to one virtual host.
- One connection can contain multiple channels.
- A message contains a payload and metadata.
- Payload contains the actual data.
- Metadata describes or identifies the message.
- Message IDs help implement idempotency.
- Correlation IDs associate requests and responses.
- Headers enable metadata-based routing.
- Persistent messages improve reliability when combined
  with durable queues and publisher confirms.



# AMQP (Advanced Message Queuing Protocol)

## What is AMQP?

AMQP stands for Advanced Message Queuing Protocol.

It is a standard communication protocol that defines
how producers, message brokers, and consumers
communicate with each other.

Just like HTTP defines how clients communicate with
web servers, AMQP defines how applications communicate
with message brokers.

## AMQP vs RabbitMQ

- AMQP: Communication protocol (set of rules).
- RabbitMQ: Message broker implementing AMQP.
- amqplib: Node.js client library for AMQP 0-9-1.

AMQP is a protocol, not a message broker.

## Message Flow

Producer
    |
    | AMQP over TCP
    v
RabbitMQ
    |
    Exchange
    |
    Queue
    |
    | AMQP over TCP
    v
Consumer

## Layers of AMQP

| Layer | Purpose |
|-------|---------|
| Connection Layer | TCP connection and authentication |
| Session Layer | Managing virtual channels |
| Messaging Layer | Publishing, routing, consuming and acknowledging messages |

These are conceptual layers for understanding AMQP.

### 1. Connection Layer

Responsible for:

- Establishing TCP connections
- Client authentication
- Connection negotiation
- Heartbeats
- Closing connections

Example:

```javascript
const amqp = require("amqplib");

const connection = await amqp.connect(
  "amqp://localhost:5672"
);
```

Default ports:

- 5672: AMQP
- 5671: AMQP over TLS
- 15672: RabbitMQ Management UI (HTTP)

### 2. Session Layer (Channels)

Responsible for managing virtual channels inside
a single TCP connection.

```javascript
const channel1 = await connection.createChannel();
const channel2 = await connection.createChannel();
const channel3 = await connection.createChannel();
```

Architecture:

TCP Connection
    |
    |-- Channel 1 (Orders)
    |-- Channel 2 (Payments)
    |-- Channel 3 (Emails)

Benefits:

- Avoids creating multiple TCP connections
- Reduces memory consumption
- Reduces connection overhead
- Supports independent messaging operations
- Channels are lightweight compared to TCP connections

### 3. Messaging Layer

Responsible for actual messaging operations.

- Declaring exchanges
- Declaring queues
- Creating bindings
- Publishing messages
- Routing messages
- Consuming messages
- Message acknowledgements
- Message rejection

Example:

```javascript
await channel.assertQueue("orders");

channel.sendToQueue(
  "orders",
  Buffer.from("New order received")
);

channel.consume("orders", (msg) => {
  console.log(msg.content.toString());
  channel.ack(msg);
});
```

## Exchange Types in AMQP 0-9-1

| Exchange | Routing mechanism |
|----------|-------------------|
| Direct | Exact routing key matching |
| Fanout | Broadcast to all bound queues |
| Topic | Pattern-based routing key matching |
| Headers | Message header matching |

## AMQP Features

- Asynchronous communication
- Message routing
- Message acknowledgements
- Publisher confirms
- Reliable messaging when properly configured
- Authentication
- Flow control
- Channel multiplexing

## AMQP Versions

- AMQP 0-9-1: Used by the Node.js amqplib library.
- AMQP 1.0: A different standardized messaging model.

## Complete Communication Flow

1. Producer establishes a TCP connection.
2. Producer authenticates with RabbitMQ.
3. Producer creates a channel.
4. Producer declares exchanges and queues.
5. Producer publishes a message.
6. Exchange routes the message to a queue.
7. RabbitMQ delivers the message to a consumer.
8. Consumer processes the message.
9. Consumer acknowledges successful processing.

## Key Takeaways

- AMQP is a communication protocol.
- RabbitMQ is a message broker.
- TCP provides the underlying transport.
- Channels are lightweight virtual connections.
- Multiple channels can share one TCP connection.
- Exchanges determine message routing.
- Queues hold messages until delivery.
- Acknowledgements confirm consumer processing.
- Publisher confirms indicate broker acceptance.


## SPOF in RabbitMQ

SPOF stands for Single Point of Failure.

A standalone RabbitMQ node is a SPOF because if the
node crashes, producers and consumers lose access
to the message broker.

### Solutions

1. RabbitMQ Clustering
   - Connect multiple RabbitMQ nodes.
   - Share broker metadata across nodes.
   - Clustering alone does not replicate queue messages.

2. Quorum Queues
   - Replicate queue data across multiple nodes.
   - Use the Raft consensus algorithm.
   - Support automatic leader election.
   - Require a majority of replicas to operate.
   - Three replicas tolerate one node failure.

3. Mirrored Queues
   - Legacy classic queue replication mechanism.
   - Removed in RabbitMQ 4.0.
   - Use quorum queues instead.

4. Federation
   - Connect independent RabbitMQ brokers or clusters.
   - Useful for geographically distributed systems.

5. Shovel
   - Transfers messages from a source queue to
     a configured destination.
   - Useful for migration and message forwarding.

### Quorum Queue Declaration

```javascript
await channel.assertQueue("production_tasks", {
    durable: true,
    arguments: {
        "x-queue-type": "quorum"
    }
});
```

## Performance and Scalability

RabbitMQ performance depends on:

- Hardware
- Message size
- Queue type
- Message persistence
- Acknowledgements
- Replication
- Network latency
- Consumer processing speed

### Ways to Scale RabbitMQ

#### 1. Horizontal Scaling

Add more RabbitMQ nodes to distribute broker workloads.

Adding nodes does not automatically increase the
throughput of a single queue proportionally.

#### 2. Queue Sharding

Divide messages among multiple queues.

Example:

- document_queue_0
- document_queue_1
- document_queue_2

Shard selection:

```javascript
const shard = userId % totalShards;
```

#### 3. Consumer Scaling

Add more consumers to process messages concurrently.

Multiple consumers on the same queue follow the
competing consumers pattern.

Kubernetes scaling:

```bash
kubectl scale deployment rag-worker --replicas=10
```

KEDA can automatically scale consumer replicas based
on RabbitMQ queue metrics.

## RabbitMQ vs Kafka

| Feature | RabbitMQ | Kafka |
|---------|----------|-------|
| Architecture | Message broker | Distributed event log |
| Use case | Task processing | Event streaming |
| Message replay | Limited | Supported |
| Complex routing | Supported | More limited |
| Priority queues | Supported | Not native |

## Production Best Practices

- Use quorum queues for high availability.
- Distribute replicas across failure domains.
- Use durable queues and persistent messages.
- Enable publisher confirms.
- Use manual consumer acknowledgements.
- Implement connection recovery.
- Implement retries and dead-letter queues.
- Make consumers idempotent.
- Monitor queue depth and processing latency.
- Scale consumers using Kubernetes and KEDA.
- Avoid a single load balancer becoming another SPOF.