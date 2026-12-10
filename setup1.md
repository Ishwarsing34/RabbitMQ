# RabbitMQ --- Setup and Run Guide

Run all commands from the RabbitMQ project root in VS Code PowerShell. Each consumer runs in its own terminal.

## 1. Project structure

``` text
RabbitMQ/
├── direct_exchange/    # producer.js, consumer.js
├── fanout_exchange/    # producer.js, consumer.js
├── topic_exchange/     # producer.js, consumer.js
├── headers_exchange/   # producer.js, consumer.js
├── priority_queue/     # producer.js, consumer.js
├── package.json
├── notes.md
└── setup.md
```

## 2. Setup RabbitMQ

Prerequisites: Node.js, npm and Docker Desktop (if using Docker).

``` powershell
npm install amqplib
```

If RabbitMQ is not already installed, start Docker Desktop and create a local container:

``` powershell
docker run -d --name rabbitmq -p 127.0.0.1:5672:5672 -p 127.0.0.1:15672:15672 rabbitmq:4-management
```

If the container already exists, use `docker start rabbitmq` instead. Replace `rabbitmq` with your actual container name if different. Wait until the broker is ready.

``` powershell
docker exec rabbitmq rabbitmq-diagnostics -q ping
```

-   AMQP: `amqp://localhost:5672`
-   Management dashboard: http://localhost:15672
-   Default local credentials: `guest` / `guest` (fresh default installation only).

The examples use CommonJS (`require`). If your package.json sets `"type": "module"`, use CommonJS configuration or adapt the imports.

## 3. Direct Exchange

Exact routing-key matching. Exchange: `logs_exchange`.

Start consumers first, in separate terminals.

**Terminal 1**

``` powershell
node direct_exchange/consumer.js info
```

**Terminal 2**

``` powershell
node direct_exchange/consumer.js warning
```

**Terminal 3**

``` powershell
node direct_exchange/consumer.js error
```

**Terminal 4 --- Producer**

``` powershell
node direct_exchange/producer.js info "Server started"
node direct_exchange/producer.js warning "High memory usage"
node direct_exchange/producer.js error "Database connection failed"
```

  Routing key   Destination queue
  ------------- -------------------
  info          info_queue
  warning       warning_queue
  error         error_queue

Each consumer receives only its matching message. Stop consumers with Ctrl+C when finished.

## 4. Fanout Exchange

Broadcasts to every bound queue. Exchange: `order_events`.

**Terminal 1**

``` powershell
node fanout_exchange/consumer.js email
```

**Terminal 2**

``` powershell
node fanout_exchange/consumer.js inventory
```

**Terminal 3**

``` powershell
node fanout_exchange/consumer.js analytics
```

**Terminal 4 --- Producer**

``` powershell
node fanout_exchange/producer.js
```

Expected: `email_queue`, `inventory_queue` and `analytics_queue` each receive the same order (orderId 101, Laptop, amount 50000). Stop consumers when finished.

## 5. Topic Exchange

Pattern-based routing. Exchange: `topic_events`. `*` matches exactly one word; `#` matches zero or more words.

**Terminal 1 --- Order service**

``` powershell
node topic_exchange/consumer.js order_events_queue "order.#"
```

**Terminal 2 --- Audit service**

``` powershell
node topic_exchange/consumer.js created_events_queue "*.created"
```

**Terminal 3 --- Payment service**

``` powershell
node topic_exchange/consumer.js payment_events_queue "payment.#"
```

**Terminal 4 --- Producer**

``` powershell
node topic_exchange/producer.js order.created "New order"
node topic_exchange/producer.js order.cancelled "Order cancelled"
node topic_exchange/producer.js payment.created "Payment initiated"
node topic_exchange/producer.js payment.failed "Payment failed"
node topic_exchange/producer.js order.created.india "Indian order"
```

  Routing key           Order   Audit   Payment
  --------------------- ------- ------- ---------
  order.created         Yes     Yes     No
  order.cancelled       Yes     No      No
  payment.created       No      Yes     Yes
  payment.failed        No      No      Yes
  order.created.india   Yes     No      No

Stop consumers when finished.

## 6. Headers Exchange

Routes by message headers. Exchange: `document_headers`. `all` means AND; `any` means OR.

**Terminal 1 --- India AND PDF**

``` powershell
node headers_exchange/consumer.js india_pdf_queue all india pdf
```

**Terminal 2 --- India OR PDF**

``` powershell
node headers_exchange/consumer.js india_or_pdf_queue any india pdf
```

**Terminal 3 --- USA AND PDF**

``` powershell
node headers_exchange/consumer.js usa_pdf_queue all usa pdf
```

**Terminal 4 --- Producer**

``` powershell
node headers_exchange/producer.js india pdf
node headers_exchange/producer.js india csv
node headers_exchange/producer.js usa pdf
node headers_exchange/producer.js usa csv
```

  Region   File type   India AND PDF   India OR PDF   USA AND PDF
  -------- ----------- --------------- -------------- -------------
  india    pdf         Yes             Yes            No
  india    csv         No              Yes            No
  usa      pdf         No              Yes            Yes
  usa      csv         No              No             No

Stop consumers when finished.

## 7. Priority Queue

Queue: `priority_tasks`. Classic queue with `x-max-priority: 10` and consumer `prefetch(1)`.

Unlike the exchange examples, **start the producer first**. Ensure no consumer is running and the queue is empty before the test.

**Terminal 1 --- Producer**

``` powershell
node priority_queue/producer.js "Free user task" 1
node priority_queue/producer.js "Standard user task" 3
node priority_queue/producer.js "Enterprise user task" 10
node priority_queue/producer.js "Premium user task" 5
```

**Terminal 2 --- Consumer** (after all four publishes finish)

``` powershell
node priority_queue/consumer.js
```

Expected processing order:

``` text
Enterprise user task | Priority: 10
Premium user task    | Priority: 5
Standard user task   | Priority: 3
Free user task       | Priority: 1
```

Priority applies to waiting messages, not tasks already delivered. The consumer simulates two seconds of work per message.

## 8. Verify and troubleshoot

Open http://localhost:15672 to inspect Connections, Channels, Exchanges, and Queues and Streams.

``` powershell
docker ps
docker ps -a
docker logs rabbitmq
```

  -----------------------------------------------------------------------------------------------------------
  Problem                                  Solution
  ---------------------------------------- ------------------------------------------------------------------
  ECONNREFUSED                             Start RabbitMQ and wait for readiness

  Cannot find module amqplib               Run npm install amqplib

  Cannot find producer.js or consumer.js   Run from the project root and check paths

  require is not defined                   Check CommonJS/ES module configuration

  ACCESS_REFUSED                           Check credentials and vHost permissions

  PRECONDITION_FAILED                      Check existing queue/exchange declaration properties

  No messages received                     Check bindings, headers, routing keys and consumer startup order

  Unexpected old messages                  Inspect existing queues and bindings in the dashboard

  Priority order unexpected                Publish all messages before starting the consumer
  -----------------------------------------------------------------------------------------------------------

Durable queues and bindings persist after consumers stop. Reusing a queue with a different binding may add another binding. For a clean local test, remove unwanted bindings or purge old messages only if you no longer need them. Purging deletes waiting messages; deleting a queue also removes its bindings. Do not do this to production queues.

## 9. Stop and restart

Press Ctrl+C in every running consumer terminal.

``` powershell
docker stop rabbitmq
```

To restart later:

``` powershell
docker start rabbitmq
```

Stopping the container does not delete it or reclaim its disk storage. Avoid removing the container if you want to retain its data.

## 10. Quick revision

  -----------------------------------------------------------------------------------------------
  Example                 Routing or delivery logic                Startup order
  ----------------------- ---------------------------------------- ------------------------------
  Direct                  Exact routing key                        Consumers first

  Fanout                  Broadcast to bound queues                Consumers first

  Topic                   Wildcard patterns                        Consumers first

  Headers                 Header conditions                        Consumers first

  Priority queue          Higher-priority waiting messages first   Producer first for this test
  -----------------------------------------------------------------------------------------------

These instructions match the JavaScript examples from the tutorial. They assume the same filenames, arguments and local broker configuration; the scripts have not been executed against your machine.
