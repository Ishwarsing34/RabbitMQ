const amqp = require("amqplib");

async function consumer() {
    const connection = await amqp.connect(
        "amqp://localhost:5672"
    );

    const channel = await connection.createChannel();

    const exchange = "topic_events";

    const queueName = process.argv[2] || "order_events_queue";

    const bindingKey = process.argv[3] || "order.#";

    // Declare topic exchange
    await channel.assertExchange(exchange, "topic", {
        durable: true
    });

    // Declare queue
    const queue = await channel.assertQueue(queueName, {
        durable: true
    });

    // Bind queue using pattern
    await channel.bindQueue(
        queue.queue,
        exchange,
        bindingKey
    );

    console.log(`Queue: ${queueName}`);
    console.log(`Listening for: ${bindingKey}`);

    // Consume messages
    await channel.consume(queue.queue, (msg) => {
        if (!msg) return;

        console.log(
            `Received [${msg.fields.routingKey}]:`,
            msg.content.toString()
        );

        channel.ack(msg);

    }, {
        noAck: false
    });
}

consumer().catch(console.error);