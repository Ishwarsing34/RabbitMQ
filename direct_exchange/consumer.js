const amqp = require("amqplib");

async function consumer() {
    const connection = await amqp.connect(
        "amqp://localhost:5672"
    );

    const channel = await connection.createChannel();

    const exchange = "logs_exchange";
    const bindingKey = process.argv[2] || "info";

    // Declare exchange
    await channel.assertExchange(exchange, "direct", {
        durable: true
    });

    // Declare queue
    const queue = await channel.assertQueue(
        `${bindingKey}_queue`,
        { durable: true }
    );

    // Bind queue to exchange using binding key
    await channel.bindQueue(
        queue.queue,
        exchange,
        bindingKey
    );

    console.log(`Waiting for ${bindingKey} messages...`);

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