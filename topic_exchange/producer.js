const amqp = require("amqplib");

async function producer() {
    const connection = await amqp.connect(
        "amqp://localhost:5672"
    );

    const channel = await connection.createConfirmChannel();

    const exchange = "topic_events";

    // Declare topic exchange
    await channel.assertExchange(exchange, "topic", {
        durable: true
    });

    const routingKey = process.argv[2] || "order.created";

    const message = process.argv[3] || "New event";

    // Publish message
    channel.publish(
        exchange,
        routingKey,
        Buffer.from(message),
        {
            persistent: true
        }
    );

    await channel.waitForConfirms();

    console.log(`Published [${routingKey}]: ${message}`);

    await channel.close();
    await connection.close();
}

producer().catch(console.error);