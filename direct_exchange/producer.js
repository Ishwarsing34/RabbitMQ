const amqp = require("amqplib");

async function producer() {
    const connection = await amqp.connect(
        "amqp://localhost:5672"
    );

    const channel = await connection.createConfirmChannel();

    const exchange = "logs_exchange";

    // Declare a direct exchange
    await channel.assertExchange(exchange, "direct", {
        durable: true
    });

    const routingKey = process.argv[2] || "info";
    const message = process.argv[3] || "Application started";

    // Publish message to exchange
    channel.publish(
        exchange,
        routingKey,
        Buffer.from(message),
        { persistent: true }
    );

    await channel.waitForConfirms();

    console.log(`Sent [${routingKey}]: ${message}`);

    await channel.close();
    await connection.close();
}

producer().catch(console.error);