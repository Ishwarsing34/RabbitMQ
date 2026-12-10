const amqp = require("amqplib");

async function producer() {
    const connection = await amqp.connect(
        "amqp://localhost:5672"
    );

    const channel = await connection.createConfirmChannel();

    const exchange = "order_events";

    // Declare fanout exchange
    await channel.assertExchange(exchange, "fanout", {
        durable: true
    });

    const order = {
        orderId: 101,
        product: "Laptop",
        amount: 50000
    };

    // Publish message
    channel.publish(
        exchange,
        "",
        Buffer.from(JSON.stringify(order)),
        {
            persistent: true,
            contentType: "application/json"
        }
    );

    await channel.waitForConfirms();

    console.log("Order published:", order);

    await channel.close();
    await connection.close();
}

producer().catch(console.error);