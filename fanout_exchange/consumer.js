const amqp = require("amqplib");

async function consumer() {
    const connection = await amqp.connect(
        "amqp://localhost:5672"
    );

    const channel = await connection.createChannel();

    const exchange = "order_events";

    const service = process.argv[2] || "email";

    // Declare fanout exchange
    await channel.assertExchange(exchange, "fanout", {
        durable: true
    });

    // Create a separate queue for each service
    const queue = await channel.assertQueue(
        `${service}_queue`,
        {
            durable: true
        }
    );

    // Bind queue to exchange
    await channel.bindQueue(
        queue.queue,
        exchange,
        ""
    );

    console.log(`${service} service is waiting...`);

    await channel.consume(queue.queue, (msg) => {
        if (!msg) return;

        const order = JSON.parse(msg.content.toString());

        console.log(`[${service}] Received:`, order);

        channel.ack(msg);

    }, {
        noAck: false
    });
}

consumer().catch(console.error);