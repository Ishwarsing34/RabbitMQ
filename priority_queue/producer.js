const amqp = require("amqplib");

async function producer() {
    const connection = await amqp.connect(
        "amqp://localhost:5672"
    );

    const channel = await connection.createConfirmChannel();

    const queue = "priority_tasks";

    // Declare priority queue
    await channel.assertQueue(queue, {
        durable: true,
        arguments: {
            "x-queue-type": "classic",
            "x-max-priority": 10
        }
    });

    const message = process.argv[2] || "Default task";
    const priority = Number(process.argv[3] || 0);

    // Publish message with priority
    channel.sendToQueue(
        queue,
        Buffer.from(message),
        {
            persistent: true,
            priority: priority
        }
    );

    await channel.waitForConfirms();

    console.log(
        `Published: ${message} | Priority: ${priority}`
    );

    await channel.close();
    await connection.close();
}

producer().catch(console.error);