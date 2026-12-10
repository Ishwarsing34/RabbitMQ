const amqp = require("amqplib");

async function consumer() {
    const connection = await amqp.connect(
        "amqp://localhost:5672"
    );

    const channel = await connection.createChannel();

    const queue = "priority_tasks";

    // Declare priority queue
    await channel.assertQueue(queue, {
        durable: true,
        arguments: {
            "x-queue-type": "classic",
            "x-max-priority": 10
        }
    });

    // Process one unacknowledged message at a time
    await channel.prefetch(1);

    console.log("Waiting for priority tasks...");

    await channel.consume(queue, async (msg) => {
        if (!msg) return;

        const task = msg.content.toString();
        const priority = msg.properties.priority;

        console.log(
            `Processing: ${task} | Priority: ${priority}`
        );

        // Simulate task processing
        await new Promise(resolve => {
            setTimeout(resolve, 2000);
        });

        console.log(`Completed: ${task}`);

        channel.ack(msg);

    }, {
        noAck: false
    });
}

consumer().catch(console.error);