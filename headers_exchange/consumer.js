const amqp = require("amqplib");

async function consumer() {
    const connection = await amqp.connect(
        "amqp://localhost:5672"
    );

    const channel = await connection.createChannel();

    const exchange = "document_headers";

    const queueName = process.argv[2] || "india_pdf_queue";
    const matchType = process.argv[3] || "all";
    const region = process.argv[4] || "india";
    const fileType = process.argv[5] || "pdf";

    // Declare headers exchange
    await channel.assertExchange(exchange, "headers", {
        durable: true
    });

    // Declare queue
    const queue = await channel.assertQueue(queueName, {
        durable: true
    });

    // Bind queue using header conditions
    await channel.bindQueue(
        queue.queue,
        exchange,
        "",
        {
            "x-match": matchType,
            region: region,
            fileType: fileType
        }
    );

    console.log("Queue:", queueName);
    console.log("Matching conditions:", {
        matchType,
        region,
        fileType
    });

    // Consume messages
    await channel.consume(queue.queue, (msg) => {
        if (!msg) return;

        const data = JSON.parse(msg.content.toString());

        console.log("Received:", data);
        console.log("Headers:", msg.properties.headers);

        channel.ack(msg);

    }, {
        noAck: false
    });
}

consumer().catch(console.error);