const amqp = require("amqplib");

async function producer() {
    const connection = await amqp.connect(
        "amqp://localhost:5672"
    );

    const channel = await connection.createConfirmChannel();

    const exchange = "document_headers";

    // Declare headers exchange
    await channel.assertExchange(exchange, "headers", {
        durable: true
    });

    const region = process.argv[2] || "india";
    const fileType = process.argv[3] || "pdf";

    const message = {
        documentId: 101,
        operation: "process_document"
    };

    // Publish message with headers
    channel.publish(
        exchange,
        "",
        Buffer.from(JSON.stringify(message)),
        {
            persistent: true,
            contentType: "application/json",
            headers: {
                region: region,
                fileType: fileType
            }
        }
    );

    await channel.waitForConfirms();

    console.log("Message published:", {
        region,
        fileType
    });

    await channel.close();
    await connection.close();
}

producer().catch(console.error);