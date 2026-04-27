import express from "express";
import { Redis } from "ioredis";
import {Kafka} from "kafkajs";
import {v4 as uuidv4} from "uuid";
import path from "path";

const app = express();

app.use( express.json());

// Serve the frontend static files
app.use(express.static(path.join(__dirname, '../public')));

const redis = new Redis({ host: 'localhost', port: 6379 });

// ADD A DEDICATED SUBSCRIBER for events from worker
const redisSubscriber = new Redis({ host: 'localhost', port: 6379 });

const kafka = new Kafka({
    clientId: 'gateway',
    brokers: ['localhost:9092']
});

const producer = kafka.producer();

const PRODUCT_ID = 'nike_123';
const KAFKA_TOPIC = 'orders.pending';

//pre-warm redis
app.get('/prewarm', async (req, res) => {
    try {
        await redis.set(`inventory:${PRODUCT_ID}`, 2); // Set initial stock to 10000  
        const stock = await redis.get(`inventory:${PRODUCT_ID}`); 
        res.status(200).json({ message: 'Redis pre-warmed with product stock',stock });
    } catch (error) {
        console.error('Error pre-warming Redis:', error);
        res.status(500).json({ message: 'Failed to pre-warm Redis' });
    }
});

app.post('/checkout', async (req, res) => {
    const {userId} = req.body;

    //atomic gatekeeper check
    const stock = await redis.decr(`inventory:${PRODUCT_ID}`);

    //if stock goes less than 0, means no more stock is available
    if (stock < 0) {
        await redis.incr(`inventory:${PRODUCT_ID}`);
        return res.status(400).json({ message: 'Product is out of stock' });
    }

    await redis.publish('stock_updates', JSON.stringify({ productId: PRODUCT_ID, stock: stock }));

    //user got the slot
    const orderId = uuidv4();
    const event = { orderId, userId, productId: PRODUCT_ID }

    await producer.send({
        topic: KAFKA_TOPIC,
        messages: [
            { value: JSON.stringify(event) }
        ]
    });


    //Respond instantly (202 Accepted)
    res.status(202).json({ 
        message: 'Order processing...',
        orderId: orderId 
    });



});

app.get('/stock', async (req, res) => {
    try {
        const stock = await redis.get(`inventory:${PRODUCT_ID}`);   
        res.status(200).json({ productId: PRODUCT_ID, stock });
    } catch (error) {
        console.error('Error fetching stock from Redis:', error);
        res.status(500).json({ message: 'Failed to fetch stock from Redis' });
    }
});


// ==========================================
// SERVER-SENT EVENTS (SSE) SETUP
// ==========================================
// Array to hold all connected browser tabs
let connectedClients: any[] = [];
app.get("/stream", async (req, res) => {
    //mandatory SSE headers
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');

    //add this user to our active clients
    connectedClients.push(res);

    // Send them the current stock immediately upon connecting
    const currentStock = await redis.get(`inventory:${PRODUCT_ID}`);
    res.write(`data: ${JSON.stringify({ productId: PRODUCT_ID, stock: currentStock })}\n\n`);

    // Clean up if the user closes the tab
    req.on('close', () => {
        connectedClients = connectedClients.filter(client => client !== res);
    });
})


redisSubscriber.subscribe('stock_updates');
redisSubscriber.on('message', (channel, message) => {
    console.log(`📢 Broadcasting to ${connectedClients.length} clients: ${message}`);
    // Loop through every connected browser and push the data
    connectedClients.forEach(client => {
        client.write(`data: ${message}\n\n`);
    });
});




async function start() {
    await producer.connect();
    console.log('⚡ Gateway connected to Kafka');
    app.listen(3000, () => console.log('🚀 Gateway running on port 3000'));
}

start();