import {Redis} from "ioredis";
import { Client } from "pg";
import { Queue, Worker } from "bullmq";
import { Kafka } from "kafkajs";

//redis connection
const redisConnection = new Redis({ host: 'localhost', port: 6379, maxRetriesPerRequest: null });

//postgres connection
const db = new Client({
    user: 'admin',
    host: 'localhost',
    password : 'password',
    database: 'flashsale',
    port: 5432,
});

//kafka connection
const kafka = new Kafka({  clientId : 'worker', brokers: ['localhost:9092'] }  );
const consumer = kafka.consumer({ groupId: 'order-processing-group' });

//bullmq queue
const expirationQueue = new Queue('order-expiration', { connection: redisConnection });

async function start() {
    await db.connect();
    console.log("connected to postgreSQL");
    
    // ==========================================
    // PART A: THE KAFKA CONSUMER (The Ingester)
    // ==========================================
    await consumer.connect();

    await consumer.subscribe({ topic : 'orders.pending', fromBeginning: true });
    console.log(' Kafka Consumer listening for orders...');    

    await consumer.run({
    eachMessage: async ({ message }) => {
        if (!message.value) return;
        
        try {
            const { orderId, userId, productId } = JSON.parse(message.value.toString());
            console.log(`📥 Received order: ${orderId} for product: ${productId} from user: ${userId}`);
            
            // Check for missing data before even hitting the DB
            if (!userId || !orderId) {
                throw new Error(`Invalid payload missing userId or orderId: ${message.value.toString()}`);
            }

            // 1. Append-Only DB Insert
            await db.query(
                `INSERT INTO orders (id, user_id, product_id, status) VALUES ($1, $2, $3, 'PENDING_PAYMENT')`,
                [orderId, userId, productId]
            );
            console.log(`✅ Order ${orderId} saved to DB.`);

            // 2. Light the Time Bomb
            await expirationQueue.add('check-expiration', { orderId, productId }, {
                delay: 120000, 
                removeOnComplete: true 
            });

        } catch (error) {
            // 🛑 THE ANTIDOTE
            // We catch the error and just log it. We DO NOT throw it back to Kafka.
            // In a production system, you would push this message to a "Dead Letter Queue" (DLQ) here.
            console.error(`🚨 POISON PILL CAUGHT: Could not process message. Moving on.`, error);
        }
    },
    });


   // ==========================================
    // PART B: THE BULLMQ WORKER (The Healer)
    // ==========================================
    new Worker('order-expiration', async (job) => {
        const { orderId, productId } = job.data;
        console.log("INSIDE WORKER!!!");
        
            
        // 1. Check current status in DB
        const result = await db.query(`SELECT status FROM orders WHERE id = $1`, [orderId]);
        const order = result.rows[0];

        // 2. If already completed, defuse the bomb
        if (order.status !== 'PENDING_PAYMENT') {
            console.log(`👍 Order ${orderId} was paid. No action needed.`);
            return;
        }

        // 3. Heal the inventory
        console.log(`💣 Order ${orderId} expired! Healing inventory...`);
        
        // A. Mark EXPIRED in DB
        await db.query(`UPDATE orders SET status = 'EXPIRED' WHERE id = $1`, [orderId]);
        
        // B. Put stock back in Redis
        const newStock = await redisConnection.incr(`inventory:${productId}`);
        console.log(`📈 Stock for ${productId} restored to ${newStock}`);

        // C. THE BROADCAST: Shout the new stock to the Gateway
        await redisConnection.publish('stock_updates', JSON.stringify({ productId, stock: newStock }));

    }, { connection: redisConnection });

    console.log(' BullMQ Time Bomb Worker running...');
};


start();