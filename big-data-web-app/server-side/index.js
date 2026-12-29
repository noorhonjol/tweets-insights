const express = require('express');
const http = require('http');
const socketIo = require('socket.io');
const { Kafka } = require('kafkajs');
const {HandleQuery} = require('./HandleQuery');
const mongoose = require('mongoose');
const cors = require('cors');
const { sendLeaderboard } = require('./leaderboard');

// Connect to MongoDB
mongoose.connect('mongodb://mongodb:27017/big-data')
.then(() => console.log('Connected to MongoDB...'))
.catch(err => console.error('Could not connect to MongoDB...', err));


const app = express();

app.use(express.json());

app.use(cors({
    origin: 'http://localhost:8080',
    credentials: true
}));

const server = http.createServer(app);

const io = socketIo(server, {
    cors: {
        origin: 'http://localhost:8080',
    }
});

// Load the latest snapshot on every connection, including browser reconnects.
io.on('connection', async socket => {
    try {
        const snapshot = await mongoose.connection.collection('leaderboard')
            .findOne({ _id: 'top20' });
        sendLeaderboard(socket, snapshot?.batchId ?? -1, JSON.stringify(snapshot?.users ?? []));
    } catch (error) {
        console.error('Could not load leaderboard', error);
    }
});

async function run() {
    // Create a Kafka client
    const kafka = new Kafka({
        clientId: '2',
        brokers: ['kafka:9092']
    });

    // Create a consumer
    const consumer = kafka.consumer({ groupId: '1' });

    // Connect the consumer
    await consumer.connect();

    // Subscribe to a topic
    await consumer.subscribe({ topic: 'top-users-tweets-topic'});

    // Consume messages
    await consumer.run({
        eachMessage: async ({ message }) => {
            // Older, unkeyed messages predate the snapshot and have no batch ID.
            if (!message.key || !message.value) return;
            const batchId = Number(message.key.toString());
            const payload = message.value.toString();
            for (const socket of io.sockets.sockets.values()) {
                sendLeaderboard(socket, batchId, payload);
            }
        },
    });
}
run().catch(console.error);


// Start the server
const PORT = process.env.PORT || 3000;

app.post("/query",HandleQuery)


server.listen(PORT, () => {
    console.log(`Server running on port ${PORT}`);
});