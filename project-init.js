const { Kafka } = require('kafkajs');
const { MongoClient } = require('mongoose').mongo;

async function initialize() {
    const mongo = new MongoClient(process.env.MONGODB_URI);
    const database = process.env.MONGO_DATABASE || 'big-data';
    try {
        await mongo.connect();
        await mongo.db(database).collection('tweets').createIndex({ id: 1 }, { unique: true });
        console.log(`Unique index ready on ${database}.tweets.id`);
    } finally {
        await mongo.close();
    }

    const admin = new Kafka({
        clientId: 'project-init',
        brokers: process.env.KAFKA_BOOTSTRAP_SERVERS.split(','),
    }).admin();
    const topics = [
        process.env.TWEETS_TOPIC || 'tweets-topic',
        process.env.TOP_USERS_TOPIC || 'top-users-tweets-topic',
    ];
    try {
        await admin.connect();
        const existing = new Set(await admin.listTopics());
        const missing = topics.filter(topic => !existing.has(topic));
        if (missing.length) {
            await admin.createTopics({
                waitForLeaders: true,
                topics: missing.map(topic => ({ topic, numPartitions: 1, replicationFactor: 1 })),
            });
        }
        console.log('Kafka topics ready:', topics.join(', '));
    } finally {
        await admin.disconnect();
    }
}

initialize().catch(error => {
    console.error('Project initialization failed', error);
    process.exitCode = 1;
});
