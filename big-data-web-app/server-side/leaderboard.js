// Mongo reads and Kafka callbacks can finish in either order. Keep each
// connection on its newest batch and suppress duplicates from Kafka retries.
function sendLeaderboard(socket, batchId, payload) {
    if (!socket.connected || !Number.isSafeInteger(batchId)) return;
    if (batchId <= (socket.data.lastBatchId ?? -2)) return;
    socket.data.lastBatchId = batchId;
    socket.emit('dbUpdate', payload);
}

module.exports = { sendLeaderboard };
