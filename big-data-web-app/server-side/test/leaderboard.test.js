const { test } = require('node:test');
const assert = require('node:assert/strict');
const { sendLeaderboard } = require('../leaderboard');

function connect() {
    const messages = [];
    return {
        connected: true,
        data: {},
        messages,
        emit(event, payload) {
            assert.equal(event, 'dbUpdate');
            messages.push(payload);
        },
    };
}

test('a delayed snapshot or repeated Kafka batch cannot replace newer data', () => {
    const socket = connect();
    sendLeaderboard(socket, 10, 'live');
    sendLeaderboard(socket, 9, 'snapshot');
    sendLeaderboard(socket, 10, 'duplicate');
    sendLeaderboard(socket, 11, 'next');
    assert.deepEqual(socket.messages, ['live', 'next']);
});

test('a new connection gets its own snapshot even if others have seen it', () => {
    const first = connect();
    const second = connect();
    sendLeaderboard(first, -1, '[]');
    sendLeaderboard(first, 0, 'live');
    sendLeaderboard(second, 0, 'snapshot');
    sendLeaderboard(second, 0, 'replay');
    assert.deepEqual(first.messages, ['[]', 'live']);
    assert.deepEqual(second.messages, ['snapshot']);
});
