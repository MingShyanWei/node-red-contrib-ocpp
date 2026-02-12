/**
 * Redis Client Manager for OCPP Node-RED nodes
 * Manages shared Redis connections with connection pooling
 */
const Redis = require('ioredis');

// Store connections by config node ID
const connections = new Map();

/**
 * Get or create a Redis connection for a config node
 * @param {string} configId - The config node ID
 * @param {object} config - Redis connection configuration
 * @returns {Redis} Redis client instance
 */
function getConnection(configId, config) {
    if (connections.has(configId)) {
        return connections.get(configId);
    }

    const redisConfig = {
        host: config.host || 'localhost',
        port: config.port || 6379,
        password: config.password || undefined,
        db: config.db || 0,
        retryDelayOnFailover: 100,
        maxRetriesPerRequest: 3,
        lazyConnect: false,
    };

    const client = new Redis(redisConfig);

    client.on('error', (err) => {
        console.error(`[ocpp-redis] Connection error for ${configId}:`, err.message);
    });

    client.on('connect', () => {
        console.log(`[ocpp-redis] Connected to Redis for ${configId}`);
    });

    client.on('close', () => {
        console.log(`[ocpp-redis] Connection closed for ${configId}`);
    });

    connections.set(configId, client);
    return client;
}

/**
 * Close and remove a Redis connection
 * @param {string} configId - The config node ID
 */
function closeConnection(configId) {
    if (connections.has(configId)) {
        const client = connections.get(configId);
        client.quit().catch(() => {});
        connections.delete(configId);
    }
}

/**
 * Close all Redis connections
 */
function closeAllConnections() {
    for (const [configId, client] of connections) {
        client.quit().catch(() => {});
    }
    connections.clear();
}

/**
 * Redis key helpers matching wsserver/redis/keys.go
 */
const Keys = {
    // Inbound stream (device -> business logic)
    inbound: () => 'ws:inbound',

    // Outbound stream (business logic -> device)
    outbound: (tenant, deviceId) => `ws:out:${tenant}:${deviceId}`,

    // Connection registry
    connection: (tenant, deviceId) => `ws:conn:${tenant}:${deviceId}`,

    // Pending responses
    pending: (tenant, deviceId) => `ws:pending:${tenant}:${deviceId}`,

    // Control channels
    disconnect: () => 'ws:ctrl:disconnect',
    broadcast: () => 'ws:broadcast',
};

module.exports = {
    getConnection,
    closeConnection,
    closeAllConnections,
    Keys,
};
