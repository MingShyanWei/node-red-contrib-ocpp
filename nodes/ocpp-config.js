/**
 * OCPP Config Node
 * Shared configuration for Redis connection and OCPP settings
 */
const { getConnection, closeConnection } = require('../lib/redis-client');

module.exports = function (RED) {
    function OCPPConfigNode(config) {
        RED.nodes.createNode(this, config);
        const node = this;

        // Store configuration
        node.host = config.host || 'localhost';
        node.port = parseInt(config.port, 10) || 6379;
        node.db = parseInt(config.db, 10) || 0;
        node.consumerGroup = config.consumerGroup || 'biz-workers';
        node.consumerName = config.consumerName || `node-red-${process.pid}`;

        // Password from credentials (secure storage)
        node.password = node.credentials?.password || '';

        // Get or create Redis connection
        try {
            node.redis = getConnection(node.id, {
                host: node.host,
                port: node.port,
                password: node.password,
                db: node.db,
            });

            node.redis.on('ready', () => {
                node.log(`Redis connected: ${node.host}:${node.port}`);
            });

            node.redis.on('error', (err) => {
                node.error(`Redis error: ${err.message}`);
            });
        } catch (err) {
            node.error(`Failed to create Redis connection: ${err.message}`);
        }

        // Cleanup on close
        node.on('close', (done) => {
            closeConnection(node.id);
            done();
        });
    }

    RED.nodes.registerType('ocpp-config', OCPPConfigNode, {
        credentials: {
            password: { type: 'password' },
        },
    });
};
