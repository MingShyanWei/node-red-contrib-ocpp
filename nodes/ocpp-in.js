/**
 * OCPP Input Node
 * Reads OCPP messages from Redis Stream (ws:inbound) using Consumer Groups
 */
const { Keys } = require('../lib/redis-client');
const { parseStreamMessage, normalize } = require('../lib/ocpp-normalizer');

module.exports = function (RED) {
    function OCPPInNode(config) {
        RED.nodes.createNode(this, config);
        const node = this;

        // Get config node
        node.server = RED.nodes.getNode(config.server);
        if (!node.server) {
            node.error('No OCPP config node configured');
            node.status({ fill: 'red', shape: 'ring', text: 'no config' });
            return;
        }

        // Node configuration
        node.blockTimeout = parseInt(config.blockTimeout, 10) || 5000;
        node.batchSize = parseInt(config.batchSize, 10) || 10;
        node.autoAck = config.autoAck !== false; // Default true
        node.normalizePayload = config.normalizePayload !== false; // Default true
        node.filterAction = config.filterAction || ''; // Optional action filter

        // State
        let running = false;
        let consumerGroupCreated = false;

        const redis = node.server.redis;
        const consumerGroup = node.server.consumerGroup;
        const consumerName = node.server.consumerName;
        const streamKey = Keys.inbound();

        /**
         * Ensure consumer group exists
         */
        async function ensureConsumerGroup() {
            if (consumerGroupCreated) return;

            try {
                await redis.xgroup('CREATE', streamKey, consumerGroup, '0', 'MKSTREAM');
                node.log(`Created consumer group: ${consumerGroup}`);
            } catch (err) {
                if (err.message.includes('BUSYGROUP')) {
                    // Group already exists, that's fine
                    node.log(`Consumer group already exists: ${consumerGroup}`);
                } else {
                    throw err;
                }
            }
            consumerGroupCreated = true;
        }

        /**
         * Read messages from stream
         */
        async function readMessages() {
            if (!running) return;

            try {
                // XREADGROUP GROUP group consumer [COUNT count] [BLOCK milliseconds] STREAMS key id
                const results = await redis.xreadgroup(
                    'GROUP', consumerGroup, consumerName,
                    'COUNT', node.batchSize,
                    'BLOCK', node.blockTimeout,
                    'STREAMS', streamKey, '>'
                );

                if (results && results.length > 0) {
                    const [, messages] = results[0]; // [streamKey, [[id, fields], ...]]

                    for (const [streamId, fields] of messages) {
                        await processMessage(streamId, fields);
                    }
                }
            } catch (err) {
                if (err.message.includes('NOGROUP')) {
                    // Consumer group was deleted, recreate it
                    consumerGroupCreated = false;
                    await ensureConsumerGroup();
                } else {
                    node.error(`Read error: ${err.message}`);
                    node.status({ fill: 'red', shape: 'dot', text: 'read error' });
                    // Wait before retry
                    await new Promise(resolve => setTimeout(resolve, 1000));
                }
            }

            // Continue reading
            if (running) {
                setImmediate(readMessages);
            }
        }

        /**
         * Process a single message from the stream
         */
        async function processMessage(streamId, fields) {
            try {
                // Convert Redis fields array to object
                // fields = ['key1', 'val1', 'key2', 'val2', ...]
                const data = {};
                for (let i = 0; i < fields.length; i += 2) {
                    data[fields[i]] = fields[i + 1];
                }

                // Parse the stream message
                let msg = parseStreamMessage(data);
                msg.streamId = streamId;

                // Apply action filter if configured
                if (node.filterAction && msg.action !== node.filterAction) {
                    // Auto-ack filtered messages if autoAck is enabled
                    if (node.autoAck) {
                        await redis.xack(streamKey, consumerGroup, streamId);
                    }
                    return;
                }

                // Normalize payload if enabled
                if (node.normalizePayload) {
                    msg = normalize(msg);
                }

                // Build Node-RED message
                const nodeMsg = {
                    payload: msg.payload,
                    ocpp: {
                        messageId: msg.messageId,
                        action: msg.action,
                        version: msg.version,
                        protocol: msg.protocol,
                        tenant: msg.tenant,
                        deviceId: msg.deviceId,
                        identity: msg.identity,
                        timestamp: msg.timestamp,
                        streamId: streamId,
                        _original: msg._original,
                    },
                    _msgid: RED.util.generateId(),
                };

                // Update status
                node.status({
                    fill: 'green',
                    shape: 'dot',
                    text: `${msg.action} from ${msg.identity}`,
                });

                // Send to output
                node.send(nodeMsg);

                // Auto-acknowledge if enabled
                if (node.autoAck) {
                    await redis.xack(streamKey, consumerGroup, streamId);
                }

            } catch (err) {
                node.error(`Process error: ${err.message}`, { streamId, fields });
                node.status({ fill: 'red', shape: 'dot', text: 'process error' });
            }
        }

        /**
         * Start reading from stream
         */
        async function start() {
            if (running) return;

            try {
                await ensureConsumerGroup();
                running = true;
                node.status({ fill: 'green', shape: 'ring', text: 'listening' });
                node.log(`Started listening on ${streamKey}`);
                readMessages();
            } catch (err) {
                node.error(`Start error: ${err.message}`);
                node.status({ fill: 'red', shape: 'ring', text: 'start failed' });
            }
        }

        /**
         * Stop reading
         */
        function stop() {
            running = false;
            node.status({ fill: 'grey', shape: 'ring', text: 'stopped' });
        }

        // Start when Node-RED is ready
        if (redis) {
            redis.once('ready', () => {
                start();
            });

            // If already connected
            if (redis.status === 'ready') {
                start();
            }
        }

        // Cleanup on node removal
        node.on('close', (done) => {
            stop();
            done();
        });
    }

    RED.nodes.registerType('ocpp-in', OCPPInNode);
};
