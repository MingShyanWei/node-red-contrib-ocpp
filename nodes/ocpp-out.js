/**
 * OCPP Output Node
 * Sends OCPP responses back to charging stations via Redis Stream
 */
const { Keys } = require('../lib/redis-client');
const { denormalize, buildResponse, buildError } = require('../lib/ocpp-normalizer');

module.exports = function (RED) {
    function OCPPOutNode(config) {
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
        node.denormalizePayload = config.denormalizePayload !== false; // Default true
        node.autoAck = config.autoAck !== false; // Default true
        node.streamMaxLen = parseInt(config.streamMaxLen, 10) || 1000;

        const redis = node.server.redis;
        const consumerGroup = node.server.consumerGroup;

        /**
         * Handle incoming messages
         */
        node.on('input', async (msg, send, done) => {
            try {
                // Extract OCPP metadata
                const ocpp = msg.ocpp || {};
                const {
                    messageId,
                    action,
                    version,
                    tenant,
                    deviceId,
                    identity,
                    streamId,
                } = ocpp;

                // Validate required fields
                if (!messageId) {
                    throw new Error('Missing ocpp.messageId');
                }
                if (!tenant || !deviceId) {
                    throw new Error('Missing ocpp.tenant or ocpp.deviceId');
                }

                let responsePayload = msg.payload;

                // Check if this is an error response
                const isError = msg.ocpp?.error || msg.error;

                if (isError) {
                    // Build error response
                    const errorCode = msg.ocpp?.errorCode || 'InternalError';
                    const errorDescription = msg.ocpp?.errorDescription || msg.error?.message || 'Unknown error';
                    const errorDetails = msg.ocpp?.errorDetails || {};

                    const response = buildError(messageId, errorCode, errorDescription, errorDetails);

                    await sendToDevice(tenant, deviceId, response, messageId);

                } else {
                    // Denormalize payload if enabled
                    if (node.denormalizePayload && action) {
                        const denormalized = denormalize({
                            action,
                            payload: responsePayload,
                            version,
                        }, version);
                        responsePayload = denormalized.payload;
                    }

                    // Build OCPP response
                    const response = buildResponse(messageId, responsePayload);

                    await sendToDevice(tenant, deviceId, response, messageId);
                }

                // Auto-acknowledge the original message if streamId is present
                if (node.autoAck && streamId) {
                    const inboundKey = Keys.inbound();
                    await redis.xack(inboundKey, consumerGroup, streamId);
                }

                // Update status
                node.status({
                    fill: 'green',
                    shape: 'dot',
                    text: `${action || 'response'} → ${identity}`,
                });

                // Forward message if needed
                if (send) {
                    send(msg);
                }

                if (done) {
                    done();
                }

            } catch (err) {
                node.error(`Output error: ${err.message}`, msg);
                node.status({ fill: 'red', shape: 'dot', text: err.message });

                if (done) {
                    done(err);
                }
            }
        });

        /**
         * Send response to device via Redis Stream
         */
        async function sendToDevice(tenant, deviceId, response, messageId) {
            const outboundKey = Keys.outbound(tenant, deviceId);

            // XADD with MAXLEN to prevent unbounded growth
            await redis.xadd(
                outboundKey,
                'MAXLEN', '~', node.streamMaxLen,
                '*',
                'messageId', messageId,
                'data', response,
                'timestamp', Date.now().toString()
            );

            node.log(`Sent response to ${outboundKey}: ${messageId}`);
        }

        // Initial status
        node.status({ fill: 'grey', shape: 'ring', text: 'ready' });

        // Update status when Redis is ready
        if (redis) {
            redis.once('ready', () => {
                node.status({ fill: 'green', shape: 'ring', text: 'connected' });
            });

            if (redis.status === 'ready') {
                node.status({ fill: 'green', shape: 'ring', text: 'connected' });
            }
        }
    }

    RED.nodes.registerType('ocpp-out', OCPPOutNode);
};
