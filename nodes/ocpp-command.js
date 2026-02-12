/**
 * OCPP Command Node
 * Sends CSMS-initiated commands to charging stations
 */
const { Keys } = require('../lib/redis-client');
const { buildCall } = require('../lib/ocpp-normalizer');
const crypto = require('crypto');

module.exports = function (RED) {
    function OCPPCommandNode(config) {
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
        node.command = config.command || ''; // Can be overridden by msg
        node.timeout = parseInt(config.timeout, 10) || 30000;
        node.streamMaxLen = parseInt(config.streamMaxLen, 10) || 1000;
        node.waitForResponse = config.waitForResponse !== false; // Default true

        const redis = node.server.redis;

        // Pending commands waiting for response
        const pendingCommands = new Map();

        /**
         * Generate unique message ID
         */
        function generateMessageId() {
            return crypto.randomUUID();
        }

        /**
         * Handle incoming messages
         */
        node.on('input', async (msg, send, done) => {
            try {
                // Determine target device
                const tenant = msg.ocpp?.tenant || msg.tenant;
                const deviceId = msg.ocpp?.deviceId || msg.deviceId;

                if (!tenant || !deviceId) {
                    throw new Error('Missing tenant or deviceId. Set msg.ocpp.tenant and msg.ocpp.deviceId');
                }

                // Determine command action
                const action = msg.ocpp?.command || msg.command || node.command;
                if (!action) {
                    throw new Error('Missing command action. Set msg.ocpp.command or configure in node');
                }

                // Generate message ID
                const messageId = msg.ocpp?.messageId || generateMessageId();

                // Build command payload
                const payload = msg.payload || {};

                // Build OCPP CALL message
                const callMessage = buildCall(messageId, action, payload);

                // Send to device
                const outboundKey = Keys.outbound(tenant, deviceId);
                await redis.xadd(
                    outboundKey,
                    'MAXLEN', '~', node.streamMaxLen,
                    '*',
                    'messageId', messageId,
                    'data', callMessage,
                    'timestamp', Date.now().toString()
                );

                node.log(`Sent command ${action} to ${tenant}:${deviceId} (${messageId})`);

                // Update status
                node.status({
                    fill: 'blue',
                    shape: 'dot',
                    text: `${action} → ${tenant}:${deviceId}`,
                });

                // Prepare output message
                const outMsg = {
                    ...msg,
                    ocpp: {
                        ...msg.ocpp,
                        messageId,
                        action,
                        tenant,
                        deviceId,
                        identity: `${tenant}:${deviceId}`,
                        sentAt: Date.now(),
                    },
                };

                if (node.waitForResponse) {
                    // Store pending command for response matching
                    const pendingKey = Keys.pending(tenant, deviceId);

                    // Store command info in Redis for response matching
                    await redis.hset(pendingKey,
                        messageId, JSON.stringify({
                            action,
                            sentAt: Date.now(),
                            timeout: node.timeout,
                        })
                    );
                    await redis.expire(pendingKey, Math.ceil(node.timeout / 1000) + 10);

                    // Set up timeout
                    const timeoutId = setTimeout(async () => {
                        pendingCommands.delete(messageId);

                        // Remove from Redis
                        await redis.hdel(pendingKey, messageId).catch(() => {});

                        node.status({
                            fill: 'yellow',
                            shape: 'dot',
                            text: `timeout: ${action}`,
                        });

                        // Send timeout error on second output
                        const timeoutMsg = {
                            ...outMsg,
                            ocpp: {
                                ...outMsg.ocpp,
                                error: true,
                                errorCode: 'Timeout',
                                errorDescription: `Command ${action} timed out after ${node.timeout}ms`,
                            },
                        };

                        node.send([null, timeoutMsg]);
                    }, node.timeout);

                    // Store for cleanup
                    pendingCommands.set(messageId, {
                        timeoutId,
                        msg: outMsg,
                        action,
                    });

                    // Send on first output (command sent)
                    if (send) {
                        send([outMsg, null]);
                    } else {
                        node.send([outMsg, null]);
                    }
                } else {
                    // Don't wait for response, just send confirmation
                    if (send) {
                        send(outMsg);
                    } else {
                        node.send(outMsg);
                    }
                }

                if (done) {
                    done();
                }

            } catch (err) {
                node.error(`Command error: ${err.message}`, msg);
                node.status({ fill: 'red', shape: 'dot', text: err.message });

                if (done) {
                    done(err);
                }
            }
        });

        /**
         * Handle response messages (can be connected from another ocpp-in node filtering for responses)
         */
        node.handleResponse = function (messageId, response, isError) {
            const pending = pendingCommands.get(messageId);
            if (!pending) {
                return false; // Not our command
            }

            // Clear timeout
            clearTimeout(pending.timeoutId);
            pendingCommands.delete(messageId);

            // Update status
            node.status({
                fill: isError ? 'red' : 'green',
                shape: 'dot',
                text: `${pending.action}: ${isError ? 'error' : 'response'}`,
            });

            // Send response on second output
            const responseMsg = {
                ...pending.msg,
                payload: response,
                ocpp: {
                    ...pending.msg.ocpp,
                    response: true,
                    error: isError,
                    receivedAt: Date.now(),
                },
            };

            node.send([null, responseMsg]);
            return true;
        };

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

        // Cleanup on close
        node.on('close', (done) => {
            // Clear all pending timeouts
            for (const [, pending] of pendingCommands) {
                clearTimeout(pending.timeoutId);
            }
            pendingCommands.clear();
            done();
        });
    }

    RED.nodes.registerType('ocpp-command', OCPPCommandNode);
};
