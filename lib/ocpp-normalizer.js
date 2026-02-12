/**
 * OCPP Message Normalizer
 * Converts between OCPP 1.6 and 2.0.1 formats to a unified internal format
 *
 * Reference: docs/NODE-RED-ABSTRACTION.md
 */

/**
 * OCPP Message Types
 */
const MessageType = {
    CALL: 2,
    CALLRESULT: 3,
    CALLERROR: 4,
};

/**
 * Parse raw OCPP message from Redis Stream
 * @param {object} streamData - Data from Redis XREADGROUP
 * @returns {object} Parsed message with metadata
 */
function parseStreamMessage(streamData) {
    const { messageId, tenant, deviceId, action, payload, protocol, timestamp } = streamData;

    // Determine OCPP version from protocol
    const version = protocol === 'ocpp2.0.1' ? '2.0.1' : '1.6';

    // Parse payload if it's a string
    let parsedPayload = payload;
    if (typeof payload === 'string') {
        try {
            parsedPayload = JSON.parse(payload);
        } catch (e) {
            // Keep as string if not valid JSON
        }
    }

    return {
        messageId,
        tenant,
        deviceId,
        action,
        payload: parsedPayload,
        version,
        protocol,
        timestamp: timestamp || Date.now(),
        // Identity string for routing
        identity: `${tenant}:${deviceId}`,
    };
}

/**
 * Normalize OCPP message to unified format
 * @param {object} msg - Parsed message
 * @returns {object} Normalized message
 */
function normalize(msg) {
    const { action, payload, version } = msg;

    // Apply action-specific normalization
    const normalizer = normalizers[action];
    const normalizedPayload = normalizer
        ? normalizer(payload, version)
        : payload;

    return {
        ...msg,
        payload: normalizedPayload,
        _original: payload, // Keep original for reference
    };
}

/**
 * Denormalize unified format back to OCPP version-specific format
 * @param {object} msg - Normalized message with response
 * @param {string} targetVersion - Target OCPP version ('1.6' or '2.0.1')
 * @returns {object} Version-specific message
 */
function denormalize(msg, targetVersion) {
    const { action, payload } = msg;
    const version = targetVersion || msg.version;

    const denormalizer = denormalizers[action];
    const denormalizedPayload = denormalizer
        ? denormalizer(payload, version)
        : payload;

    return {
        ...msg,
        payload: denormalizedPayload,
        version,
    };
}

// ============================================================================
// Action-specific Normalizers (OCPP 1.6/2.0.1 -> Unified)
// ============================================================================

const normalizers = {
    /**
     * BootNotification normalizer
     * 1.6: { chargePointVendor, chargePointModel, ... }
     * 2.0.1: { chargingStation: { vendorName, model, ... }, reason }
     * Unified: { vendor, model, serialNumber, firmwareVersion, reason }
     */
    BootNotification: (payload, version) => {
        if (version === '2.0.1') {
            const cs = payload.chargingStation || {};
            return {
                vendor: cs.vendorName,
                model: cs.model,
                serialNumber: cs.serialNumber,
                firmwareVersion: cs.firmwareVersion,
                reason: payload.reason,
                // Keep modem info if present
                modem: cs.modem,
            };
        }
        // OCPP 1.6
        return {
            vendor: payload.chargePointVendor,
            model: payload.chargePointModel,
            serialNumber: payload.chargePointSerialNumber || payload.chargeBoxSerialNumber,
            firmwareVersion: payload.firmwareVersion,
            reason: 'PowerUp', // 1.6 doesn't have reason field
        };
    },

    /**
     * StatusNotification normalizer
     * 1.6: { connectorId, status, errorCode, timestamp }
     * 2.0.1: { evseId, connectorId, connectorStatus, timestamp }
     * Unified: { evseId, connectorId, status, errorCode, timestamp }
     */
    StatusNotification: (payload, version) => {
        if (version === '2.0.1') {
            return {
                evseId: payload.evseId,
                connectorId: payload.connectorId,
                status: payload.connectorStatus,
                errorCode: 'NoError', // 2.0.1 doesn't have errorCode in StatusNotification
                timestamp: payload.timestamp,
            };
        }
        // OCPP 1.6
        return {
            evseId: payload.connectorId > 0 ? 1 : 0, // Derive evseId
            connectorId: payload.connectorId,
            status: payload.status,
            errorCode: payload.errorCode,
            timestamp: payload.timestamp,
            info: payload.info,
            vendorId: payload.vendorId,
            vendorErrorCode: payload.vendorErrorCode,
        };
    },

    /**
     * Authorize normalizer
     * 1.6: { idTag }
     * 2.0.1: { idToken: { idToken, type } }
     * Unified: { idToken, idTokenType }
     */
    Authorize: (payload, version) => {
        if (version === '2.0.1') {
            return {
                idToken: payload.idToken?.idToken,
                idTokenType: payload.idToken?.type,
            };
        }
        // OCPP 1.6
        return {
            idToken: payload.idTag,
            idTokenType: 'ISO14443', // Default for 1.6
        };
    },

    /**
     * StartTransaction / TransactionEvent normalizer
     */
    StartTransaction: (payload, version) => {
        return {
            connectorId: payload.connectorId,
            idToken: payload.idTag,
            meterStart: payload.meterStart,
            timestamp: payload.timestamp,
            reservationId: payload.reservationId,
        };
    },

    TransactionEvent: (payload, version) => {
        // 2.0.1 only
        const tx = payload.transactionInfo || {};
        return {
            eventType: payload.eventType,
            timestamp: payload.timestamp,
            triggerReason: payload.triggerReason,
            seqNo: payload.seqNo,
            transactionId: tx.transactionId,
            chargingState: tx.chargingState,
            evseId: payload.evse?.id,
            connectorId: payload.evse?.connectorId,
            idToken: payload.idToken?.idToken,
            idTokenType: payload.idToken?.type,
            meterValue: payload.meterValue,
        };
    },

    /**
     * MeterValues normalizer
     */
    MeterValues: (payload, version) => {
        if (version === '2.0.1') {
            return {
                evseId: payload.evseId,
                meterValue: payload.meterValue,
            };
        }
        // OCPP 1.6
        return {
            connectorId: payload.connectorId,
            transactionId: payload.transactionId,
            meterValue: payload.meterValue,
        };
    },

    /**
     * Heartbeat - no transformation needed
     */
    Heartbeat: (payload, version) => payload,
};

// ============================================================================
// Action-specific Denormalizers (Unified -> OCPP 1.6/2.0.1)
// ============================================================================

const denormalizers = {
    /**
     * BootNotification response denormalizer
     */
    BootNotification: (payload, version) => {
        if (version === '2.0.1') {
            return {
                currentTime: payload.currentTime || new Date().toISOString(),
                interval: payload.interval || 300,
                status: payload.status || 'Accepted',
            };
        }
        // OCPP 1.6
        return {
            currentTime: payload.currentTime || new Date().toISOString(),
            interval: payload.interval || 300,
            status: payload.status || 'Accepted',
        };
    },

    /**
     * StatusNotification response (empty for both versions)
     */
    StatusNotification: (payload, version) => ({}),

    /**
     * Authorize response denormalizer
     */
    Authorize: (payload, version) => {
        if (version === '2.0.1') {
            return {
                idTokenInfo: {
                    status: payload.status || 'Accepted',
                },
            };
        }
        // OCPP 1.6
        return {
            idTagInfo: {
                status: payload.status || 'Accepted',
                expiryDate: payload.expiryDate,
                parentIdTag: payload.parentIdTag,
            },
        };
    },

    /**
     * Heartbeat response
     */
    Heartbeat: (payload, version) => ({
        currentTime: payload.currentTime || new Date().toISOString(),
    }),

    /**
     * StartTransaction response
     */
    StartTransaction: (payload, version) => ({
        transactionId: payload.transactionId,
        idTagInfo: {
            status: payload.status || 'Accepted',
            expiryDate: payload.expiryDate,
            parentIdTag: payload.parentIdTag,
        },
    }),

    /**
     * TransactionEvent response (2.0.1 only)
     */
    TransactionEvent: (payload, version) => ({
        // 2.0.1 response is mostly optional
        ...(payload.totalCost !== undefined && { totalCost: payload.totalCost }),
        ...(payload.chargingPriority !== undefined && { chargingPriority: payload.chargingPriority }),
        ...(payload.idTokenInfo && { idTokenInfo: payload.idTokenInfo }),
        ...(payload.updatedPersonalMessage && { updatedPersonalMessage: payload.updatedPersonalMessage }),
    }),

    /**
     * MeterValues response (empty)
     */
    MeterValues: (payload, version) => ({}),
};

/**
 * Build OCPP response message
 * @param {string} messageId - Original message ID
 * @param {object} payload - Response payload
 * @returns {string} JSON string of OCPP response
 */
function buildResponse(messageId, payload) {
    return JSON.stringify([MessageType.CALLRESULT, messageId, payload]);
}

/**
 * Build OCPP error message
 * @param {string} messageId - Original message ID
 * @param {string} errorCode - OCPP error code
 * @param {string} errorDescription - Error description
 * @param {object} errorDetails - Optional error details
 * @returns {string} JSON string of OCPP error
 */
function buildError(messageId, errorCode, errorDescription, errorDetails = {}) {
    return JSON.stringify([
        MessageType.CALLERROR,
        messageId,
        errorCode,
        errorDescription,
        errorDetails,
    ]);
}

/**
 * Build OCPP CALL message (for CSMS-initiated commands)
 * @param {string} messageId - Unique message ID
 * @param {string} action - OCPP action name
 * @param {object} payload - Request payload
 * @returns {string} JSON string of OCPP call
 */
function buildCall(messageId, action, payload) {
    return JSON.stringify([MessageType.CALL, messageId, action, payload]);
}

module.exports = {
    MessageType,
    parseStreamMessage,
    normalize,
    denormalize,
    buildResponse,
    buildError,
    buildCall,
    normalizers,
    denormalizers,
};
