const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const cors = require('cors');
const { v4: uuidv4 } = require('uuid');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(cors());
app.use(express.json());

// ============================================================
// STATE: users, calls, audio relay rooms
// ============================================================
const users = new Map();           // userId -> { ws, userId, lastPing, audioRelayId }
const pendingCalls = new Map();    // callId -> { from, to, offer, status, createdAt }
const audioRelays = new Map();     // relayId -> { jarvisWs, phoneWs, connected: boolean }
const HEARTBEAT_INTERVAL = 30000;

// ============================================================
// HELPERS
// ============================================================
function sendToUser(userId, message) {
    const user = users.get(userId);
    if (user && user.ws && user.ws.readyState === WebSocket.OPEN) {
        user.ws.send(JSON.stringify(message));
        return true;
    }
    return false;
}

function sendToAudioRelay(relayId, message, excludeWs = null) {
    const relay = audioRelays.get(relayId);
    if (!relay) return false;
    const targets = [relay.jarvisWs, relay.phoneWs].filter(w => w && w.readyState === WebSocket.OPEN && w !== excludeWs);
    targets.forEach(w => w.send(JSON.stringify(message)));
    return targets.length > 0;
}

// ============================================================
// WEBSOCKET HANDLING
// ============================================================
wss.on('connection', (ws, req) => {
    const url = new URL(req.url, `http://${req.headers.host}`);
    const userId = url.searchParams.get('userId');
    const role = url.searchParams.get('role'); // 'phone' or 'jarvis'

    if (!userId || !role) {
        ws.close(4001, 'userId and role required');
        return;
    }

    console.log(`[${new Date().toISOString()}] ${role} connected: ${userId}`);

    users.set(userId, { ws, userId, role, lastPing: Date.now() });
    ws.send(JSON.stringify({ type: 'registered', userId, role }));

    ws.on('message', (data) => {
        try {
            handleMessage(userId, role, JSON.parse(data.toString()), ws);
        } catch (e) {
            console.error('Parse error:', e);
        }
    });

    ws.on('close', () => {
        console.log(`[${new Date().toISOString()}] ${role} disconnected: ${userId}`);
        users.delete(userId);
        cleanupUserCalls(userId);
        cleanupAudioRelay(userId);
    });

    ws.on('error', (err) => console.error(`WebSocket error for ${userId}:`, err));

    // Heartbeat
    const pingInterval = setInterval(() => {
        const user = users.get(userId);
        if (user && ws.readyState === WebSocket.OPEN) {
            if (Date.now() - user.lastPing > HEARTBEAT_INTERVAL * 2) {
                ws.terminate();
                clearInterval(pingInterval);
            } else {
                ws.ping();
            }
        } else {
            clearInterval(pingInterval);
        }
    }, HEARTBEAT_INTERVAL);
    ws.on('pong', () => { const user = users.get(userId); if (user) user.lastPing = Date.now(); });
});

// ============================================================
// MESSAGE HANDLING
// ============================================================
function handleMessage(fromUserId, fromRole, message, ws) {
    switch (message.type) {
        case 'register':
            const user = users.get(fromUserId);
            if (user) user.fcmToken = message.fcmToken || '';
            console.log(`Registered ${fromUserId} (${fromRole}) with FCM token`);
            // Send registered confirmation to client
            ws.send(JSON.stringify({ type: 'registered', userId: fromUserId }));
            break;

        case 'offer':
            handleOffer(fromUserId, message);
            break;

        case 'answer':
            handleAnswer(fromUserId, message);
            break;

        case 'candidate':
            handleCandidate(fromUserId, message);
            break;

        case 'accept':
            handleAccept(fromUserId, message);
            break;

        case 'end':
            handleEndCall(fromUserId, message);
            break;

        case 'reject':
            handleRejectCall(fromUserId, message);
            break;

        case 'audio-relay-join':
            handleAudioRelayJoin(fromUserId, fromRole, message, ws);
            break;

        case 'audio-data':
            handleAudioData(fromUserId, message);
            break;

        case 'audio-relay-leave':
            handleAudioRelayLeave(fromUserId);
            break;

        case 'ping':
            ws.send(JSON.stringify({ type: 'pong' }));
            break;
    }
}

function handleOffer(fromUserId, message) {
    const { callId, sdp, to } = message;
    const targetUser = users.get(to);
    if (!targetUser) {
        sendToUser(fromUserId, { type: 'error', message: 'User not available' });
        return;
    }
    pendingCalls.set(callId, { from: fromUserId, to, offer: sdp, status: 'ringing', createdAt: Date.now() });
    sendToUser(to, { type: 'offer', callId, sdp, from: fromUserId });
}

function handleAnswer(fromUserId, message) {
    const call = pendingCalls.get(message.callId);
    if (call) {
        call.status = 'connected';
        sendToUser(call.from, { type: 'answer', callId: message.callId, sdp: message.sdp });
    }
}

function handleCandidate(fromUserId, message) {
    const call = pendingCalls.get(message.callId);
    if (call) {
        const targetUserId = call.from === fromUserId ? call.to : call.from;
        sendToUser(targetUserId, {
            type: 'candidate',
            callId: message.callId,
            candidate: message.candidate,
            sdpMid: message.sdpMid,
            sdpMLineIndex: message.sdpMLineIndex
        });
    }
}

function handleAccept(fromUserId, message) {
    const call = pendingCalls.get(message.callId);
    if (call) {
        call.status = 'accepted';
        sendToUser(call.from, { type: 'call_accepted', callId: message.callId });
    }
}

function handleEndCall(fromUserId, message) {
    const call = pendingCalls.get(message.callId);
    if (call) {
        const otherUserId = call.from === fromUserId ? call.to : call.from;
        sendToUser(otherUserId, { type: 'call_ended', callId: message.callId });
        cleanupAudioRelayForCall(message.callId);
        pendingCalls.delete(message.callId);
    }
}

function handleRejectCall(fromUserId, message) {
    const call = pendingCalls.get(message.callId);
    if (call) {
        sendToUser(call.from, { type: 'call_rejected', callId: message.callId });
        cleanupAudioRelayForCall(message.callId);
        pendingCalls.delete(message.callId);
    }
}

function cleanupUserCalls(userId) {
    for (const [callId, call] of pendingCalls.entries()) {
        if (call.from === userId || call.to === userId) {
            const otherUserId = call.from === userId ? call.to : call.from;
            sendToUser(otherUserId, { type: 'call_ended', callId });
            cleanupAudioRelayForCall(callId);
            pendingCalls.delete(callId);
        }
    }
}

function cleanupAudioRelayForCall(callId) {
    for (const [relayId, relay] of audioRelays.entries()) {
        if (relay.callId === callId) {
            if (relay.jarvisWs) relay.jarvisWs.send(JSON.stringify({ type: 'audio-relay-close' }));
            if (relay.phoneWs) relay.phoneWs.send(JSON.stringify({ type: 'audio-relay-close' }));
            audioRelays.delete(relayId);
            break;
        }
    }
}

function cleanupAudioRelay(userId) {
    for (const [relayId, relay] of audioRelays.entries()) {
        if (relay.jarvisWs === users.get(userId)?.ws || relay.phoneWs === users.get(userId)?.ws) {
            if (relay.jarvisWs) relay.jarvisWs.send(JSON.stringify({ type: 'audio-relay-close' }));
            if (relay.phoneWs) relay.phoneWs.send(JSON.stringify({ type: 'audio-relay-close' }));
            audioRelays.delete(relayId);
            break;
        }
    }
}

// ============================================================
// AUDIO RELAY: Phone mic -> Server -> JARVIS, JARVIS speaks -> Server -> Phone
// ============================================================
function handleAudioRelayJoin(userId, role, message, ws) {
    const { relayId, callId } = message;

    if (!audioRelays.has(relayId)) {
        audioRelays.set(relayId, {
            callId,
            jarvisWs: role === 'jarvis' ? ws : null,
            phoneWs: role === 'phone' ? ws : null,
            connected: false,
            createdAt: Date.now()
        });
    } else {
        const relay = audioRelays.get(relayId);
        if (role === 'jarvis') relay.jarvisWs = ws;
        if (role === 'phone') relay.phoneWs = ws;

        if (relay.jarvisWs && relay.phoneWs) {
            relay.connected = true;
            relay.jarvisWs.send(JSON.stringify({ type: 'audio-relay-ready', relayId }));
            relay.phoneWs.send(JSON.stringify({ type: 'audio-relay-ready', relayId }));
            console.log(`Audio relay ${relayId} connected for call ${callId}`);
        }
    }
}

function handleAudioData(fromUserId, message) {
    const { relayId, audioData } = message;
    const relay = audioRelays.get(relayId);
    if (!relay || !relay.connected) return;

    const targetWs = relay.jarvisWs === users.get(fromUserId)?.ws ? relay.phoneWs : relay.jarvisWs;
    if (targetWs && targetWs.readyState === WebSocket.OPEN) {
        targetWs.send(JSON.stringify({
            type: 'audio-data',
            audioData: message.audioData,
            sampleRate: message.sampleRate,
            channels: message.channels
        }));
    }
}

function handleAudioRelayLeave(userId) {
    for (const [relayId, relay] of audioRelays.entries()) {
        if (relay.jarvisWs === users.get(userId)?.ws || relay.phoneWs === users.get(userId)?.ws) {
            if (relay.jarvisWs) relay.jarvisWs.send(JSON.stringify({ type: 'audio-relay-close' }));
            if (relay.phoneWs) relay.phoneWs.send(JSON.stringify({ type: 'audio-relay-close' }));
            audioRelays.delete(relayId);
            break;
        }
    }
}

// ============================================================
// REST API
// ============================================================
app.post('/api/call', (req, res) => {
    const { from, to, message } = req.body;
    if (!from || !to) {
        return res.status(400).json({ error: 'from and to required' });
    }
    const callId = `call_${uuidv4()}`;
    const caller = users.get(from);
    const callee = users.get(to);
    if (!caller) {
        return res.status(404).json({ error: 'Caller not connected' });
    }
    if (!callee) {
        return res.status(404).json({ error: 'Callee not connected' });
    }
    console.log(`Initiating call from ${from} to ${to}`);
    const sent = sendToUser(to, {
        type: 'incoming_call',
        callId,
        from,
        message: message || 'JARVIS is calling...'
    });
    if (sent) {
        res.json({ success: true, callId });
    } else {
        res.status(500).json({ error: 'Failed to send call notification' });
    }
});

app.get('/health', (req, res) => {
    res.json({ status: 'ok', users: users.size, pendingCalls: pendingCalls.size, audioRelays: audioRelays.size, timestamp: new Date().toISOString() });
});

app.get('/stats', (req, res) => {
    const userList = Array.from(users.entries()).map(([id, data]) => ({
        userId: id,
        role: data.role,
        connected: data.ws?.readyState === WebSocket.OPEN,
        hasFcmToken: !!data.fcmToken
    }));
    res.json({ users: userList, pendingCalls: pendingCalls.size, audioRelays: audioRelays.size });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
    console.log(`[${new Date().toISOString()}] JARVIS Signaling + Audio Relay Server running on port ${PORT}`);
    console.log(`WebSocket: ws://localhost:${PORT}?userId=<ID>&role=<phone|jarvis>`);
    console.log(`REST API: http://localhost:${PORT}/api/call`);
    console.log(`Health: http://localhost:${PORT}/health`);
});