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

const users = new Map();
const pendingCalls = new Map();
const HEARTBEAT_INTERVAL = 30000;

function sendToUser(userId, message) {
    const user = users.get(userId);
    if (user && user.ws.readyState === WebSocket.OPEN) { user.ws.send(JSON.stringify(message)); return true; }
    return false;
}

wss.on('connection', (ws, req) => {
    const url = new URL(req.url, `http://${req.headers.host}`);
    const userId = url.searchParams.get('userId');
    if (!userId) { ws.close(4001, 'userId required'); return; }
    console.log(`[${new Date().toISOString()}] User connected: ${userId}`);
    users.set(userId, { ws, userId, fcmToken: '', lastPing: Date.now() });
    ws.send(JSON.stringify({ type: 'registered', userId }));

    ws.on('message', (data) => { try { handleMessage(userId, JSON.parse(data.toString()), ws); } catch (e) { console.error('Parse error:', e); } });
    ws.on('close', () => { console.log(`[${new Date().toISOString()}] User disconnected: ${userId}`); users.delete(userId); pendingCalls.forEach((call, callId) => { if (call.from === userId || call.to === userId) { const otherUserId = call.from === userId ? call.to : call.from; sendToUser(otherUserId, { type: 'call_ended', callId }); pendingCalls.delete(callId); } }); });
    ws.on('error', (err) => console.error(`WebSocket error for ${userId}:`, err));

    const pingInterval = setInterval(() => { const user = users.get(userId); if (user && ws.readyState === WebSocket.OPEN) { if (Date.now() - user.lastPing > HEARTBEAT_INTERVAL * 2) { ws.terminate(); clearInterval(pingInterval); } else { ws.ping(); } } else { clearInterval(pingInterval); } }, HEARTBEAT_INTERVAL);
    ws.on('pong', () => { const user = users.get(userId); if (user) user.lastPing = Date.now(); });
});

function handleMessage(fromUserId, message, ws) {
    switch (message.type) {
        case 'register': const user = users.get(fromUserId); if (user) { user.fcmToken = message.fcmToken || ''; console.log(`Registered ${fromUserId} with FCM token`); } break;
        case 'offer': const { callId, sdp, to } = message; const targetUser = users.get(to); if (!targetUser) { sendToUser(fromUserId, { type: 'error', message: 'User not available' }); return; } pendingCalls.set(callId, { from: fromUserId, to, offer: sdp, status: 'ringing', createdAt: Date.now() }); sendToUser(to, { type: 'offer', callId, sdp, from: fromUserId }); break;
        case 'answer': const call = pendingCalls.get(message.callId); if (call) { call.status = 'connected'; sendToUser(call.from, { type: 'answer', callId: message.callId, sdp: message.sdp }); } break;
        case 'candidate': const callForCandidate = pendingCalls.get(message.callId); if (callForCandidate) { const targetUserId = callForCandidate.from === fromUserId ? callForCandidate.to : callForCandidate.from; sendToUser(targetUserId, { type: 'candidate', callId: message.callId, candidate: message.candidate, sdpMid: message.sdpMid, sdpMLineIndex: message.sdpMLineIndex }); } break;
        case 'accept': const acceptedCall = pendingCalls.get(message.callId); if (acceptedCall) { acceptedCall.status = 'accepted'; sendToUser(acceptedCall.from, { type: 'call_accepted', callId: message.callId }); } break;
        case 'end': const endedCall = pendingCalls.get(message.callId); if (endedCall) { const otherUserId = endedCall.from === fromUserId ? endedCall.to : endedCall.from; sendToUser(otherUserId, { type: 'call_ended', callId: message.callId }); pendingCalls.delete(message.callId); } break;
        case 'reject': const rejectedCall = pendingCalls.get(message.callId); if (rejectedCall) { sendToUser(rejectedCall.from, { type: 'call_rejected', callId: message.callId }); pendingCalls.delete(message.callId); } break;
        case 'ping': ws.send(JSON.stringify({ type: 'pong' })); break;
    }
}

app.post('/api/call', (req, res) => { const { from, to, message } = req.body; if (!from || !to) { return res.status(400).json({ error: 'from and to required' }); } const callId = `call_${uuidv4()}`; const caller = users.get(from); const callee = users.get(to); if (!caller) { return res.status(404).json({ error: 'Caller not connected' }); } if (!callee) { return res.status(404).json({ error: 'Callee not connected' }); } console.log(`Initiating call from ${from} to ${to}`); const sent = sendToUser(to, { type: 'incoming_call', callId, from, message: message || 'JARVIS is calling...' }); if (sent) { res.json({ success: true, callId }); } else { res.status(500).json({ error: 'Failed to send call notification' }); } });
app.get('/health', (req, res) => { res.json({ status: 'ok', users: users.size, pendingCalls: pendingCalls.size, timestamp: new Date().toISOString() }); });
app.get('/stats', (req, res) => { const userList = Array.from(users.entries()).map(([id, data]) => ({ userId: id, connected: data.ws.readyState === WebSocket.OPEN, hasFcmToken: !!data.fcmToken })); res.json({ users: userList, pendingCalls: pendingCalls.size }); });

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => { console.log(`[${new Date().toISOString()}] Signaling server running on port ${PORT}`); console.log(`WebSocket: ws://localhost:${PORT}?userId=<USER_ID>`); console.log(`REST API: http://localhost:${PORT}/api/call`); console.log(`Health: http://localhost:${PORT}/health`); });