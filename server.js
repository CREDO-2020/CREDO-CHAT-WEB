// server.js
const WebSocket = require('ws');
const http = require('http');
const express = require('express');
const url = require('url');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// Store rooms and their users
const rooms = new Map(); // roomId -> { users: Map(userId -> { user, ws }) }

// Broadcast to all users in a room
function broadcastToRoom(roomId, data, excludeUserId = null) {
    const room = rooms.get(roomId);
    if (!room) return;
    
    const message = JSON.stringify(data);
    room.users.forEach((userData, userId) => {
        if (userId !== excludeUserId && userData.ws.readyState === WebSocket.OPEN) {
            userData.ws.send(message);
        }
    });
}

// Send online users list to all clients in a room
function updateOnlineUsers(roomId) {
    const room = rooms.get(roomId);
    if (!room) return;
    
    const onlineUsers = Array.from(room.users.values()).map(userData => userData.user);
    broadcastToRoom(roomId, {
        type: 'online_users',
        users: onlineUsers
    });
}

wss.on('connection', (ws, req) => {
    console.log('Client connected');
    
    // Parse room ID from URL query parameters
    const parsedUrl = url.parse(req.url, true);
    const roomId = parsedUrl.query.room || 'default';
    
    // Ensure room exists
    if (!rooms.has(roomId)) {
        rooms.set(roomId, { users: new Map() });
    }
    
    const room = rooms.get(roomId);
    
    ws.on('message', (data) => {
        try {
            const message = JSON.parse(data);
            
            switch (message.type) {
                case 'user_join':
                    // Store user connection in the room
                    room.users.set(message.user.id, {
                        user: message.user,
                        ws: ws
                    });
                    
                    // Notify others about new user
                    broadcastToRoom(roomId, {
                        type: 'user_join',
                        user: message.user
                    }, message.user.id);
                    
                    // Send updated online users list
                    updateOnlineUsers(roomId);
                    break;
                    
                case 'message':
                    // Broadcast message to all users in the room
                    broadcastToRoom(roomId, {
                        type: 'message',
                        content: message.content,
                        timestamp: message.timestamp,
                        sender: message.sender
                    });
                    break;
                    
                case 'typing_start':
                    // Broadcast typing indicator to room
                    broadcastToRoom(roomId, {
                        type: 'typing_start',
                        user: message.user
                    }, message.user.id);
                    break;
                    
                case 'typing_stop':
                    // Broadcast stop typing to room
                    broadcastToRoom(roomId, {
                        type: 'typing_stop',
                        userId: message.user.id
                    }, message.user.id);
                    break;
            }
            
        } catch (error) {
            console.error('Error parsing message:', error);
        }
    });
    
    ws.on('close', () => {
        // Find and remove disconnected user from the room
        let disconnectedUserId = null;
        room.users.forEach((userData, userId) => {
            if (userData.ws === ws) {
                disconnectedUserId = userId;
            }
        });
        
        if (disconnectedUserId) {
            const disconnectedUser = room.users.get(disconnectedUserId).user;
            room.users.delete(disconnectedUserId);
            
            // Notify others about user leaving
            broadcastToRoom(roomId, {
                type: 'user_leave',
                userId: disconnectedUserId
            });
            
            // Update online users list
            updateOnlineUsers(roomId);
            
            console.log(`User ${disconnectedUser.name} disconnected from room ${roomId}`);
            
            // Remove room if empty
            if (room.users.size === 0) {
                rooms.delete(roomId);
                console.log(`Room ${roomId} deleted (empty)`);
            }
        }
    });
});

const PORT = process.env.PORT || 8080;
server.listen(PORT, () => {
    console.log(`Server running on port ${PORT}`);
});