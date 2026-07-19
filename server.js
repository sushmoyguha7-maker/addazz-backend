// ============================================
// Backend API - Node.js + Express + Firebase
// FCM Notification with Firestore + Video Call Signaling
// ============================================

// Step 1: Install Dependencies
// npm install express firebase-admin cors dotenv socket.io

// ============================================
// .env File (আপনার credentials এখানে রাখুন)
// ============================================
/*
FIREBASE_PROJECT_ID=addaz-1904f
FIREBASE_PRIVATE_KEY=আপনার private key
FIREBASE_CLIENT_EMAIL=আপনার client email
PORT=5000
*/

// ============================================
// server.js (Main Backend File)
// ============================================

const express = require('express');
const admin = require('firebase-admin');
const cors = require('cors');
const http = require('http');
const { Server } = require('socket.io');
require('dotenv').config();

const app = express();
const httpServer = http.createServer(app);
const io = new Server(httpServer, {
  cors: { origin: '*' }
});

// Middleware
app.use(cors());
app.use(express.json());

// ============================================
// Video Call Signaling (WebRTC 1:1)
// ============================================
const onlineUsers = {};

io.on('connection', (socket) => {
  console.log(`🔌 Socket connected: ${socket.id}`);

  socket.on('register', (userId) => {
    onlineUsers[userId] = socket.id;
    socket.userId = userId;
    console.log(`✅ User registered for calls: ${userId}`);
  });

  socket.on('call-user', ({ toUserId, fromUserId, offer, fromName }) => {
    const targetSocketId = onlineUsers[toUserId];
    if (targetSocketId) {
      io.to(targetSocketId).emit('incoming-call', { fromUserId, offer, fromName });
    } else {
      socket.emit('call-failed', { reason: 'User is offline' });
    }
  });

  socket.on('answer-call', ({ toUserId, answer }) => {
    const targetSocketId = onlineUsers[toUserId];
    if (targetSocketId) {
      io.to(targetSocketId).emit('call-answered', { answer });
    }
  });

  socket.on('ice-candidate', ({ toUserId, candidate }) => {
    const targetSocketId = onlineUsers[toUserId];
    if (targetSocketId) {
      io.to(targetSocketId).emit('ice-candidate', { candidate });
    }
  });

  socket.on('end-call', ({ toUserId }) => {
    const targetSocketId = onlineUsers[toUserId];
    if (targetSocketId) {
      io.to(targetSocketId).emit('call-ended');
    }
  });

  socket.on('reject-call', ({ toUserId }) => {
    const targetSocketId = onlineUsers[toUserId];
    if (targetSocketId) {
      io.to(targetSocketId).emit('call-rejected');
    }
  });

  socket.on('disconnect', () => {
    if (socket.userId) {
      delete onlineUsers[socket.userId];
      console.log(`🔌 User disconnected: ${socket.userId}`);
    }
  });
});

// ============================================
// Firebase Admin SDK Initialize করুন
// ============================================

const serviceAccount = {
  type: "service_account",
  project_id: process.env.FIREBASE_PROJECT_ID,
  private_key_id: "xxx",
  private_key: process.env.FIREBASE_PRIVATE_KEY.replace(/\\n/g, '\n'),
  client_email: process.env.FIREBASE_CLIENT_EMAIL,
  client_id: "xxx",
  auth_uri: "https://accounts.google.com/o/oauth2/auth",
  token_uri: "https://oauth2.googleapis.com/token",
  auth_provider_x509_cert_url: "https://www.googleapis.com/oauth2/v1/certs",
  client_x509_cert_url: "xxx"
};

admin.initializeApp({
  credential: admin.credential.cert(serviceAccount),
  databaseURL: 'https://addaz-1904f.firebaseio.com'
});

const db = admin.firestore();
const messaging = admin.messaging();

// ============================================
// API 1: FCM Token Save করা
// ============================================

app.post('/api/saveFCMToken', async (req, res) => {
  try {
    const { userId, fcmToken } = req.body;

    if (!userId || !fcmToken) {
      return res.status(400).json({ 
        success: false, 
        error: 'userId এবং fcmToken প্রয়োজন' 
      });
    }

    await db.collection('users').doc(userId).update({
      fcmToken: fcmToken,
      lastTokenUpdate: new Date(),
      isActive: true
    });

    console.log(`✅ FCM Token saved for user: ${userId}`);

    return res.json({ 
      success: true, 
      message: 'FCM Token saved successfully',
      userId: userId
    });

  } catch (error) {
    console.error('❌ Error saving FCM token:', error);
    return res.status(500).json({ 
      success: false, 
      error: error.message 
    });
  }
});

// ============================================
// API 2: Message পাঠানো + Notification Send করা
// ============================================

app.post('/api/sendMessage', async (req, res) => {
  try {
    const { fromUserId, toUserId, messageText } = req.body;

    if (!fromUserId || !toUserId || !messageText) {
      return res.status(400).json({ 
        success: false, 
        error: 'সব তথ্য প্রয়োজন' 
      });
    }

    const messageData = {
      fromUserId: fromUserId,
      toUserId: toUserId,
      messageText: messageText,
      timestamp: new Date(),
      isRead: false
    };

    const messageRef = await db.collection('messages').add(messageData);
    console.log(`✅ Message saved with ID: ${messageRef.id}`);

    const recipientDoc = await db.collection('users').doc(toUserId).get();

    if (!recipientDoc.exists) {
      console.log(`⚠️ User ${toUserId} not found`);
      return res.json({ 
        success: true, 
        message: 'Message saved but user not found',
        messageSent: false
      });
    }

    const recipientData = recipientDoc.data();
    const fcmToken = recipientData?.fcmToken;

    if (!fcmToken) {
      console.log(`⚠️ No FCM token for user: ${toUserId}`);
      return res.json({ 
        success: true, 
        message: 'Message saved but no FCM token',
        messageSent: false
      });
    }

    const senderDoc = await db.collection('users').doc(fromUserId).get();
    const senderName = senderDoc?.data()?.name || fromUserId;

    const notificationPayload = {
      notification: {
        title: senderName,
        body: messageText.substring(0, 100)
      },
      data: {
        fromUserId: fromUserId,
        messageId: messageRef.id,
        senderName: senderName
      },
      token: fcmToken
    };

    const response = await messaging.send(notificationPayload);
    console.log(`✅ Notification sent successfully: ${response}`);

    return res.json({ 
      success: true, 
      message: 'Message and notification sent successfully',
      messageSent: true,
      messageId: messageRef.id,
      notificationId: response
    });

  } catch (error) {
    console.error('❌ Error sending message:', error);
    return res.status(500).json({ 
      success: false, 
      error: error.message 
    });
  }
});

// ============================================
// API 3: User Profile Update করা (Token refresh)
// ============================================

app.post('/api/updateUserProfile', async (req, res) => {
  try {
    const { userId, name, fcmToken } = req.body;

    if (!userId) {
      return res.status(400).json({ 
        success: false, 
        error: 'userId প্রয়োজন' 
      });
    }

    const updateData = {};
    if (name) updateData.name = name;
    if (fcmToken) updateData.fcmToken = fcmToken;
    updateData.lastUpdated = new Date();

    await db.collection('users').doc(userId).set(updateData, { merge: true });

    console.log(`✅ User profile updated: ${userId}`);

    return res.json({ 
      success: true, 
      message: 'User profile updated successfully'
    });

  } catch (error) {
    console.error('❌ Error updating profile:', error);
    return res.status(500).json({ 
      success: false, 
      error: error.message 
    });
  }
});

// ============================================
// API 4: Test Notification পাঠানো
// ============================================

app.post('/api/testNotification', async (req, res) => {
  try {
    const { toUserId } = req.body;

    if (!toUserId) {
      return res.status(400).json({ 
        success: false, 
        error: 'toUserId প্রয়োজন' 
      });
    }

    const userDoc = await db.collection('users').doc(toUserId).get();
    
    if (!userDoc.exists) {
      return res.status(404).json({ 
        success: false, 
        error: 'User not found' 
      });
    }

    const fcmToken = userDoc.data()?.fcmToken;
    
    if (!fcmToken) {
      return res.status(400).json({ 
        success: false, 
        error: 'No FCM token for this user' 
      });
    }

    const message = {
      notification: {
        title: '🧪 Test Notification',
        body: 'FCM সফলভাবে কাজ করছে!'
      },
      data: {
        messageType: 'test'
      },
      token: fcmToken
    };

    const response = await messaging.send(message);

    return res.json({ 
      success: true, 
      message: 'Test notification sent',
      notificationId: response
    });

  } catch (error) {
    console.error('❌ Error sending test notification:', error);
    return res.status(500).json({ 
      success: false, 
      error: error.message 
    });
  }
});

// ============================================
// API 5: Messages History পাওয়া
// ============================================

app.get('/api/getMessages/:userId/:otherUserId', async (req, res) => {
  try {
    const { userId, otherUserId } = req.params;

    const messagesRef = db.collection('messages')
      .where('fromUserId', 'in', [userId, otherUserId])
      .orderBy('timestamp', 'desc')
      .limit(50);

    const snapshot = await messagesRef.get();
    const messages = [];

    snapshot.forEach(doc => {
      messages.push({
        id: doc.id,
        ...doc.data()
      });
    });

    return res.json({ 
      success: true, 
      messages: messages,
      count: messages.length
    });

  } catch (error) {
    console.error('❌ Error fetching messages:', error);
    return res.status(500).json({ 
      success: false, 
      error: error.message 
    });
  }
});

// ============================================
// Health Check API
// ============================================

app.get('/api/health', (req, res) => {
  res.json({ 
    status: 'OK',
    message: 'Server is running',
    timestamp: new Date()
  });
});

// ============================================
// Server Start করুন
// ============================================

const PORT = process.env.PORT || 5000;
httpServer.listen(PORT, () => {
  console.log(`\n🚀 Server running on http://localhost:${PORT}`);
  console.log(`✅ Firebase Messaging initialized`);
  console.log(`✅ Video call signaling (Socket.io) ready`);
});

// ============================================
// Error Handling
// ============================================

process.on('unhandledRejection', (reason, promise) => {
  console.error('❌ Unhandled Rejection at:', promise, 'reason:', reason);
});

process.on('uncaughtException', (error) => {
  console.error('❌ Uncaught Exception:', error);
});
