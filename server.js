
// ============================================
// Backend API - Node.js + Express + Firebase
// FCM Notification with Firestore
// ============================================

// Step 1: Install Dependencies
// npm install express firebase-admin cors dotenv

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
// Video Call Signaling (WebRTC 1:1)
// ============================================
// userId -> socket.id ম্যাপিং, কাকে কল করতে হবে সেটা খুঁজে বের করার জন্য
const onlineUsers = {};

// toUserId -> { timeoutHandle, fromUserId, fromName } — যেসব কল রিং হচ্ছে কিন্তু এখনো answer হয়নি
const pendingCalls = {};

const RING_TIMEOUT_MS = 45 * 1000; // ৪৫ সেকেন্ড রিং করার পরও answer না হলে missed call ধরা হবে

// Missed call হলে FCM push notification পাঠানো + Firestore-এ log রাখার হেল্পার ফাংশন
async function sendMissedCallNotification(toUserId, fromUserId, fromName) {
  // Push notification পাঠানোটাই মূল কাজ — এটা আগে করি, যাতে নিচের log-write এ কোনো
  // সমস্যা (যেমন Firestore rules permission-denied) হলেও notification আটকে না যায়
  try {
    const recipientDoc = await db.collection('users').doc(toUserId).get();
    if (!recipientDoc.exists) {
      console.log(`⚠️ Missed call: user ${toUserId} not found in Firestore`);
    } else {
      const fcmToken = recipientDoc.data()?.fcmToken;
      if (!fcmToken) {
        console.log(`⚠️ Missed call: no FCM token for user ${toUserId}`);
      } else {
        const message = {
          data: {
            title: `📞 Missed call from ${fromName || fromUserId}`,
            body: 'Tap to call back',
            type: 'missed_call',
            fromUserId: String(fromUserId),
            fromName: String(fromName || fromUserId)
          },
          android: {
            priority: 'high'
          },
          apns: {
            headers: { 'apns-priority': '10' }
          },
          token: fcmToken
        };

        const response = await messaging.send(message);
        console.log(`✅ Missed call notification sent to ${toUserId}: ${response}`);
      }
    }
  } catch (error) {
    console.error('❌ Error sending missed call notification:', error);
  }

  // Missed call টা Firestore-এ log করে রাখি (call history/badge count এর জন্য) —
  // এটা আলাদা try/catch এ, যাতে এই write fail করলেও উপরের notification প্রভাবিত না হয়
  try {
    await db.collection('calls').add({
      fromUserId,
      toUserId,
      fromName: fromName || fromUserId,
      status: 'missed',
      timestamp: new Date()
    });
  } catch (error) {
    console.error('❌ Error logging missed call (notification already attempted above):', error);
  }
}

function clearPendingCall(toUserId) {
  if (pendingCalls[toUserId]) {
    clearTimeout(pendingCalls[toUserId].timeoutHandle);
    delete pendingCalls[toUserId];
  }
}

io.on('connection', (socket) => {
  console.log(`🔌 Socket connected: ${socket.id}`);

  // ইউজার অনলাইন হলে নিজের userId রেজিস্টার করবে
  socket.on('register', (userId) => {
    onlineUsers[userId] = socket.id;
    socket.userId = userId;
    console.log(`✅ User registered for calls: ${userId}`);
  });

  // Caller একটা কল শুরু করলে (offer পাঠাবে)
  socket.on('call-user', ({ toUserId, fromUserId, offer, fromName }) => {
    const targetSocketId = onlineUsers[toUserId];

    if (targetSocketId) {
      io.to(targetSocketId).emit('incoming-call', { fromUserId, offer, fromName });

      // রিং টাইমার সেট করি — এই সময়ের মধ্যে answer/reject না হলে missed call হিসেবে গণ্য হবে
      clearPendingCall(toUserId);
      pendingCalls[toUserId] = {
        fromUserId,
        fromName,
        timeoutHandle: setTimeout(() => {
          delete pendingCalls[toUserId];
          io.to(socket.id).emit('call-timeout'); // caller-কে জানাই যে রিসিভার ধরেনি
          sendMissedCallNotification(toUserId, fromUserId, fromName);
        }, RING_TIMEOUT_MS)
      };
    } else {
      // ইউজার অফলাইন — সাথে সাথে missed call push notification পাঠাই
      socket.emit('call-failed', { reason: 'User is offline' });
      sendMissedCallNotification(toUserId, fromUserId, fromName);
    }
  });

  // Receiver কল রিসিভ করলে (answer পাঠাবে)
  socket.on('answer-call', ({ toUserId, answer }) => {
    clearPendingCall(toUserId); // answer হয়ে গেছে, তাই আর missed call টাইমার লাগবে না
    const targetSocketId = onlineUsers[toUserId];
    if (targetSocketId) {
      io.to(targetSocketId).emit('call-answered', { answer });
    }
  });

  // ICE candidates আদান-প্রদান (নেটওয়ার্ক কানেকশনের জন্য প্রয়োজনীয়)
  socket.on('ice-candidate', ({ toUserId, candidate }) => {
    const targetSocketId = onlineUsers[toUserId];
    if (targetSocketId) {
      io.to(targetSocketId).emit('ice-candidate', { candidate });
    }
  });

  // কল কেটে দিলে বা বাতিল করলে (caller নিজেই কেটে দিলে সেটাও missed call)
  socket.on('end-call', ({ toUserId }) => {
    if (pendingCalls[toUserId]) {
      const { fromUserId, fromName } = pendingCalls[toUserId];
      clearPendingCall(toUserId);
      sendMissedCallNotification(toUserId, fromUserId, fromName);
    }
    const targetSocketId = onlineUsers[toUserId];
    if (targetSocketId) {
      io.to(targetSocketId).emit('call-ended');
    }
  });

  // রিসিভার কল reject করলে — এটা missed call না, তাই push notification পাঠানো হয় না
  socket.on('reject-call', ({ toUserId }) => {
    clearPendingCall(toUserId);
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

    // Firestore এ users collection এ token save করুন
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

    // Step 1: Message Firestore এ save করুন
    const messageData = {
      fromUserId: fromUserId,
      toUserId: toUserId,
      messageText: messageText,
      timestamp: new Date(),
      isRead: false
    };

    const messageRef = await db.collection('messages').add(messageData);
    console.log(`✅ Message saved with ID: ${messageRef.id}`);

    // Step 2: Receiver এর FCM token পান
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

    // Step 3: Sender info পান (নাম দেখানোর জন্য)
    const senderDoc = await db.collection('users').doc(fromUserId).get();
    const senderName = senderDoc?.data()?.name || fromUserId;

    // Step 4: Push Notification পাঠান
    const notificationPayload = {
      data: {
        title: senderName,
        body: messageText.substring(0, 100), // প্রথম ১০০ ক্যারেক্টার
        fromUserId: fromUserId,
        messageId: messageRef.id,
        senderName: senderName
      },
      android: {
        priority: 'high'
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

    // User থেকে FCM token পান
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

    // Test notification পাঠান
    const message = {
      data: {
        title: '🧪 Test Notification',
        body: 'FCM সফলভাবে কাজ করছে!',
        messageType: 'test'
      },
      android: {
        priority: 'high'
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

    // Messages query করুন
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
// API 6: Missed Call History পাওয়া
// ============================================

app.get('/api/getMissedCalls/:userId', async (req, res) => {
  try {
    const { userId } = req.params;

    const callsRef = db.collection('calls')
      .where('toUserId', '==', userId)
      .where('status', '==', 'missed')
      .orderBy('timestamp', 'desc')
      .limit(50);

    const snapshot = await callsRef.get();
    const calls = [];

    snapshot.forEach(doc => {
      calls.push({ id: doc.id, ...doc.data() });
    });

    return res.json({
      success: true,
      calls: calls,
      count: calls.length
    });

  } catch (error) {
    console.error('❌ Error fetching missed calls:', error);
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
