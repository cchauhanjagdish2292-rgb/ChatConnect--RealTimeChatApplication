
const express = require('express');
const mongoose = require('mongoose');
const bcrypt = require('bcryptjs');
const session = require('express-session');
const http = require('http');
const { Server } = require('socket.io');
const crypto = require('crypto');

const User = require('./models/User');
const Message = require('./models/Message');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

// SESSION SETUP
const sessionMiddleware = session({
    secret: 'chatconnect-secret-key',
    resave: false,
    saveUninitialized: false,
    cookie: {
        httpOnly: true,
        sameSite: 'lax',
        secure: false,
        maxAge: 24 * 60 * 60 * 1000
    }
});

// MIDDLEWARE
app.use(express.static('public'));
app.use(express.urlencoded({ extended: true }));
app.use(express.json());
app.use(sessionMiddleware);

io.engine.use(sessionMiddleware);

// EJS SETUP
app.set('view engine', 'ejs');

// MONGODB CONNECTION
mongoose.connect('mongodb://127.0.0.1:27017/real_time_chat_db')
    .then(() => console.log('MongoDB Connected Successfully'))
    .catch(err => console.log('MongoDB Connection Error:', err));

// LOGIN CHECK
function requireLogin(req, res, next) {
    if (!req.session.userId) {
        return res.redirect('/login');
    }
    next();
}

// ALLOWED ROOMS
const allowedRooms = [
    'General Chat',
    'Gaming Zone',
    'Music Lounge',
    'Technology Talk',
    'Study Group',
    'Friends Corner'
];

// ONLINE USERS TRACKING
const onlineUsers = new Map();

function getRoomOnlineUsers(roomName) {
    const users = new Map();

    for (const user of onlineUsers.values()) {
        if (user.room === roomName) {
            users.set(user.userId, user.userName);
        }
    }

    return Array.from(users.values());
}

function updateOnlineUsers(roomName) {
    if (!roomName) return;

    io.to(roomName).emit(
        'online-users',
        getRoomOnlineUsers(roomName)
    );
}

// ======================================
// VOICE AND VIDEO CALL TRACKING
// ======================================

const activeCalls = new Map();
const userActiveCalls = new Map();

function finishCall(callId, eventName, userId) {
    const call = activeCalls.get(callId);

    if (!call) return;

    const otherUserId =
        call.callerId === userId
            ? call.receiverId
            : call.callerId;

    io.to('user:' + otherUserId).emit(eventName, {
        callId: callId,
        userId: userId
    });

    io.to('user:' + userId).emit(eventName, {
        callId: callId,
        userId: userId
    });

    activeCalls.delete(callId);

    userActiveCalls.delete(call.callerId);
    userActiveCalls.delete(call.receiverId);
}

// SOCKET.IO
io.on('connection', (socket) => {

    const userId = socket.request.session?.userId;
    const userName = socket.request.session?.userName;

    if (!userId || !userName) {
        socket.disconnect(true);
        return;
    }

    console.log(userName + ' connected');

    // PERSONAL ROOM FOR PRIVATE MESSAGES
    socket.join('user:' + userId);

    // ======================================
    // START VOICE / VIDEO CALL
    // ======================================

    socket.on('call-user', async (data) => {
        try {
            if (!data ||
                !mongoose.Types.ObjectId.isValid(data.receiverId)) {
                return;
            }

            const receiverId = String(data.receiverId);
            const callerId = String(userId);
            const callType = data.callType;

            if (receiverId === callerId) return;

            if (!['voice', 'video'].includes(callType)) {
                return;
            }

            // Check whether caller is already in a call
            if (userActiveCalls.has(callerId)) {
                socket.emit('call-failed', {
                    message: 'You are already in another call.'
                });
                return;
            }

            // Check whether receiver is already in a call
            if (userActiveCalls.has(receiverId)) {
                socket.emit('call-failed', {
                    message: 'This user is already in another call.'
                });
                return;
            }

            // Check whether receiver exists
            const receiver = await User.findById(receiverId);

            if (!receiver) {
                socket.emit('call-failed', {
                    message: 'User not found.'
                });
                return;
            }

            // Check whether receiver is online
            const receiverSockets =
                await io.in('user:' + receiverId).fetchSockets();

            if (receiverSockets.length === 0) {
                socket.emit('call-failed', {
                    message: 'This user is offline.'
                });
                return;
            }

            const callId = crypto.randomUUID();

            const callData = {
                callerId: callerId,
                receiverId: receiverId,
                callerName: userName,
                receiverName: receiver.name,
                callType: callType,
                status: 'ringing'
            };

            activeCalls.set(callId, callData);

            userActiveCalls.set(callerId, callId);
            userActiveCalls.set(receiverId, callId);

            // Notify receiver
            io.to('user:' + receiverId).emit('incoming-call', {
                callId: callId,
                callerId: callerId,
                callerName: userName,
                callType: callType
            });

            // Notify caller
            socket.emit('call-ringing', {
                callId: callId,
                receiverId: receiverId,
                receiverName: receiver.name,
                callType: callType
            });

        } catch (error) {
            console.log('Start Call Error:', error);

            socket.emit('call-failed', {
                message: 'Unable to start call.'
            });
        }
    });

    // ======================================
    // ACCEPT CALL
    // ======================================

    socket.on('accept-call', (data) => {
        if (!data || !data.callId) return;

        const call = activeCalls.get(data.callId);

        if (!call) return;

        if (String(userId) !== call.receiverId) return;

        if (call.status !== 'ringing') return;

        call.status = 'accepted';

        activeCalls.set(data.callId, call);

        io.to('user:' + call.callerId).emit('call-accepted', {
            callId: data.callId,
            receiverId: call.receiverId,
            receiverName: call.receiverName,
            callType: call.callType
        });

        socket.emit('call-accepted-confirmation', {
            callId: data.callId,
            callerId: call.callerId,
            callerName: call.callerName,
            callType: call.callType
        });
    });

    // ======================================
    // REJECT CALL
    // ======================================

    socket.on('reject-call', (data) => {
        if (!data || !data.callId) return;

        const call = activeCalls.get(data.callId);

        if (!call) return;

        if (String(userId) !== call.receiverId) return;

        finishCall(
            data.callId,
            'call-rejected',
            String(userId)
        );
    });

    // ======================================
    // END CALL
    // ======================================

    socket.on('end-call', (data) => {
        if (!data || !data.callId) return;

        const call = activeCalls.get(data.callId);

        if (!call) return;

        if (
            String(userId) !== call.callerId &&
            String(userId) !== call.receiverId
        ) {
            return;
        }

        finishCall(
            data.callId,
            'call-ended',
            String(userId)
        );
    });

    // ======================================
    // WEBRTC OFFER
    // ======================================

    socket.on('webrtc-offer', (data) => {
        if (!data || !data.callId || !data.offer) return;

        const call = activeCalls.get(data.callId);

        if (!call || call.status !== 'accepted') return;

        if (String(userId) !== call.callerId) return;

        io.to('user:' + call.receiverId).emit('webrtc-offer', {
            callId: data.callId,
            offer: data.offer,
            fromUserId: String(userId)
        });
    });

    // ======================================
    // WEBRTC ANSWER
    // ======================================

    socket.on('webrtc-answer', (data) => {
        if (!data || !data.callId || !data.answer) return;

        const call = activeCalls.get(data.callId);

        if (!call || call.status !== 'accepted') return;

        if (String(userId) !== call.receiverId) return;

        io.to('user:' + call.callerId).emit('webrtc-answer', {
            callId: data.callId,
            answer: data.answer,
            fromUserId: String(userId)
        });
    });

    // ======================================
    // WEBRTC ICE CANDIDATE
    // ======================================

    socket.on('webrtc-ice-candidate', (data) => {
        if (!data || !data.callId || !data.candidate) return;

        const call = activeCalls.get(data.callId);

        if (!call || call.status !== 'accepted') return;

        const senderId = String(userId);

        let receiverId;

        if (senderId === call.callerId) {
            receiverId = call.receiverId;
        } else if (senderId === call.receiverId) {
            receiverId = call.callerId;
        } else {
            return;
        }

        io.to('user:' + receiverId).emit(
            'webrtc-ice-candidate',
            {
                callId: data.callId,
                candidate: data.candidate,
                fromUserId: senderId
            }
        );
    });

    // JOIN PUBLIC ROOM
    socket.on('join-room', async (roomName) => {
        try {
            if (!allowedRooms.includes(roomName)) return;

            const previousRoom = socket.data.currentRoom;

            if (previousRoom) {
                socket.to(previousRoom).emit('user-stop-typing', {
                    sender: userName
                });

                socket.leave(previousRoom);
                onlineUsers.delete(socket.id);

                updateOnlineUsers(previousRoom);
            }

            socket.join(roomName);
            socket.data.currentRoom = roomName;

            onlineUsers.set(socket.id, {
                userId: userId,
                userName: userName,
                room: roomName
            });

            console.log(userName + ' joined ' + roomName);

            updateOnlineUsers(roomName);

            const oldMessages = await Message.find({
                room: roomName,
                receiver: null
            })
            .sort({ createdAt: 1 })
            .limit(100)
            .populate('sender', 'name');

            socket.emit('chat-history', oldMessages.map(msg => ({
                sender: msg.sender?.name || 'User',
                message: msg.message,
                time: msg.createdAt.toLocaleTimeString()
            })));

        } catch (error) {
            console.log('Chat History Error:', error);
        }
    });

    // PUBLIC CHAT TYPING START
    socket.on('typing', () => {
        const roomName = socket.data.currentRoom;

        if (roomName && allowedRooms.includes(roomName)) {
            socket.to(roomName).emit('user-typing', {
                sender: userName
            });
        }
    });

    // PUBLIC CHAT TYPING STOP
    socket.on('stop-typing', () => {
        const roomName = socket.data.currentRoom;

        if (roomName && allowedRooms.includes(roomName)) {
            socket.to(roomName).emit('user-stop-typing', {
                sender: userName
            });
        }
    });

    // LEAVE PUBLIC ROOM
    socket.on('leave-room', (roomName) => {
        if (allowedRooms.includes(roomName)) {

            socket.to(roomName).emit('user-stop-typing', {
                sender: userName
            });

            socket.leave(roomName);
            socket.data.currentRoom = null;

            onlineUsers.delete(socket.id);

            updateOnlineUsers(roomName);
        }
    });

    // SEND PUBLIC MESSAGE
    socket.on('chat-message', async (data) => {
        try {
            if (!data || !allowedRooms.includes(data.room)) return;
            if (socket.data.currentRoom !== data.room) return;

            const messageText = String(data.message || '').trim();

            if (!messageText || messageText.length > 1000) return;

            const savedMessage = new Message({
                sender: userId,
                receiver: null,
                room: data.room,
                message: messageText,
                messageType: 'text'
            });

            await savedMessage.save();

            const messageData = {
                sender: userName,
                message: messageText,
                room: data.room,
                time: savedMessage.createdAt.toLocaleTimeString()
            };

            io.to(data.room).emit('receive-message', messageData);

            socket.to(data.room).emit('user-stop-typing', {
                sender: userName
            });

        } catch (error) {
            console.log('Message Save Error:', error);
            socket.emit('message-error', 'Message could not be saved.');
        }
    });

    // PRIVATE CHAT HISTORY
    socket.on('get-private-history', async (otherUserId) => {
        try {
            if (!mongoose.Types.ObjectId.isValid(otherUserId)) return;
            if (otherUserId === userId) return;

            const otherUser = await User.findById(otherUserId);
            if (!otherUser) return;

            const messages = await Message.find({
                room: null,
                deletedFor: { $ne: userId },
                $or: [
                    {
                        sender: userId,
                        receiver: otherUserId
                    },
                    {
                        sender: otherUserId,
                        receiver: userId
                    }
                ]
            })
            .sort({ createdAt: 1 })
            .limit(200)
            .populate('sender', 'name');

            socket.emit('private-chat-history', {
                otherUserId: otherUserId,
                messages: messages.map(msg => ({
                    _id: msg._id.toString(),
                    senderId: msg.sender?._id.toString(),
                    sender: msg.sender?.name || 'User',
                    message: msg.isDeletedForEveryone
                        ? 'This message was deleted'
                        : msg.message,
                    edited: msg.edited || false,
                    isDeletedForEveryone: msg.isDeletedForEveryone || false,
                    time: msg.createdAt.toLocaleTimeString()
                }))
            });

        } catch (error) {
            console.log('Private Chat History Error:', error);
        }
    });

    // SEND PRIVATE MESSAGE
    socket.on('private-message', async (data) => {
        try {
            if (!data || !mongoose.Types.ObjectId.isValid(data.receiverId)) {
                return;
            }

            if (data.receiverId === userId) return;

            const messageText = String(data.message || '').trim();

            if (!messageText || messageText.length > 1000) return;

            const receiver = await User.findById(data.receiverId);

            if (!receiver) {
                socket.emit('private-message-error', 'User not found.');
                return;
            }

            const savedMessage = new Message({
                sender: userId,
                receiver: data.receiverId,
                room: null,
                message: messageText,
                messageType: 'text'
            });

            await savedMessage.save();

            const messageData = {
                _id: savedMessage._id.toString(),
                senderId: userId,
                sender: userName,
                receiverId: data.receiverId,
                message: messageText,
                edited: false,
                isDeletedForEveryone: false,
                time: savedMessage.createdAt.toLocaleTimeString()
            };

            io.to('user:' + userId).emit(
                'receive-private-message',
                messageData
            );

            io.to('user:' + data.receiverId).emit(
                'receive-private-message',
                messageData
            );

        } catch (error) {
            console.log('Private Message Error:', error);
            socket.emit(
                'private-message-error',
                'Private message could not be sent.'
            );
        }
    });

    // EDIT OWN PRIVATE MESSAGE
    socket.on('edit-private-message', async (data) => {
        try {
            if (!data ||
                !mongoose.Types.ObjectId.isValid(data.messageId) ||
                !mongoose.Types.ObjectId.isValid(data.receiverId)) {
                return;
            }

            const newText = String(data.message || '').trim();

            if (!newText || newText.length > 1000) return;

            const message = await Message.findOne({
                _id: data.messageId,
                sender: userId,
                receiver: data.receiverId,
                room: null,
                isDeletedForEveryone: { $ne: true }
            });

            if (!message) {
                socket.emit('private-message-error', 'You can only edit your own messages.');
                return;
            }

            message.message = newText;
            message.edited = true;

            await message.save();

            const updateData = {
                messageId: message._id.toString(),
                senderId: userId,
                receiverId: data.receiverId,
                message: newText,
                edited: true
            };

            io.to('user:' + userId).emit(
                'private-message-edited',
                updateData
            );

            io.to('user:' + data.receiverId).emit(
                'private-message-edited',
                updateData
            );

        } catch (error) {
            console.log('Edit Private Message Error:', error);
            socket.emit('private-message-error', 'Message could not be edited.');
        }
    });

    // DELETE PRIVATE MESSAGE FOR ME
    socket.on('delete-private-message-for-me', async (data) => {
        try {
            if (!data ||
                !mongoose.Types.ObjectId.isValid(data.messageId) ||
                !mongoose.Types.ObjectId.isValid(data.otherUserId)) {
                return;
            }

            const message = await Message.findOne({
                _id: data.messageId,
                room: null,
                $or: [
                    {
                        sender: userId,
                        receiver: data.otherUserId
                    },
                    {
                        sender: data.otherUserId,
                        receiver: userId
                    }
                ],
                deletedFor: { $ne: userId }
            });

            if (!message) return;

            await Message.updateOne(
                { _id: message._id },
                { $addToSet: { deletedFor: userId } }
            );

            io.to('user:' + userId).emit(
                'private-message-deleted-for-me',
                {
                    messageId: message._id.toString(),
                    userId: userId
                }
            );

        } catch (error) {
            console.log('Delete For Me Error:', error);
            socket.emit('private-message-error', 'Message could not be deleted.');
        }
    });

    // DELETE OWN PRIVATE MESSAGE FOR EVERYONE
    socket.on('delete-private-message-for-everyone', async (data) => {
        try {
            if (!data ||
                !mongoose.Types.ObjectId.isValid(data.messageId) ||
                !mongoose.Types.ObjectId.isValid(data.receiverId)) {
                return;
            }

            const message = await Message.findOne({
                _id: data.messageId,
                sender: userId,
                receiver: data.receiverId,
                room: null,
                isDeletedForEveryone: { $ne: true }
            });

            if (!message) {
                socket.emit('private-message-error', 'You can only delete your own messages for everyone.');
                return;
            }

            message.isDeletedForEveryone = true;
            message.message = 'This message was deleted';

            await message.save();

            const deleteData = {
                messageId: message._id.toString(),
                senderId: userId,
                receiverId: data.receiverId,
                message: 'This message was deleted',
                isDeletedForEveryone: true
            };

            io.to('user:' + userId).emit(
                'private-message-deleted-for-everyone',
                deleteData
            );

            io.to('user:' + data.receiverId).emit(
                'private-message-deleted-for-everyone',
                deleteData
            );

        } catch (error) {
            console.log('Delete For Everyone Error:', error);
            socket.emit('private-message-error', 'Message could not be deleted for everyone.');
        }
    });

    // PRIVATE TYPING START
    socket.on('private-typing', (receiverId) => {
        if (!mongoose.Types.ObjectId.isValid(receiverId)) return;

        io.to('user:' + receiverId).emit('private-user-typing', {
            senderId: userId,
            sender: userName
        });
    });

    // PRIVATE TYPING STOP
    socket.on('private-stop-typing', (receiverId) => {
        if (!mongoose.Types.ObjectId.isValid(receiverId)) return;

        io.to('user:' + receiverId).emit('private-user-stop-typing', {
            senderId: userId
        });
    });

    // DISCONNECT
    socket.on('disconnect', () => {

        const roomName = socket.data.currentRoom;

        if (roomName) {
            socket.to(roomName).emit('user-stop-typing', {
                sender: userName
            });
        }

        onlineUsers.delete(socket.id);

        if (roomName) {
            updateOnlineUsers(roomName);
        }

        // End active call if this user disconnects
        const activeCallId = userActiveCalls.get(String(userId));

        if (activeCallId) {
            finishCall(
                activeCallId,
                'call-ended',
                String(userId)
            );
        }

        console.log(userName + ' disconnected');
    });

});

// HOME
app.get('/', (req, res) => {
    res.sendFile(__dirname + '/public/index.html');
});

// REGISTER PAGE
app.get('/register', (req, res) => {
    res.render('register');
});

// REGISTER BACKEND
app.post('/register', async (req, res) => {
    try {
        const { name, email, password, confirmPassword } = req.body;

        if (!name || !email || !password || !confirmPassword) {
            return res.send('Please fill all fields.');
        }

        if (password !== confirmPassword) {
            return res.send('Passwords do not match.');
        }

        const existingUser = await User.findOne({
            email: email.trim()
        });

        if (existingUser) {
            return res.send('Email already registered. Please login.');
        }

        const hashedPassword = await bcrypt.hash(password, 10);

        const newUser = new User({
            name: name.trim(),
            email: email.trim(),
            password: hashedPassword
        });

        await newUser.save();

        res.redirect('/login');

    } catch (error) {
        console.log('Registration Error:', error);
        res.status(500).send('Registration Failed.');
    }
});

// LOGIN PAGE
app.get('/login', (req, res) => {
    res.render('login');
});

// LOGIN BACKEND
app.post('/login', async (req, res) => {
    try {
        const { email, password } = req.body;

        const user = await User.findOne({
            email: email.trim()
        });

        if (!user) {
            return res.send('User not found. Please Register.');
        }

        const isMatch = await bcrypt.compare(password, user.password);

        if (!isMatch) {
            return res.send('Incorrect Password. Please try again.');
        }

        req.session.userId = user._id.toString();
        req.session.userName = user.name;

        res.redirect('/dashboard');

    } catch (error) {
        console.log('Login Error:', error);
        res.status(500).send('Login Failed.');
    }
});

// DASHBOARD
app.get('/dashboard', requireLogin, (req, res) => {
    res.render('dashboard', {
        userName: req.session.userName
    });
});

// PUBLIC CHAT
app.get('/public-chat', requireLogin, (req, res) => {
    res.render('public-chat');
});

// PRIVATE CHAT
app.get('/private-chat', requireLogin, async (req, res) => {
    try {
        const users = await User.find({
            _id: { $ne: req.session.userId }
        }).select('name email');

        res.render('private-chat', {
            users: users,
            currentUserId: req.session.userId,
            currentUserName: req.session.userName
        });

    } catch (error) {
        console.log('Private Chat Page Error:', error);
        res.status(500).send('Unable to open Private Chat.');
    }
});

// PROFILE
app.get('/profile', requireLogin, async (req, res) => {
    try {
        const user = await User.findById(req.session.userId);

        if (!user) return res.redirect('/login');

        res.render('profile', {
            userName: user.name,
            userEmail: user.email
        });

    } catch (error) {
        console.log('Profile Error:', error);
        res.status(500).send('Unable to load Profile.');
    }
});

// EDIT PROFILE PAGE
app.get('/edit-profile', requireLogin, async (req, res) => {
    try {
        const user = await User.findById(req.session.userId);

        if (!user) return res.redirect('/login');

        res.render('edit-profile', {
            userName: user.name,
            userEmail: user.email
        });

    } catch (error) {
        console.log('Edit Profile Error:', error);
        res.status(500).send('Unable to open Edit Profile.');
    }
});

// EDIT PROFILE BACKEND
app.post('/edit-profile', requireLogin, async (req, res) => {
    try {
        const { name, email } = req.body;

        if (!name || !email) {
            return res.send('Please fill all fields.');
        }

        const existingUser = await User.findOne({
            email: email.trim(),
            _id: { $ne: req.session.userId }
        });

        if (existingUser) {
            return res.send('This email is already registered.');
        }

        const user = await User.findById(req.session.userId);

        if (!user) return res.redirect('/login');

        user.name = name.trim();
        user.email = email.trim();

        await user.save();

        req.session.userName = user.name;

        res.redirect('/profile');

    } catch (error) {
        console.log('Update Profile Error:', error);
        res.status(500).send('Unable to update Profile.');
    }
});

// SETTINGS
app.get('/settings', requireLogin, (req, res) => {
    res.render('settings');
});

// LOGOUT
app.get('/logout', (req, res) => {
    req.session.destroy(error => {
        if (error) {
            return res.status(500).send('Logout Failed.');
        }

        res.redirect('/login');
    });
});

// SERVER START
const PORT = 3000;

server.listen(PORT, () => {
    console.log(`Server is running on port ${PORT}`);
});
