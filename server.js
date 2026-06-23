// server.js
require('dotenv').config();
const express = require('express'); const http = require('http');
const WebSocket = require('ws'); const path = require('path');
const dns = require('dns');
const mongoose = require('mongoose');
const { Redis } = require('@upstash/redis'); const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');
const cookieParser = require('cookie-parser');
const app = express();
app.use(express.json({ limit: '8mb' }));
app.use(cookieParser());

// Serve static frontend files from the "public" directory
app.use(express.static(path.join( __dirname, 'public')));

app.use((err, req, res, next) => {
    if (err && err.type === 'entity.too.large') {
        return res.status(413).json({ error: 'Image is too large. Please choose a smaller photo.' });
    }
    next(err);
});

// JWT Secret Key
const JWT_SECRET = process.env.JWT_SECRET || 'local_chat_app_development_secret_key_987654321';
const FRESH_START = process.env.FRESH_START === 'true';

// ==========================================
// 1. DATABASE & CACHE INTEGRATION (WITH MOCKS)
// ==========================================

let isMongoConnected = false; let isRedisConnected = false;

// --- A. MongoDB / Mongoose Setup ---
const mongoUri = (process.env.MONGODB_URI || '').trim();
const mongoDbName = process.env.MONGODB_DB_NAME || 'infinity_chat';

function getMongoHost(uri) {
try {
return new URL(uri).hostname;
} catch {
return 'unknown-host';
}
}

function configureMongoDns(uri) {
if (!uri.startsWith('mongodb+srv://')) return;

const configuredServers = process.env.MONGODB_DNS_SERVERS;
const dnsServers = configuredServers
? configuredServers.split(',').map(server => server.trim()).filter(Boolean)
: ['1.1.1.1', '8.8.8.8'];

if (dnsServers.length === 0 || dnsServers.includes('system')) return;

try {
dns.setServers(dnsServers);
if (typeof dns.setDefaultResultOrder === 'function') {
dns.setDefaultResultOrder('ipv4first');
}
console.log(`[SYSTEM] Using DNS servers for MongoDB SRV lookup: ${dnsServers.join(', ')}`);
} catch (err) {
console.warn('[SYSTEM] Could not configure MongoDB DNS servers. Continuing with system DNS.', err.message);
}
}

// In-Memory Database Fallback for development/testing without MongoDB Atlas
const localDbMock = { users: [],
messages: [],
groups: [],
notes: [],
async findUser(username) {
return this.users.find(u => u.username.toLowerCase() === username.toLowerCase());
},
async getAllUsers() {
return this.users.map(u => ({ username: u.username, avatar: u.avatar }));
},
async updateUserAvatar(username, avatar) {
const user = await this.findUser(username);
if (user) user.avatar = avatar;
return user;
},
async createUser(username, hashedPassword, avatar) {
const newUser = {
_id: 'mock_u_' + Math.random().toString(36).substr(2, 9), username,
password: hashedPassword, avatar: avatar ||
`https://api.dicebear.com/7.x/bottts/svg?seed=${username}`, createdAt: new Date()
};
this.users.push(newUser);
return newUser;
},
async getRecentMessages(roomId = 'lounge', limit = 50) {
return this.messages.filter(m => m.roomId === roomId).slice(-limit);
},
async saveMessage(sender, content, type = 'chat', roomId = 'lounge') {
const newMsg = {
_id: 'mock_m_' + Math.random().toString(36).substr(2, 9), sender,
content, type, roomId,
timestamp: new Date()
};
this.messages.push(newMsg);
return newMsg;
},
async createGroup(name, creator, members = [], avatar) {
const newGroup = {
_id: 'mock_g_' + Math.random().toString(36).substr(2, 9), name,
creator,
members: Array.from(new Set([creator, ...members])), avatar: avatar ||
`https://api.dicebear.com/7.x/initials/svg?seed=${encodeURIComponent(name)}&backgroun dColor=6a11cb,2575fc&color=ffffff`,
createdAt: new Date()
};
this.groups.push(newGroup);
return newGroup;
},
async getGroupsForUser(username) {
return this.groups.filter(g => g.members.includes(username));
},
async leaveGroup(groupId, username) {
const group = this.groups.find(g => g._id === groupId);
if (group) {
group.members = group.members.filter(m => m !== username);
}
return group;
},
async updateGroupMembers(groupId, members) {
const group = this.groups.find(g => g._id === groupId);
if (group) {
group.members = Array.from(new Set([...group.members, ...members]));
}
return group;
},
async updateGroupAvatar(groupId, avatar) {
const group = this.groups.find(g => g._id === groupId);
if (group) group.avatar = avatar;
return group;
},
async deleteGroup(groupId) {
const group = this.groups.find(g => g._id === groupId);
if (group) this.groups = this.groups.filter(g => g._id !== groupId);
return group;
},
async saveNote(username, content, avatar) {
this.notes = this.notes.filter(n => n.username !== username);
const note = { username, content, avatar, timestamp: new Date() };
if (content) this.notes.push(note);
return note;
}
};

// Define Mongoose Schemas if Mongo URI exists
let User; let Message; let Group;
let mongoConnectionPromise = Promise.resolve();
if (mongoUri) {
configureMongoDns(mongoUri);
console.log(`[SYSTEM] Attempting to connect to MongoDB Atlas at ${getMongoHost(mongoUri)}...`); mongoConnectionPromise = mongoose.connect(mongoUri, {
serverSelectionTimeoutMS: 5000,
family: 4,
dbName: mongoDbName
})
.then(() => {
isMongoConnected = true;
console.log(`[DATABASE] Successfully connected to MongoDB Atlas database "${mongoDbName}"!`);
})
.catch(err => {
console.error('[DATABASE] MongoDB connection failed. Registration requires MongoDB when MONGODB_URI is configured.', err.message);
throw err;
});

mongoose.connection.on('disconnected', () => {
isMongoConnected = false;
console.warn('[DATABASE] MongoDB disconnected. Registrations are paused until the database reconnects.');
});
mongoose.connection.on('reconnected', () => {
isMongoConnected = true;
console.log('[DATABASE] MongoDB reconnected.');
});

const userSchema = new mongoose.Schema({
username: { type: String, required: true, unique: true, lowercase: true, trim: true },
password: { type: String, required: true }, avatar: { type: String },
createdAt: { type: Date, default: Date.now }
});
User = mongoose.model('User', userSchema);

const messageSchema = new mongoose.Schema({ sender: { type: String, required: true }, content: { type: String, required: true }, type: { type: String, default: 'chat' },
roomId: { type: String, default: 'lounge', index: true }, timestamp: { type: Date, default: Date.now }
});
Message = mongoose.model('Message', messageSchema);

const groupSchema = new mongoose.Schema({ name: { type: String, required: true }, creator: { type: String, required: true }, members: [{ type: String }],
avatar: { type: String },
createdAt: { type: Date, default: Date.now }
});
Group = mongoose.model('Group', groupSchema);
} else {
console.warn('[SYSTEM] MONGODB_URI is not defined. Falling back to IN-MEMORY DATABASE.');
}

function isConfiguredMongoUnavailable() {
return Boolean(mongoUri) && !isMongoConnected;
}

function sendDatabaseUnavailable(res) {
return res.status(503).json({ error: 'Database is not connected. Please try again in a moment.' });
}

// --- B. Upstash Redis Setup ---
const redisUrl = process.env.UPSTASH_REDIS_REST_URL; 
const redisToken = process.env.UPSTASH_REDIS_REST_TOKEN; 
let redis;

//In-memory Redis Fallback for development/testing
const localRedisMock = {
    onlineUsers: new Set(),
    cachedMessages: {},
    async sadd(key, member) {
        this.onlineUsers.add(member);
        return 1;
    },
    async srem(key, member) {
        return this.onlineUsers.delete(member) ? 1 : 0;
    },
    async smembers(key) {
        return Array.from(this.onlineUsers);
    },
    async lrange(key, start, stop) {
        if (!this.cachedMessages[key]) return [];
        return this.cachedMessages[key].slice(start, stop === -1 ? undefined : stop + 1);
    },
    async rpush(key, value) {
        if (!this.cachedMessages[key]) this.cachedMessages[key] = [];
        const parsed =  typeof value === 'string' ? JSON.parse(value) : value;
        this.cachedMessages[key].push(parsed);
        return this.cachedMessages[key].length;
    },
    async ltrim(key, start, stop) {
        if (!this.cachedMessages[key]) return 'OK';
        this.cachedMessages[key] = this.cachedMessages[key].slice(start, stop === -1 ? undefined : stop + 1);
        return 'OK';
    },
    async keys(pattern) {
        if (pattern === 'chat_history:*') {
            return Object.keys(this.cachedMessages).filter(key => key.startsWith('chat_history:'));
        }
        return [];
    },
    async del(...keys) {
        keys.forEach(key => {
            if (key === 'online_users') {
                this.onlineUsers.clear();
            } else {
                delete this.cachedMessages[key];
            }
        });
        return keys.length;
    }
};

if (redisUrl && redisToken) {
    try{
        redis = new Redis({
            url: redisUrl,
            token: redisToken
        });
        isRedisConnected = true;
        console.log('[CACHE] Successfully connected to Upstash Redis REST Client!');
    } catch(err) {
        console.warn('[CACHE] Upstash Redis Configuration failed! Falling back to IN-MEMORY REDIS MOCK.', err.message);
    }
    }else {
        console.warn('[SYSTEM] UPSTASH_RDIS_REST_URL or UPSTASH_REDIS_REST_TOKEN are not defined. Falling back to IN-MEMORY REDIS MOCK.');
    }

    const getRedisClient = () => isRedisConnected ? redis : localRedisMock;

async function clearFreshStartData() {
    if (!FRESH_START) return;

    localDbMock.users = [];
    localDbMock.messages = [];
    localDbMock.groups = [];
    localDbMock.notes = [];
    localRedisMock.onlineUsers.clear();
    localRedisMock.cachedMessages = {};

    if (isMongoConnected) {
        await Promise.all([
            User.deleteMany({}),
            Message.deleteMany({}),
            Group.deleteMany({})
        ]);
        console.log('[SYSTEM] Fresh start enabled: cleared MongoDB users, messages, and groups.');
    }

    if (isRedisConnected) {
        try {
            const historyKeys = await redis.keys('chat_history:*');
            const keysToDelete = ['online_users', ...historyKeys];
            if (keysToDelete.length > 0) {
                await redis.del(...keysToDelete);
            }
            console.log('[SYSTEM] Fresh start enabled: cleared Redis online users and chat history cache.');
        } catch (err) {
            console.warn('[SYSTEM] Fresh start Redis cleanup failed:', err.message);
        }
    }
}

// ==========================================
// 2. AUTHENTICATION MIDDLEWARE & ENDPOINTS
// ==========================================

//Authenticate middleware
const authenticateToken = async (req, res, next) => {
    //Get Token form Cookie or Auth Header
    let token = req.cookies.token;
    if (!token && req.headers['authorization']) {
        const authHeader = req.headers['authorization'];
        if (authHeader.startsWith('Bearer ')) {
            token = authHeader.split(' ')[1];
        }
    }

    if (!token) {
        return res.status(401).json({error: 'Access Denied. No token provided.'});
    }

    try {
        const decoded = jwt.verify(token, JWT_SECRET);
        req.user = decoded;
        next();
    } catch (err) {
        res.status(403).json({error: 'Invalid or expired authentication token.'});
    }
};

// --- REST ROUTES ---

// signup endpoint
app.post('/api/auth/signup', async (req, res) => {
    try {
        let { username, password, avatar } = req.body;
        if (!username || !password) {
            return res.status(400).json({ error: 'Username and password are required.' });
        }
        username = username.trim();
        if(username.length < 3 || username.length > 15) {
            return res.status(400).json({ error: 'Username must be between 3 and 15 characters.' });
        }
        if (isConfiguredMongoUnavailable()) return sendDatabaseUnavailable(res);
        let userExists = false;
        if (isMongoConnected) {
            const existingUser = await User.findOne({ username: username.toLowerCase() });
            if (existingUser) userExists = true;
        } else {
            const existingUser = await localDbMock.findUser(username);
            if (existingUser) userExists = true;
        }
        if (userExists) {
            return res.status(400).json({error: 'Username is already taken.'});
        }

        //Hash password
        const salt = await bcrypt.genSalt(10);
        const hashedPassword = await bcrypt.hash(password, salt);

        //Set default SVG initials avatar if none selected
        if (!avatar) {
            avatar = `https://api.dicebear.com/7.x/initials/svg?seed=${encodeURIComponent(username)}&backgroundColor=6a11cb,2575fc&color=ffffff`;
        }

        //save user
        let user;
        if (isMongoConnected) {
            user = new User({
                username: username,
                password: hashedPassword,
                avatar
            });
            await user.save();
        } else {
            user = await localDbMock.createUser(username, hashedPassword, avatar);
        }
        // Create JWT Token
        const token = jwt.sign(
            { id: user._id, username: user.username, avatar: user.avatar }, 
            JWT_SECRET,
            { expiresIn: '7d' }
            );

        // Store inside cookie
        res.cookie('token', token, {
            httpOnly: true,
            secure: process.env.NODE_ENV === 'production',
            maxAge: 7 * 24 * 60 * 60 * 1000 // 7 days
        });

        //Broadcast new user registration to all active WebSocket clients in real-time
        try {
            const userRegisteredPayload = JSON.stringify({
                type: 'user_registered',
                user: {
                    username: user.username,
                    avatar: user.avatar
         }
         });
         wss.clients.forEach(c => {
            if (c.readyState === WebSocket.OPEN) {
                c.send(userRegisteredPayload);
            }
         });
        } catch (wsErr) {
            console.warn('[WS BROADCAST ERROR] Failed to broadcast new user signup:', wsErr.message);
        }
        res.status(201).json({
            success: true,
            token,
            user: {
                id: user._id,
                username: user.username,
                avatar: user.avatar
            }
        });
    } catch (error) {
        console.error('[SIGNUP ERROR]', error);
        res.status(500).json({ error: 'An internal server error occured during registration.' });
    }
});
//Login endpoint
app.post('/api/auth/login', async (req, res) => {
    try {
        let { username, password } = req.body;
        if (!username || !password) {
            return res.status(400).json({ error: 'Username and password are required.' });
        }
        if (isConfiguredMongoUnavailable()) return sendDatabaseUnavailable(res);
        username = username.trim();

        //Find user
        let user;
        if (isMongoConnected) {
            user = await User.findOne({ username: username.toLowerCase() });
        } else {    
            user = await localDbMock.findUser(username);
        }
        if (!user) {
            return res.status(400).json({ error: 'Invalid username or password.' });
        }

        //Check password
        const isMatch = await bcrypt.compare(password, user.password);
        if (!isMatch) {
            return res.status(400).json({ error: 'Invalid username or password.' });
        }

        //Create JWT Token
        const token = jwt.sign(
            { id: user._id, username: user.username, avatar: user.avatar }, 
            JWT_SECRET,
            { expiresIn: '7d' }
            );

        //Set inside cookie
        res.cookie('token', token, {
            httpOnly: true,
            secure: process.env.NODE_ENV === 'production',
            maxAge: 7 * 24 * 60 * 60 * 1000 //7 days
        });
        res.status(200).json({
            success: true,
            token,
            user: {
                id: user._id,
                username: user.username,
                avatar: user.avatar
            }
        });
    } catch (error) {
        console.error('[LOGIN ERROR]', error);
        res.status(500).json({ error: 'An internal server error occured during login.' });
    }
});

//get current use details
app.get('/api/auth/me', authenticateToken, async (req, res) => {
    try {
        if (isConfiguredMongoUnavailable()) return sendDatabaseUnavailable(res);
        const existingUser = isMongoConnected
            ? await User.findOne({ username: req.user.username.toLowerCase() }, 'username avatar')
            : await localDbMock.findUser(req.user.username);

        if (!existingUser) {
            res.clearCookie('token');
            return res.status(401).json({ error: 'Account no longer exists. Please sign up again.' });
        }

        res.status(200).json({
            success: true,
            user: {
                id: existingUser._id || req.user.id,
                username: existingUser.username,
                avatar: existingUser.avatar
            }
        });
    } catch (error) {
        console.error('[AUTH ME ERROR]', error);
        res.status(500).json({ error: 'Failed to validate current user.' });
    }
});

//Logout endpoint to clear cookie
app.post('/api/auth/logout', (req, res) => {
    res.clearCookie('token');
    res.status(200).json({ success: true, message: 'Logged out successfully.' });
});

// Update current user's profile avatar
app.put('/api/users/me/avatar', authenticateToken, async (req, res) => {
    try {
        const { avatar } = req.body;
        if (!avatar) return res.status(400).json({ error: 'Avatar is required.' });
        const username = String(req.user.username || '').trim().toLowerCase();

        let user;
        if (isMongoConnected) {
            user = await User.findOneAndUpdate(
                { username },
                { avatar },
                { returnDocument: 'after' }
            );
        } else {
            user = await localDbMock.updateUserAvatar(username, avatar);
        }

        if (!user) return res.status(404).json({ error: 'User not found.' });

        const token = jwt.sign(
            { id: user._id || req.user.id, username: user.username, avatar: user.avatar },
            JWT_SECRET,
            { expiresIn: '7d' }
        );
        res.cookie('token', token, {
            httpOnly: true,
            sameSite: 'lax',
            maxAge: 7 * 24 * 60 * 60 * 1000
        });

        const socketSet = userSockets.get(user.username);
        if (socketSet) {
            socketSet.forEach(s => {
                s.avatar = avatar;
                if (s.readyState === WebSocket.OPEN) {
                    s.send(JSON.stringify({ type: 'profile_updated', user: { username: user.username, avatar }, token }));
                }
            });
        }

        broadcastToAll({ type: 'user_profile_updated', user: { username: user.username, avatar } });
        await broadcastOnlineUsers();
        res.status(200).json({ success: true, token, user: { id: user._id, username: user.username, avatar: user.avatar } });
    } catch (error) {
        console.error('[UPDATE AVATAR ERROR]', error);
        res.status(500).json({ error: 'Failed to update avatar.' });
    }
});

//Get list of all registered users
app.get('/api/users', authenticateToken, async (req, res) => {
    try {
        if (isConfiguredMongoUnavailable()) return sendDatabaseUnavailable(res);
        let userList = [];
        if (isMongoConnected) {
            const dbUsers = await User.find({}, 'username avatar');
            userList = dbUsers.map(u => ({ username: u.username, avatar: u.avatar }));
        } else {
            userList = await localDbMock.getAllUsers();
        }
        res.status(200).json({ success: true, users: userList });
    } catch (error) {
        console.error('[GET USERS ERROR]', error);
        res.status(500).json({ error: 'Failed to retrieve users' });
    }
});

// Get groups for the logged-in user
app.get('/api/groups', authenticateToken, async (req, res) => {
    try {
        let groupsList = [];
        if (isMongoConnected) {
            groupsList = await Group.find({ members: req.user.username });
        } else {
            groupsList = await localDbMock.getGroupsForUser(req.user.username);
        }
        res.status(200).json({ success: true, groups: groupsList });
    } catch (error) {
        console.error('[GET GROUPS ERROR]', error);
        res.status(500).json({ error: 'Failed to retrieve groups.' });
    }
});

// Create a new group
app.post('/api/groups', authenticateToken, async (req, res) => {
    try {
        const { name, members } = req.body;
        if (!name || !name.trim()) {
            return res.status(400).json({ error: 'Group name is required.' });
        }
        if (!members || members.length === 0) {
            return res.status(400).json({ error: 'At least one member must be selected to create a group.' });
        }

        const creator = req.user.username;
        let finalMembers = Array.from(new Set([creator, ...(members || [])]));

        const groupAvatar = `https://api.dicebear.com/7.x/initials/svg?seed=${encodeURIComponent(name.trim())}&backgroundColor=6a11cb,2575fc&color=ffffff`;

        let newGroup;
        if (isMongoConnected) {
            newGroup = new Group({
                name: name.trim(),
                creator,
                members: finalMembers,
                avatar: groupAvatar
            });
            await newGroup.save();
        } else {
            newGroup = await localDbMock.createGroup(name.trim(), creator, finalMembers, groupAvatar);
        }

        // Broadcast WebSocket notification to all online members of this group
        const groupCreatedPayload = JSON.stringify({
            type: 'group_created',
            group: newGroup
        });

        finalMembers.forEach(memberUsername => {
            const socketSet = userSockets.get(memberUsername);
            if (socketSet) {
                socketSet.forEach(s => {
                    if (s.readyState === WebSocket.OPEN) {
                        s.send(groupCreatedPayload);
                    }
                });
            }
        });

        res.status(201).json({ success: true, group: newGroup });
    } catch (error) {
        console.error('[CREATE GROUP ERROR]', error);
        res.status(500).json({ error: 'Failed to create group.' });
    }
});

// Leave a group
app.post('/api/groups/:id/leave', authenticateToken, async (req, res) => {
    try {
        const groupId = req.params.id;
        const username = req.user.username;
        let group;
        let oldMembers = [];
        let deleted = false;

        if (isMongoConnected) {
            group = await Group.findById(groupId);
            if (group) {
                oldMembers = [...group.members];
                group.members = group.members.filter(m => m !== username);
                if (group.creator === username && group.members.length > 0) {
                    group.creator = group.members[0];
                }
                if (group.members.length === 0) {
                    await Group.deleteOne({ _id: group._id });
                    deleted = true;
                } else {
                    await group.save();
                }
            }
        } else {
            const tempGroup = localDbMock.groups.find(g => g._id === groupId);
            if (tempGroup) oldMembers = [...tempGroup.members];
            if (tempGroup && tempGroup.creator === username) {
                const nextCreator = tempGroup.members.find(m => m !== username);
                if (nextCreator) tempGroup.creator = nextCreator;
            }
            group = await localDbMock.leaveGroup(groupId, username);
            if (group && group.members.length === 0) {
                localDbMock.groups = localDbMock.groups.filter(g => g._id !== groupId);
                deleted = true;
            }
        }

        if (!group) return res.status(404).json({ error: 'Group not found.' });

        // Broadcast system message to group
        const broadcastPayload = JSON.stringify({
            type: 'system',
            roomId: `group_${group._id}`,
            message: `@${username} left the group.`,
            timestamp: new Date()
        });

        sendToUsers(group.members, broadcastPayload);
        sendToUsers(group.members, { type: 'group_updated', group });
        sendToUsers([username], { type: 'group_left', groupId: String(group._id), deleted });

        res.status(200).json({ success: true, group });
    } catch (err) {
        console.error('[LEAVE GROUP ERROR]', err);
        res.status(500).json({ error: 'Failed to leave group.' });
    }
});

// Update group members
app.put('/api/groups/:id/members', authenticateToken, async (req, res) => {
    try {
        const groupId = req.params.id;
        const { members } = req.body;
        const username = req.user.username;
        let group;
        let oldMembers = [];

        if (!members || members.length === 0) {
            return res.status(400).json({ error: 'Group must have at least one member.' });
        }

        if (isMongoConnected) {
            group = await Group.findById(groupId);
            if (group) {
                if (!group.members.includes(username)) return res.status(403).json({ error: 'Only group members can add people.' });
                oldMembers = [...group.members];
                group.members = Array.from(new Set([...group.members, ...members]));
                await group.save();
            }
        } else {
            const tempGroup = localDbMock.groups.find(g => g._id === groupId);
            if (tempGroup && !tempGroup.members.includes(username)) return res.status(403).json({ error: 'Only group members can add people.' });
            if (tempGroup) oldMembers = [...tempGroup.members];
            group = await localDbMock.updateGroupMembers(groupId, members);
        }

        if (!group) return res.status(404).json({ error: 'Group not found.' });

        // Broadcast system message to group
        const broadcastPayload = JSON.stringify({
            type: 'system',
            roomId: `group_${group._id}`,
            message: `@${username} updated the group members.`,
            timestamp: new Date()
        });

        sendToUsers(group.members, broadcastPayload);

        // Also broadcast group_updated so clients refresh their member lists
        const affectedMembers = Array.from(new Set([...oldMembers, ...group.members]));
        sendToUsers(affectedMembers, { type: 'group_updated', group });

        res.status(200).json({ success: true, group });
    } catch (err) {
        console.error('[UPDATE MEMBERS ERROR]', err);
        res.status(500).json({ error: 'Failed to update members.' });
    }
});

// Delete a group. Only the original/current group creator can delete it.
app.delete('/api/groups/:id', authenticateToken, async (req, res) => {
    try {
        const groupId = req.params.id;
        const username = req.user.username;
        let group;

        if (isMongoConnected) {
            group = await Group.findById(groupId);
            if (group) {
                if (group.creator !== username) {
                    return res.status(403).json({ error: 'Only the group creator can delete this group.' });
                }
                await Group.deleteOne({ _id: group._id });
            }
        } else {
            group = localDbMock.groups.find(g => g._id === groupId);
            if (group) {
                if (group.creator !== username) {
                    return res.status(403).json({ error: 'Only the group creator can delete this group.' });
                }
                await localDbMock.deleteGroup(groupId);
            }
        }

        if (!group) return res.status(404).json({ error: 'Group not found.' });

        sendToUsers(group.members, {
            type: 'group_deleted',
            groupId: String(group._id),
            groupName: group.name,
            deletedBy: username
        });

        res.status(200).json({ success: true, groupId: String(group._id) });
    } catch (err) {
        console.error('[DELETE GROUP ERROR]', err);
        res.status(500).json({ error: 'Failed to delete group.' });
    }
});

// ==========================================
// 3. WEBSOCKET SERVER & REALTIME LOGIC
// ==========================================

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// Map of active connections: username -> Set of sockets (handles multiple tabs for the same user)
const userSockets = new Map();
const activeNotes = new Map();
const WS_HEARTBEAT_INTERVAL_MS = 15000;

function sendToUser(username, payloadText) {
    const socketSet = userSockets.get(username);
    if (!socketSet) return;
    socketSet.forEach(socket => {
        if (socket.readyState === WebSocket.OPEN) socket.send(payloadText);
    });
}

function sendToUsers(usernames, payload) {
    const payloadText = typeof payload === 'string' ? payload : JSON.stringify(payload);
    Array.from(new Set((usernames || []).filter(Boolean))).forEach(username => sendToUser(username, payloadText));
}

function broadcastToAll(payload) {
    const payloadText = typeof payload === 'string' ? payload : JSON.stringify(payload);
    wss.clients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) client.send(payloadText);
    });
}

// Helper to broadcast presence updates
async function broadcastOnlineUsers() {
    try {
        const client = getRedisClient();
        const cachedOnlineUsers = await client.smembers('online_users');
        const onlineUsers = cachedOnlineUsers.filter(username => userSockets.has(username));
        const staleUsers = cachedOnlineUsers.filter(username => !userSockets.has(username));
        await Promise.all(staleUsers.map(username => client.srem('online_users', username)));
        let registeredUsers = [];
        if (isMongoConnected) {
            const dbUsers = await User.find({}, 'username avatar');
            registeredUsers = dbUsers.map(u => ({ username: u.username, avatar: u.avatar }));
        } else {
            registeredUsers = await localDbMock.getAllUsers();
        }

        const userMap = new Map(registeredUsers.map(u => [u.username, { username: u.username, avatar: u.avatar || '' }]));
        onlineUsers.forEach(username => {
            const socketSet = userSockets.get(username);
            let avatar = userMap.get(username)?.avatar || '';
            if (socketSet && socketSet.size > 0) {
                const firstSocket = Array.from(socketSet)[0];
                avatar = firstSocket.avatar || avatar;
            }
            if (!avatar) {
                avatar = `https://api.dicebear.com/7.x/initials/svg?seed=${encodeURIComponent(username)}&backgroundColor=00f2fe,4facfe&color=ffffff`;
            }
            userMap.set(username, { username, avatar });
        });
        const users = Array.from(userMap.values()).map(user => ({
            ...user,
            online: onlineUsers.includes(user.username)
        }));

        const payload = JSON.stringify({
            type: 'online_list',
            users
        });

        wss.clients.forEach(client => {
            if (client.readyState === WebSocket.OPEN) {
                client.send(payload);
            }
        });
    } catch (err) {
        console.error('[PRESENCE BROADCAST ERROR]', err);
    }
}

wss.on('connection', async (ws, req) => {
    // Authenticate WS connection using URL token
    // e.g. ws://localhost:3000?token=xxxx
    const urlParams = new URLSearchParams(req.url.split('?')[1]);
    const token = urlParams.get('token');

    let decodedUser;
    try {
        if (!token) throw new Error('No authentication token provided.');
        decodedUser = jwt.verify(token, JWT_SECRET);
    } catch (err) {
        console.log('[WS] Connection rejected: Unauthenticated client.', err.message);
        ws.send(JSON.stringify({
            type: 'system',
            message: 'Authentication failed. Closing connection.'
        }));
        ws.close(4001, 'Unauthorized');
        return;
    }

    const { username, avatar } = decodedUser;
    ws.username = username;
    ws.avatar = avatar;
    ws.isAlive = true;
    ws.cleanedUp = false;
    ws.on('pong', () => {
        ws.isAlive = true;
    });

    // Track active connection
    if (!userSockets.has(username)) {
        userSockets.set(username, new Set());
    }
    userSockets.get(username).add(ws);
    console.log(`[WS] User ${username} connected. Total client tabs: ${userSockets.get(username).size}`);

    // Add to Redis online list
    const client = getRedisClient();
    await client.sadd('online_users', username);

    // Welcome system message
    ws.send(JSON.stringify({
        type: 'system',
        message: `Welcome to the secure chat, @${username}! Connection authenticated.`
    }));

    // Broadcast updated online presence list
    await broadcastOnlineUsers();

    // Send recent message history to the newly connected user
    try {
        const cacheKey = 'chat_history:lounge';
        const cachedRaw = await client.lrange(cacheKey, 0, -1);
        let history = [];

        if (cachedRaw && cachedRaw.length > 0) {
            history = cachedRaw.map(item => typeof item === 'string' ? JSON.parse(item) : item);
        } else {
            // Redis cache miss: Query MongoDB (or localDbMock) and fill cache
            if (isMongoConnected) {
                const dbMsgs = await Message.find({ roomId: 'lounge' }).sort({ timestamp: -1 }).limit(50);
                history = dbMsgs.reverse().map(m => ({
                    type: 'chat',
                    id: m._id.toString(),
                    roomId: 'lounge',
                    username: m.sender,
                    message: m.content,
                    timestamp: m.timestamp,
                    avatar: `https://api.dicebear.com/7.x/initials/svg?seed=${encodeURIComponent(m.sender)}&backgroundColor=00f2fe,4facfe&color=ffffff`
                }));
            } else {
                const mockMsgs = await localDbMock.getRecentMessages('lounge', 50);
                history = mockMsgs.map(m => ({
                    type: 'chat',
                    id: m._id,
                    roomId: m.roomId,
                    username: m.sender,
                    message: m.content,
                    timestamp: m.timestamp,
                    avatar: `https://api.dicebear.com/7.x/initials/svg?seed=${encodeURIComponent(m.sender)}&backgroundColor=00f2fe,4facfe&color=ffffff`
                }));
            }

            // Fill cache back asynchronously
            for (const msg of history) {
                await client.rpush(cacheKey, JSON.stringify(msg));
            }
            await client.ltrim(cacheKey, -50, -1);
        }

        // Send history to user
        if (history.length > 0) {
        ws.send(JSON.stringify({
            type: 'history',
            roomId: 'lounge',
            messages: history
        }));
        }
        ws.send(JSON.stringify({
            type: 'notes_list',
            notes: Array.from(activeNotes.values())
        }));
    } catch (err) {
        console.error('[WS] Failed to load chat history:', err.message);
    }

    // Handle messages
    ws.on('message', async (rawData) => {
        try {
            const parsedData = JSON.parse(rawData.toString());

            // Utility to check group membership
            const checkGroupMembership = async (roomId, uname) => {
                if (!roomId.startsWith('group_')) return true;
                const groupId = roomId.replace('group_', '');
                if (isMongoConnected) {
                    if (mongoose.Types.ObjectId.isValid(groupId)) {
                        const grp = await Group.findById(groupId);
                        return grp && grp.members.includes(uname);
                    }
                    return false;
                } else {
                    const grp = localDbMock.groups.find(g => g._id === groupId);
                    return grp && grp.members.includes(uname);
                }
            };

            const broadcastToRoom = async (roomId, payloadText) => {
                if (roomId === 'lounge') {
                    wss.clients.forEach(c => {
                        if (c.readyState === WebSocket.OPEN) c.send(payloadText);
                    });
                } else if (roomId.startsWith('dm_')) {
                    const users = roomId.substring(3).split('_');
                    users.forEach(u => {
                        const socketSet = userSockets.get(u);
                        if (socketSet) socketSet.forEach(s => {
                            if (s.readyState === WebSocket.OPEN) s.send(payloadText);
                        });
                    });
                } else if (roomId.startsWith('group_')) {
                    const groupId = roomId.replace('group_', '');
                    let groupMembers = [];
                    if (isMongoConnected) {
                        if (mongoose.Types.ObjectId.isValid(groupId)) {
                            const grp = await Group.findById(groupId);
                            if (grp) groupMembers = grp.members;
                        }
                    } else {
                        const grp = localDbMock.groups.find(g => g._id === groupId);
                        if (grp) groupMembers = grp.members;
                    }
                    groupMembers.forEach(u => {
                        const socketSet = userSockets.get(u);
                        if (socketSet) socketSet.forEach(s => {
                            if (s.readyState === WebSocket.OPEN) s.send(payloadText);
                        });
                    });
                }
            };

            // A. Handle History Fetch Request
            if (parsedData.type === 'get_history') {
                const targetRoomId = parsedData.roomId || 'lounge';
                if (!(await checkGroupMembership(targetRoomId, username))) {
                    ws.send(JSON.stringify({ type: 'system', message: 'Access denied: You are not a member of this group.' }));
                    return;
                }
                const cacheKey = `chat_history:${targetRoomId}`;
                const cachedRaw = await client.lrange(cacheKey, 0, -1);
                let history = [];

                if (cachedRaw && cachedRaw.length > 0) {
                    history = cachedRaw.map(item => typeof item === 'string' ? JSON.parse(item) : item);
                } else {
                    if (isMongoConnected) {
                        const dbMsgs = await Message.find({ roomId: targetRoomId }).sort({ timestamp: -1 }).limit(50);
                        history = dbMsgs.reverse().map(m => ({
                            type: 'chat',
                            id: m._id.toString(),
                            roomId: targetRoomId,
                            username: m.sender,
                            message: m.content,
                            timestamp: m.timestamp,
                            avatar: `https://api.dicebear.com/7.x/initials/svg?seed=${encodeURIComponent(m.sender)}&backgroundColor=00f2fe,4facfe&color=ffffff`
                        }));
                    } else {
                        const mockMsgs = await localDbMock.getRecentMessages(targetRoomId, 50);
                        history = mockMsgs.map(m => ({
                            type: 'chat',
                            id: m._id,
                            roomId: m.roomId,
                            username: m.sender,
                            message: m.content,
                            timestamp: m.timestamp,
                            avatar: `https://api.dicebear.com/7.x/initials/svg?seed=${encodeURIComponent(m.sender)}&backgroundColor=00f2fe,4facfe&color=ffffff`
                        }));
                    }

                    for (const msg of history) {
                        await client.rpush(cacheKey, JSON.stringify(msg));
                    }
                    await client.ltrim(cacheKey, -50, -1);
                }

                ws.send(JSON.stringify({
                    type: 'history',
                    roomId: targetRoomId,
                    messages: history
                }));
                return;
            }

            if (parsedData.type === 'message_seen') {
                const targetRoomId = parsedData.roomId || 'lounge';
                if (!parsedData.messageId || !(await checkGroupMembership(targetRoomId, username))) return;
                const seenPayload = JSON.stringify({
                    type: 'message_seen',
                    roomId: targetRoomId,
                    messageId: parsedData.messageId,
                    user: { username, avatar: ws.avatar },
                    timestamp: new Date()
                });
                await broadcastToRoom(targetRoomId, seenPayload);
                return;
            }

            if (parsedData.type === 'note_update') {
                const content = (parsedData.note || '').trim().slice(0, 120);
                const note = { username, content, avatar: ws.avatar, timestamp: new Date() };
                if (content) activeNotes.set(username, note);
                else activeNotes.delete(username);
                if (!isMongoConnected) await localDbMock.saveNote(username, content, ws.avatar);
                const notePayload = JSON.stringify({
                    type: 'note_update',
                    note
                });
                wss.clients.forEach(c => {
                    if (c.readyState === WebSocket.OPEN) c.send(notePayload);
                });
                return;
            }

            // B. Handle New Message Sending
            const content = parsedData.message || '';
            const attachment = parsedData.attachment || null;
            const textToSave = content.trim();
            const hasAttachment = !!attachment;
            if (!textToSave && !hasAttachment) return;

            const targetRoomId = parsedData.roomId || 'lounge';
            if (!(await checkGroupMembership(targetRoomId, username))) {
                ws.send(JSON.stringify({ type: 'system', message: 'Access denied: You are not a member of this group.' }));
                return;
            }

            // Form message payload
            let savedMessageId = 'msg_' + Date.now() + '_' + Math.random().toString(36).slice(2, 8);
            const payload = {
                type: 'chat',
                id: savedMessageId,
                roomId: targetRoomId,
                username: username,
                avatar: ws.avatar,
                message: textToSave || (attachment?.kind === 'poll' ? 'Poll sent' : 'Shared content'),
                timestamp: new Date()
            };
            if (hasAttachment) {
                payload.attachment = attachment;
            }

            // Save to Database (MongoDB or localMock)
            const saveContent = textToSave || (attachment?.kind === 'poll' ? 'Poll sent' : 'Shared content');
            if (isMongoConnected) {
                const newDbMsg = new Message({
                    sender: username,
                    content: saveContent,
                    roomId: targetRoomId
                });
                await newDbMsg.save();
                payload.id = newDbMsg._id.toString();
            } else {
                const newDbMsg = await localDbMock.saveMessage(username, saveContent, 'chat', targetRoomId);
                payload.id = newDbMsg._id;
            }

            // Push to Redis Cache (trim to keep last 50)
            const cacheKey = `chat_history:${targetRoomId}`;
            await client.rpush(cacheKey, JSON.stringify(payload));
            await client.ltrim(cacheKey, -50, -1);

            // Broadcast routing logic
            const broadcastPayload = JSON.stringify(payload);

            if (targetRoomId === 'lounge') {
                wss.clients.forEach(c => {
                    if (c.readyState === WebSocket.OPEN) {
                        c.send(broadcastPayload);
                    }
                });
            } else if (targetRoomId.startsWith('dm_')) {
                let otherUser = targetRoomId.substring(3);
                if (otherUser.startsWith(`${username}_`)) {
                    otherUser = otherUser.substring(username.length + 1);
                } else if (otherUser.endsWith(`_${username}`)) {
                    otherUser = otherUser.substring(0, otherUser.length - username.length - 1);
                }
                const parts = [username, otherUser];
                parts.forEach(u => {
                    const socketSet = userSockets.get(u);
                    if (socketSet) {
                        socketSet.forEach(s => {
                            if (s.readyState === WebSocket.OPEN) {
                                s.send(broadcastPayload);
                            }
                        });
                    }
                });
            } else if (targetRoomId.startsWith('group_')) {
                const groupId = targetRoomId.replace('group_', '');
                let groupMembers = [];
                if (isMongoConnected) {
                    if (mongoose.Types.ObjectId.isValid(groupId)) {
                        const grp = await Group.findById(groupId);
                        if (grp) groupMembers = grp.members;
                    }
                } else {
                    const grp = localDbMock.groups.find(g => g._id === groupId);
                    if (grp) groupMembers = grp.members;
                }

                groupMembers.forEach(u => {
                    const socketSet = userSockets.get(u);
                    if (socketSet) {
                        socketSet.forEach(s => {
                            if (s.readyState === WebSocket.OPEN) {
                                s.send(broadcastPayload);
                            }
                        });
                    }
                });
            }
        } catch (error) {
            console.error('[WS] Error processing message:', error.message);
        }
    });

    async function cleanupClientSocket() {
        if (ws.cleanedUp) return;
        ws.cleanedUp = true;
        const socketSet = userSockets.get(username);
        if (socketSet) {
            socketSet.delete(ws);
            if (socketSet.size === 0) {
                userSockets.delete(username);
                // Remove from online list in Redis since all user tabs are closed
                await client.srem('online_users', username);
                console.log(`[WS] User ${username} fully logged off.`);
                // Broadcast updated list
                await broadcastOnlineUsers();
            } else {
                console.log(`[WS] Closed a tab for ${username}. Remaining tabs: ${socketSet.size}`);
            }
        }
    }

    // Close Handler
    ws.on('close', cleanupClientSocket);
    ws.on('error', (err) => {
        console.warn(`[WS] Socket error for ${username}:`, err.message);
        cleanupClientSocket().catch(cleanupErr => {
            console.warn('[WS] Socket cleanup after error failed:', cleanupErr.message);
        });
    });
});

const heartbeatInterval = setInterval(() => {
    wss.clients.forEach(ws => {
        if (ws.isAlive === false) {
            ws.terminate();
            return;
        }
        ws.isAlive = false;
        try {
            ws.ping();
        } catch {
            ws.terminate();
        }
    });
}, WS_HEARTBEAT_INTERVAL_MS);

wss.on('close', () => {
    clearInterval(heartbeatInterval);
});

// REST push notification route
app.post('/api/notify', authenticateToken, async (req, res) => {
    const { notification } = req.body;
    if (!notification) {
        return res.status(400).json({ error: "Missing 'notification' parameter in request body." });
    }
    console.log(`[HTTP REST] Admin notification broadcast: ${notification}`);
    const notificationPayload = JSON.stringify({
        type: 'notification',
        message: notification,
        timestamp: new Date()
    });
    let activeReceivers = 0;
    wss.clients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) {
            client.send(notificationPayload);
            activeReceivers++;
        }
    });
    res.status(200).json({
        success: true,
        message: `Notification pushed to ${activeReceivers} active client sessions.`
    });
});

// Start the combined HTTP and WebSocket Server
const PORT = Number(process.env.PORT) || 3000;
const MAX_PORT_ATTEMPTS = 10;
let activePort = PORT;
let portAttempts = 0;
let serverStarted = false;
let portRetryScheduled = false;

function listenOnPort(port) {
    activePort = port;
    server.listen(port, () => {
        serverStarted = true;
        console.log(`[SYSTEM] Server listening on http://localhost:${port}`);
        console.log('[SYSTEM] Ready for Local Sandbox connection! Mocks enabled for zero-config startup.');
    });
}

function handleStartupError(err) {
    if (portRetryScheduled) return;

    if (err.code === 'EADDRINUSE' && !serverStarted && Number.isInteger(activePort) && portAttempts < MAX_PORT_ATTEMPTS) {
        portAttempts++;
        const nextPort = activePort + 1;
        console.warn(`[SYSTEM] Port ${activePort} is already in use. Trying http://localhost:${nextPort} instead...`);
        portRetryScheduled = true;
        return setTimeout(() => {
            portRetryScheduled = false;
            listenOnPort(nextPort);
        }, 50);
    }

    console.error('[SYSTEM] Server startup error:', err);
    process.exit(1);
}

server.on('error', handleStartupError);
wss.on('error', handleStartupError);
async function startServer() {
    await mongoConnectionPromise;
    await clearFreshStartData();
    listenOnPort(PORT);
}

startServer().catch(err => {
    console.error('[SYSTEM] Failed to start server:', err.message);
    process.exit(1);
});

// Update group photo
app.put('/api/groups/:id/avatar', authenticateToken, async (req, res) => {
    try {
        const groupId = req.params.id;
        const { avatar } = req.body;
        const username = req.user.username;
        if (!avatar) return res.status(400).json({ error: 'Group photo is required.' });

        let group;
        if (isMongoConnected) {
            group = await Group.findById(groupId);
            if (group) {
                if (!group.members.includes(username)) return res.status(403).json({ error: 'Only group members can change the group photo.' });
                group.avatar = avatar;
                await group.save();
            }
        } else {
            const tempGroup = localDbMock.groups.find(g => g._id === groupId);
            if (tempGroup && !tempGroup.members.includes(username)) return res.status(403).json({ error: 'Only group members can change the group photo.' });
            group = await localDbMock.updateGroupAvatar(groupId, avatar);
        }

        if (!group) return res.status(404).json({ error: 'Group not found.' });
        const updatePayload = JSON.stringify({ type: 'group_updated', group });
        group.members.forEach(u => {
            const socketSet = userSockets.get(u);
            if (socketSet) {
                socketSet.forEach(s => {
                    if (s.readyState === WebSocket.OPEN) s.send(updatePayload);
                });
            }
        });
        res.status(200).json({ success: true, group });
    } catch (err) {
        console.error('[UPDATE GROUP AVATAR ERROR]', err);
        res.status(500).json({ error: 'Failed to update group photo.' });
    }
});
