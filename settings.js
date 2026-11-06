import express from 'express';
import fs from 'fs-extra';
import path from 'path';
import os from 'os';
import { exec } from 'child_process';
import pino from 'pino';
import moment from 'moment-timezone';
import { Jimp, JimpMime } from 'jimp';
import crypto from 'crypto';
import axios from 'axios';
import * as FileType from 'file-type';
import fetch from 'node-fetch';
import { MongoClient } from 'mongodb';
import { sms, downloadMediaMessage } from './msg.js';
import { fileURLToPath } from 'url';
import { createRequire } from 'module';

import {
  default as makeWASocket,
  useMultiFileAuthState,
  delay,
  getContentType,
  makeCacheableSignalKeyStore,
  Browsers,
  jidNormalizedUser,
  downloadContentFromMessage,
  DisconnectReason
} from 'baileys';

import {
  BOT_NAME_FANCY,
  config,
  NEWSLETTER_CONTEXT,
  MONGO_URI,
  MONGO_DB,
  SETTINGS_URI,
  SETTINGS_DB,
  CHANNEL_REACT_DB
} from './config.js';

import commentsRouter from './comments.js';

const require = createRequire(import.meta.url);
const commandLoader = require('./commandLoader');

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const router = express.Router();
router.use(express.json());

let mongoClient, mongoDB;
let numbersCol, adminsCol, newsletterCol;

async function initMongo() {
  try {
    if (mongoClient && mongoClient.topology && mongoClient.topology.isConnected && mongoClient.topology.isConnected()) return;
  } catch(e){}
  mongoClient = new MongoClient(MONGO_URI, { useNewUrlParser: true, useUnifiedTopology: true });
  await mongoClient.connect();
  mongoDB = mongoClient.db(MONGO_DB);

  numbersCol = mongoDB.collection('numbers');
  adminsCol = mongoDB.collection('admins');
  newsletterCol = mongoDB.collection('newsletter_list');

  await numbersCol.createIndex({ number: 1 }, { unique: true });
  await newsletterCol.createIndex({ jid: 1 }, { unique: true });
  console.log('✅ Mongo initialized (numbers/admins/newsletter) and collections ready');
}

const SAKURA_CAPACITY = 30;
const SAKURA_SHARD_COUNT = Number(config.SAKURA_DB_COUNT || process.env.SAKURA_DB_COUNT || 10);
const SAKURA_BASE_URI = config.SAKURA_DB_URI || process.env.SAKURA_DB_URI || MONGO_URI;

let sakuraClient = null;
const sakuraShards = new Map();
let shardMapCol = null;

async function initShardMap() {
  if (shardMapCol) return;
  await initSettingsMongo();
  shardMapCol = settingsMongoDB.collection('sakura_shard_map');
  await shardMapCol.createIndex({ number: 1 }, { unique: true });
}

async function getSakuraClient() {
  try {
    if (sakuraClient && sakuraClient.topology && sakuraClient.topology.isConnected && sakuraClient.topology.isConnected()) {
      return sakuraClient;
    }
  } catch (e) {}
  sakuraClient = new MongoClient(SAKURA_BASE_URI, { useNewUrlParser: true, useUnifiedTopology: true });
  await sakuraClient.connect();
  console.log(`✅ Connected to sakura cluster (${SAKURA_SHARD_COUNT} db shards: sakuradb-1..${SAKURA_SHARD_COUNT})`);
  return sakuraClient;
}

async function getSakuraShard(index) {
  if (index < 0 || index >= SAKURA_SHARD_COUNT) return null;
  const cached = sakuraShards.get(index);
  if (cached) return cached;
  const client = await getSakuraClient();
  const dbName = `sakuradb-${index + 1}`;
  const db = client.db(dbName);
  const sessionsCol = db.collection('sessions');
  await sessionsCol.createIndex({ number: 1 }, { unique: true }).catch(() => {});
  const shard = { db, sessionsCol };
  sakuraShards.set(index, shard);
  return shard;
}

async function getShardIndexForNumber(number) {
  await initShardMap();
  const doc = await shardMapCol.findOne({ number });
  return doc ? doc.dbIndex : null;
}

async function assignShardForNumber(number) {
  await initShardMap();
  const existing = await shardMapCol.findOne({ number });
  if (existing) return existing.dbIndex;

  for (let i = 0; i < SAKURA_SHARD_COUNT; i++) {
    const shard = await getSakuraShard(i).catch(() => null);
    if (!shard) continue;
    const count = await shard.sessionsCol.countDocuments({});
    if (count < SAKURA_CAPACITY) {
      await shardMapCol.updateOne(
        { number },
        { $set: { number, dbIndex: i, assignedAt: new Date() } },
        { upsert: true }
      );
      return i;
    }
  }
  return null;
}

async function isSakuraFull(number) {
  const existing = await getShardIndexForNumber(number);
  if (existing !== null) return false;
  for (let i = 0; i < SAKURA_SHARD_COUNT; i++) {
    const shard = await getSakuraShard(i).catch(() => null);
    if (!shard) continue;
    const count = await shard.sessionsCol.countDocuments({});
    if (count < SAKURA_CAPACITY) return false;
  }
  return true;
}

async function getSakuraStatus() {
  const shards = [];
  for (let i = 0; i < SAKURA_SHARD_COUNT; i++) {
    const shard = await getSakuraShard(i).catch(() => null);
    const count = shard ? await shard.sessionsCol.countDocuments({}).catch(() => null) : null;
    shards.push({ name: `sakuradb-${i + 1}`, count, capacity: SAKURA_CAPACITY, full: count !== null ? count >= SAKURA_CAPACITY : null });
  }
  const totalUsed = shards.reduce((sum, s) => sum + (s.count || 0), 0);
  const totalCapacity = SAKURA_CAPACITY * SAKURA_SHARD_COUNT;
  return { shards, totalUsed, totalCapacity, allFull: shards.every(s => s.full) };
}

let settingsMongoClient, settingsMongoDB;
let configsCol;

async function initSettingsMongo() {
  try {
    if (settingsMongoClient && settingsMongoClient.topology && settingsMongoClient.topology.isConnected && settingsMongoClient.topology.isConnected()) return;
  } catch (e) {}
  settingsMongoClient = new MongoClient(SETTINGS_URI, { useNewUrlParser: true, useUnifiedTopology: true });
  await settingsMongoClient.connect();
  settingsMongoDB = settingsMongoClient.db(SETTINGS_DB);
  configsCol = settingsMongoDB.collection('configs');
  await configsCol.createIndex({ number: 1 }, { unique: true });
  console.log('✅ Settings Mongo initialized (configs collection ready)');
}

async function saveCredsToMongo(number, creds, keys = null) {
  const sanitized = number.replace(/[^0-9]/g, '');
  try {
    const index = await assignShardForNumber(sanitized);
    if (index === null) {
      console.error(`🛑 All sakura DBs are full (${SAKURA_SHARD_COUNT} x ${SAKURA_CAPACITY}). Cannot save session for ${sanitized}.`);
      return { ok: false, full: true };
    }
    const shard = await getSakuraShard(index);
    const now = new Date();
    const doc = { number: sanitized, creds, keys, updatedAt: now };
    await shard.sessionsCol.updateOne({ number: sanitized }, { $set: doc }, { upsert: true });
    await shardMapCol.updateOne({ number: sanitized }, { $set: { updatedAt: now } });
    console.log(`Saved creds to sakuradb-${index + 1} for ${sanitized}`);
    return { ok: true, dbIndex: index };
  } catch (e) {
    console.error('saveCredsToMongo error:', e);
    return { ok: false, error: e.message || e };
  }
}

async function loadCredsFromMongo(number) {
  try {
    const sanitized = number.replace(/[^0-9]/g, '');
    const index = await getShardIndexForNumber(sanitized);
    if (index === null) return null;
    const shard = await getSakuraShard(index);
    if (!shard) return null;
    const doc = await shard.sessionsCol.findOne({ number: sanitized });
    return doc || null;
  } catch (e) { console.error('loadCredsFromMongo error:', e); return null; }
}

async function removeSessionFromMongo(number) {
  try {
    const sanitized = number.replace(/[^0-9]/g, '');
    await initShardMap();
    const index = await getShardIndexForNumber(sanitized);
    if (index !== null) {
      const shard = await getSakuraShard(index);
      if (shard) await shard.sessionsCol.deleteOne({ number: sanitized });
    }
    await shardMapCol.deleteOne({ number: sanitized });
    console.log(`Removed session from sakura shard for ${sanitized}`);
  } catch (e) { console.error('removeSessionFromMongo error:', e); }
}

async function addNumberToMongo(number) {
  try {
    await initMongo();
    const sanitized = number.replace(/[^0-9]/g, '');
    await numbersCol.updateOne({ number: sanitized }, { $set: { number: sanitized } }, { upsert: true });
    console.log(`Added number ${sanitized} to Mongo numbers`);
  } catch (e) { console.error('addNumberToMongo', e); }
}

async function removeNumberFromMongo(number) {
  try {
    await initMongo();
    const sanitized = number.replace(/[^0-9]/g, '');
    await numbersCol.deleteOne({ number: sanitized });
    console.log(`Removed number ${sanitized} from Mongo numbers`);
  } catch (e) { console.error('removeNumberFromMongo', e); }
}

async function getAllNumbersFromMongo() {
  try {
    await initMongo();
    const docs = await numbersCol.find({}).toArray();
    return docs.map(d => d.number);
  } catch (e) { console.error('getAllNumbersFromMongo', e); return []; }
}

async function loadAdminsFromMongo() {
  try {
    await initMongo();
    const docs = await adminsCol.find({}).toArray();
    return docs.map(d => d.jid || d.number).filter(Boolean);
  } catch (e) { console.error('loadAdminsFromMongo', e); return []; }
}

async function addAdminToMongo(jidOrNumber) {
  try {
    await initMongo();
    const doc = { jid: jidOrNumber };
    await adminsCol.updateOne({ jid: jidOrNumber }, { $set: doc }, { upsert: true });
    console.log(`Added admin ${jidOrNumber}`);
  } catch (e) { console.error('addAdminToMongo', e); }
}

async function removeAdminFromMongo(jidOrNumber) {
  try {
    await initMongo();
    await adminsCol.deleteOne({ jid: jidOrNumber });
    console.log(`Removed admin ${jidOrNumber}`);
  } catch (e) { console.error('removeAdminFromMongo', e); }
}

let _newslettersCache = null;
let _newslettersCacheAt = 0;
const NEWSLETTERS_CACHE_TTL_MS = 30 * 1000;

async function addNewsletterToMongo(jid, emojis = []) {
  try {
    await initMongo();
    const doc = { jid, emojis: Array.isArray(emojis) ? emojis : [], addedAt: new Date() };
    await newsletterCol.updateOne({ jid }, { $set: doc }, { upsert: true });
    _newslettersCache = null;
    console.log(`Added newsletter ${jid} -> emojis: ${doc.emojis.join(',')}`);
  } catch (e) { console.error('addNewsletterToMongo', e); throw e; }
}

async function removeNewsletterFromMongo(jid) {
  try {
    await initMongo();
    await newsletterCol.deleteOne({ jid });
    _newslettersCache = null;
    console.log(`Removed newsletter ${jid}`);
  } catch (e) { console.error('removeNewsletterFromMongo', e); throw e; }
}

async function listNewslettersFromMongo() {
  if (_newslettersCache && (Date.now() - _newslettersCacheAt) < NEWSLETTERS_CACHE_TTL_MS) {
    return _newslettersCache;
  }
  try {
    await initMongo();
    const docs = await newsletterCol.find({}).toArray();
    _newslettersCache = docs.map(d => ({ jid: d.jid, emojis: Array.isArray(d.emojis) ? d.emojis : [] }));
    _newslettersCacheAt = Date.now();
    return _newslettersCache;
  } catch (e) { console.error('listNewslettersFromMongo', e); return _newslettersCache || []; }
}

const customSettingsClients = new Map();

async function getCustomConfigsCollection(uri) {
  const cached = customSettingsClients.get(uri);
  if (cached) {
    try {
      if (cached.client.topology && cached.client.topology.isConnected && cached.client.topology.isConnected()) {
        return cached.col;
      }
    } catch (e) {}
  }
  const client = new MongoClient(uri, { useNewUrlParser: true, useUnifiedTopology: true });
  await client.connect();
  const db = client.db(SETTINGS_DB);
  const col = db.collection('configs');
  await col.createIndex({ number: 1 }, { unique: true }).catch(() => {});
  customSettingsClients.set(uri, { client, col });
  return col;
}

async function getSettingsUriForNumber(number) {
  try {
    await initSettingsMongo();
    const sanitized = number.replace(/[^0-9]/g, '');
    const doc = await configsCol.findOne({ number: sanitized }, { projection: { settingsUri: 1 } });
    return (doc && doc.settingsUri) ? doc.settingsUri : null;
  } catch (e) { console.error('getSettingsUriForNumber', e); return null; }
}

async function setSettingsUriForNumber(number, uri) {
  try {
    await initSettingsMongo();
    const sanitized = number.replace(/[^0-9]/g, '');
    if (uri) {
      await configsCol.updateOne(
        { number: sanitized },
        { $set: { number: sanitized, settingsUri: uri } },
        { upsert: true }
      );
    } else {
      await configsCol.updateOne(
        { number: sanitized },
        { $unset: { settingsUri: "" } },
        { upsert: true }
      );
    }
  } catch (e) { console.error('setSettingsUriForNumber', e); }
}

async function resolveConfigsCollectionForNumber(number) {
  const sanitized = number.replace(/[^0-9]/g, '');
  const uri = await getSettingsUriForNumber(sanitized);
  if (uri) {
    try {
      return await getCustomConfigsCollection(uri);
    } catch (e) {
      console.error('settings_uri connect failed, falling back to main DB:', e.message || e);
    }
  }
  await initSettingsMongo();
  return configsCol;
}

async function setUserConfigInMongo(number, conf) {
  try {
    const sanitized = number.replace(/[^0-9]/g, '');
    const col = await resolveConfigsCollectionForNumber(sanitized);
    await col.updateOne({ number: sanitized }, { $set: { number: sanitized, config: conf, updatedAt: new Date() } }, { upsert: true });
  } catch (e) { console.error('setUserConfigInMongo', e); }
}

async function loadUserConfigFromMongo(number) {
  try {
    const sanitized = number.replace(/[^0-9]/g, '');
    const col = await resolveConfigsCollectionForNumber(sanitized);
    const doc = await col.findOne({ number: sanitized });
    return doc ? doc.config : null;
  } catch (e) { console.error('loadUserConfigFromMongo', e); return null; }
}

function generateSettingsPassword() {
  const letters = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
  const digits = '23456789';
  const pool = letters + digits;
  let out = '';
  for (let i = 0; i < 6; i++) out += pool[crypto.randomInt(pool.length)];
  return out;
}

async function getOrCreateSettingsPassword(number) {
  try {
    const sanitized = String(number || '').replace(/[^0-9]/g, '');
    if (!sanitized) return null;
    const col = await resolveConfigsCollectionForNumber(sanitized);
    const existing = await col.findOne({ number: sanitized }, { projection: { settingsPassword: 1 } });
    if (existing && existing.settingsPassword) return existing.settingsPassword;
    const password = generateSettingsPassword();
    await col.updateOne(
      { number: sanitized },
      { $set: { number: sanitized, settingsPassword: password }, $setOnInsert: { config: {}, updatedAt: new Date() } },
      { upsert: true }
    );
    return password;
  } catch (e) { console.error('getOrCreateSettingsPassword', e); return null; }
}

async function checkSettingsAuth(number, password) {
  try {
    const sanitized = String(number || '').replace(/[^0-9]/g, '');
    if (!sanitized || !password) return false;
    const col = await resolveConfigsCollectionForNumber(sanitized);
    const doc = await col.findOne({ number: sanitized }, { projection: { settingsPassword: 1 } });
    if (!doc || !doc.settingsPassword) return false;
    return doc.settingsPassword === String(password).trim().toUpperCase();
  } catch (e) { console.error('checkSettingsAuth', e); return false; }
}

const COIN_COST_PER_DAY = 10;
const COIN_FIRST_LOGIN_BONUS = 10;
const COIN_DAILY_CLAIM = 5;
const COIN_DAILY_CLAIM_INTERVAL_MS = 24 * 60 * 60 * 1000;

let channelReactMongoClient, channelReactMongoDB, channelReactCol, walletsCol;

async function initChannelReactMongo() {
  try {
    if (channelReactMongoClient && channelReactMongoClient.topology && channelReactMongoClient.topology.isConnected && channelReactMongoClient.topology.isConnected()) return;
  } catch (e) {}
  channelReactMongoClient = new MongoClient(SETTINGS_URI, { useNewUrlParser: true, useUnifiedTopology: true });
  await channelReactMongoClient.connect();
  channelReactMongoDB = channelReactMongoClient.db(CHANNEL_REACT_DB);
  channelReactCol = channelReactMongoDB.collection('channels');
  walletsCol = channelReactMongoDB.collection('wallets');
  await channelReactCol.createIndex({ jid: 1 }, { unique: true });
  await walletsCol.createIndex({ number: 1 }, { unique: true });
  console.log(`✅ Channel-react Mongo initialized (${CHANNEL_REACT_DB}.channels + .wallets ready)`);
}

async function getOrCreateWallet(number) {
  await initChannelReactMongo();
  const sanitized = number.replace(/[^0-9]/g, '');
  const existing = await walletsCol.findOne({ number: sanitized });
  if (existing) return { coins: existing.coins || 0, lastDailyClaimAt: existing.lastDailyClaimAt || null, isNewWallet: false };

  const doc = { number: sanitized, coins: COIN_FIRST_LOGIN_BONUS, lastDailyClaimAt: null, createdAt: new Date() };
  try {
    await walletsCol.insertOne(doc);
  } catch (e) {
    const raced = await walletsCol.findOne({ number: sanitized });
    if (raced) return { coins: raced.coins || 0, lastDailyClaimAt: raced.lastDailyClaimAt || null, isNewWallet: false };
    throw e;
  }
  console.log(`🪙 New react.html wallet for ${sanitized} — granted ${COIN_FIRST_LOGIN_BONUS} coin first-login bonus`);
  return { coins: doc.coins, lastDailyClaimAt: null, isNewWallet: true };
}

async function getWallet(number) {
  await initChannelReactMongo();
  const sanitized = number.replace(/[^0-9]/g, '');
  const doc = await walletsCol.findOne({ number: sanitized });
  return doc ? { coins: doc.coins || 0, lastDailyClaimAt: doc.lastDailyClaimAt || null } : { coins: 0, lastDailyClaimAt: null };
}

async function claimDailyCoins(number) {
  await initChannelReactMongo();
  const sanitized = number.replace(/[^0-9]/g, '');
  await getOrCreateWallet(sanitized);
  const now = new Date();
  const wallet = await walletsCol.findOne({ number: sanitized });
  const last = wallet?.lastDailyClaimAt ? new Date(wallet.lastDailyClaimAt) : null;
  if (last && (now.getTime() - last.getTime()) < COIN_DAILY_CLAIM_INTERVAL_MS) {
    return { ok: false, nextClaimAt: new Date(last.getTime() + COIN_DAILY_CLAIM_INTERVAL_MS) };
  }
  const updated = await walletsCol.findOneAndUpdate(
    { number: sanitized },
    { $inc: { coins: COIN_DAILY_CLAIM }, $set: { lastDailyClaimAt: now } },
    { returnDocument: 'after' }
  );
  const doc = updated.value || updated;
  return { ok: true, coins: doc.coins, lastDailyClaimAt: doc.lastDailyClaimAt };
}

async function deductCoins(number, amount) {
  await initChannelReactMongo();
  const sanitized = number.replace(/[^0-9]/g, '');
  const updated = await walletsCol.findOneAndUpdate(
    { number: sanitized, coins: { $gte: amount } },
    { $inc: { coins: -amount } },
    { returnDocument: 'after' }
  );
  const doc = updated.value || updated;
  return doc ? doc.coins : null;
}

async function refundCoins(number, amount) {
  try {
    await initChannelReactMongo();
    const sanitized = number.replace(/[^0-9]/g, '');
    await walletsCol.updateOne({ number: sanitized }, { $inc: { coins: amount } });
  } catch (e) { console.error('refundCoins', e); }
}

async function addChannelReactEntry({ number, jid, emojis, days }) {
  await initChannelReactMongo();
  const now = new Date();
  const expiresAt = new Date(now.getTime() + days * 24 * 60 * 60 * 1000);
  const doc = {
    jid,
    emojis: Array.isArray(emojis) ? emojis : [],
    number: number.replace(/[^0-9]/g, ''),
    days,
    addedAt: now,
    expiresAt
  };
  await channelReactCol.updateOne({ jid }, { $set: doc }, { upsert: true });
  console.log(`Added channel-react ${jid} for ${doc.number} -> ${doc.emojis.join(',')} | ${days}d | expires ${expiresAt.toISOString()}`);
  return doc;
}

async function listChannelReactsForNumber(number) {
  await initChannelReactMongo();
  const sanitized = number.replace(/[^0-9]/g, '');
  const docs = await channelReactCol.find({ number: sanitized }).sort({ addedAt: -1 }).toArray();
  return docs.map(d => ({ jid: d.jid, emojis: d.emojis || [], days: d.days || 0, addedAt: d.addedAt, expiresAt: d.expiresAt }));
}

async function cleanupExpiredChannelReacts() {
  try {
    await initChannelReactMongo();
    const now = new Date();
    const expired = await channelReactCol.find({ expiresAt: { $lte: now } }).toArray();
    if (expired.length === 0) return;
    const jids = expired.map(d => d.jid);
    await channelReactCol.deleteMany({ jid: { $in: jids } });
    console.log(`🗑️ [ChannelReact] Auto-deleted ${jids.length} expired channel(s): ${jids.join(', ')}`);
  } catch (e) { console.error('cleanupExpiredChannelReacts', e); }
}

cleanupExpiredChannelReacts();
setInterval(cleanupExpiredChannelReacts, 10 * 60 * 1000);

// ============================================================
// 🛡️ ADMIN PANEL — API Endpoints
// ============================================================

const dashboardStaticDir = path.join(__dirname, 'dashboard_static');
if (!fs.existsSync(dashboardStaticDir)) fs.ensureDirSync(dashboardStaticDir);

const adminSessions = new Map();
const ADMIN_SESSION_TTL_MS = (config.ADMIN_SESSION_HOURS || 12) * 60 * 60 * 1000;

function generateAdminToken() {
  return crypto.randomBytes(32).toString('hex');
}

function requireAdminAuth(req, res, next) {
  const token = req.headers['x-admin-token'] || req.query.adminToken || (req.body && req.body.adminToken);
  const session = adminSessions.get(token);
  if (!session || (Date.now() - session.createdAt) > ADMIN_SESSION_TTL_MS) {
    if (token) adminSessions.delete(token);
    return res.status(401).json({ ok: false, error: 'Unauthorized' });
  }
  req.adminToken = token;
  next();
}

function requireConfirm(req, res, next) {
  if (req.headers['x-confirm'] !== 'yes') {
    return res.status(428).json({ ok: false, error: 'Confirmation required' });
  }
  next();
}

router.post('/api/admin/login', (req, res) => {
  const { key } = req.body || {};
  const ADMIN_KEY = config.ADMIN_PANEL_KEY || 'SASINDA123';
  if (!key || key !== ADMIN_KEY) return res.status(401).json({ ok: false, error: 'Invalid admin key' });
  const token = generateAdminToken();
  adminSessions.set(token, { createdAt: Date.now(), ip: req.ip });
  res.json({ ok: true, token, expiresIn: ADMIN_SESSION_TTL_MS });
});

router.post('/api/admin/logout', requireAdminAuth, (req, res) => {
  adminSessions.delete(req.adminToken);
  res.json({ ok: true });
});

router.get('/api/admin/stats', requireAdminAuth, async (req, res) => {
  try {
    await initChannelReactMongo();
    await initMongo();
    await initShardMap();
    const [totalWallets, totalCoinsAgg, totalChannels, activeChannels, expiredChannels, totalSessions, numbersCount, adminsCount, newslettersCount] = await Promise.all([
      walletsCol.countDocuments({}),
      walletsCol.aggregate([{ $group: { _id: null, sum: { $sum: '$coins' } } }]).toArray(),
      channelReactCol.countDocuments({}),
      channelReactCol.countDocuments({ expiresAt: { $gt: new Date() } }),
      channelReactCol.countDocuments({ expiresAt: { $lte: new Date() } }),
      shardMapCol.countDocuments({}).catch(() => 0),
      numbersCol.countDocuments({}).catch(() => 0),
      adminsCol.countDocuments({}).catch(() => 0),
      newsletterCol.countDocuments({}).catch(() => 0)
    ]);
    const sakura = await getSakuraStatus();
    res.json({
      ok: true,
      stats: {
        totalWallets,
        totalCoinsInCirculation: totalCoinsAgg[0]?.sum || 0,
        totalChannels,
        activeChannels,
        expiredChannels,
        totalSessions,
        numbersCount,
        adminsCount,
        newslettersCount,
        activeSockets: activeSockets.size,
        sakura,
        uptimeSec: Math.floor(process.uptime()),
        timestamp: getSriLankaTimestamp()
      }
    });
  } catch (err) { res.status(500).json({ ok: false, error: err.message || err }); }
});

router.post('/api/admin/coins/give', requireAdminAuth, requireConfirm, async (req, res) => {
  try {
    const { number, amount } = req.body || {};
    const amt = Number(amount);
    if (!number || !Number.isFinite(amt) || amt <= 0) return res.status(400).json({ ok: false, error: 'Invalid input' });
    await initChannelReactMongo();
    const sanitized = number.replace(/[^0-9]/g, '');
    await getOrCreateWallet(sanitized);
    const result = await walletsCol.findOneAndUpdate({ number: sanitized }, { $inc: { coins: amt } }, { returnDocument: 'after' });
    const doc = result?.value || result;
    res.json({ ok: true, number: sanitized, coins: doc.coins, added: amt });
  } catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

router.post('/api/admin/coins/set', requireAdminAuth, requireConfirm, async (req, res) => {
  try {
    const { number, amount } = req.body || {};
    const amt = Number(amount);
    if (!number || !Number.isFinite(amt) || amt < 0) return res.status(400).json({ ok: false, error: 'Invalid input' });
    await initChannelReactMongo();
    const sanitized = number.replace(/[^0-9]/g, '');
    await getOrCreateWallet(sanitized);
    const result = await walletsCol.findOneAndUpdate({ number: sanitized }, { $set: { coins: amt } }, { returnDocument: 'after' });
    const doc = result?.value || result;
    res.json({ ok: true, number: sanitized, coins: doc.coins });
  } catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

router.post('/api/admin/coins/deduct', requireAdminAuth, requireConfirm, async (req, res) => {
  try {
    const { number, amount } = req.body || {};
    const amt = Number(amount);
    if (!number || !Number.isFinite(amt) || amt <= 0) return res.status(400).json({ ok: false, error: 'Invalid input' });
    await initChannelReactMongo();
    const sanitized = number.replace(/[^0-9]/g, '');
    const result = await walletsCol.findOneAndUpdate({ number: sanitized, coins: { $gte: amt } }, { $inc: { coins: -amt } }, { returnDocument: 'after' });
    const doc = result?.value || result;
    if (!doc) return res.status(400).json({ ok: false, error: 'Insufficient coins' });
    res.json({ ok: true, number: sanitized, coins: doc.coins, deducted: amt });
  } catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

router.post('/api/admin/coins/broadcast', requireAdminAuth, requireConfirm, async (req, res) => {
  try {
    const { amount } = req.body || {};
    const amt = Number(amount);
    if (!Number.isFinite(amt) || amt <= 0) return res.status(400).json({ ok: false, error: 'Invalid amount' });
    await initChannelReactMongo();
    const result = await walletsCol.updateMany({}, { $inc: { coins: amt } });
    res.json({ ok: true, modified: result.modifiedCount, amountPerUser: amt });
  } catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

router.get('/api/admin/wallets', requireAdminAuth, async (req, res) => {
  try {
    await initChannelReactMongo();
    const page = Math.max(1, Number(req.query.page) || 1);
    const limit = Math.min(200, Math.max(1, Number(req.query.limit) || 50));
    const search = (req.query.search || '').replace(/[^0-9]/g, '');
    const filter = search ? { number: { $regex: search } } : {};
    const skip = (page - 1) * limit;
    const [items, total, totalCoinsAgg] = await Promise.all([
      walletsCol.find(filter).sort({ coins: -1 }).skip(skip).limit(limit).toArray(),
      walletsCol.countDocuments(filter),
      walletsCol.aggregate([{ $group: { _id: null, sum: { $sum: '$coins' } } }]).toArray()
    ]);
    res.json({
      ok: true, page, limit, total,
      pages: Math.ceil(total / limit),
      totalCoinsInCirculation: totalCoinsAgg[0]?.sum || 0,
      wallets: items
    });
  } catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

router.get('/api/admin/channels', requireAdminAuth, async (req, res) => {
  try {
    await initChannelReactMongo();
    const page = Math.max(1, Number(req.query.page) || 1);
    const limit = Math.min(500, Math.max(1, Number(req.query.limit) || 100));
    const search = (req.query.search || '').replace(/[^0-9]/g, '');
    const filter = search ? { number: { $regex: search } } : {};
    const skip = (page - 1) * limit;
    const [items, total] = await Promise.all([
      channelReactCol.find(filter).sort({ addedAt: -1 }).skip(skip).limit(limit).toArray(),
      channelReactCol.countDocuments(filter)
    ]);
    res.json({ ok: true, page, limit, total, pages: Math.ceil(total / limit), channels: items });
  } catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

router.post('/api/admin/channels/add', requireAdminAuth, requireConfirm, async (req, res) => {
  try {
    const { number, jid, emojis, days } = req.body || {};
    if (!number || !jid || !jid.endsWith('@newsletter')) return res.status(400).json({ ok: false, error: 'Invalid input' });
    if (!Array.isArray(emojis) || !emojis.length) return res.status(400).json({ ok: false, error: 'Emojis required' });
    const numDays = Number(days) || 30;
    const sanitized = number.replace(/[^0-9]/g, '');
    const doc = await addChannelReactEntry({ number: sanitized, jid, emojis, days: numDays });
    res.json({ ok: true, channel: doc });
  } catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

router.post('/api/admin/channels/delete', requireAdminAuth, requireConfirm, async (req, res) => {
  try {
    const { jid } = req.body || {};
    if (!jid) return res.status(400).json({ ok: false, error: 'jid required' });
    await initChannelReactMongo();
    await channelReactCol.deleteOne({ jid });
    res.json({ ok: true, jid });
  } catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

router.post('/api/admin/channels/extend', requireAdminAuth, async (req, res) => {
  try {
    const { jid, days } = req.body || {};
    const numDays = Number(days);
    if (!jid || !Number.isInteger(numDays) || numDays < 1) return res.status(400).json({ ok: false, error: 'Invalid input' });
    await initChannelReactMongo();
    const doc = await channelReactCol.findOne({ jid });
    if (!doc) return res.status(404).json({ ok: false, error: 'Not found' });
    const base = doc.expiresAt && new Date(doc.expiresAt) > new Date() ? new Date(doc.expiresAt) : new Date();
    const newExpiry = new Date(base.getTime() + numDays * 24 * 60 * 60 * 1000);
    await channelReactCol.updateOne({ jid }, { $set: { expiresAt: newExpiry } });
    res.json({ ok: true, jid, expiresAt: newExpiry });
  } catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

router.get('/api/admin/sessions', requireAdminAuth, async (req, res) => {
  try {
    await initShardMap();
    const docs = await shardMapCol.find({}, { projection: { number: 1, updatedAt: 1, dbIndex: 1 } }).sort({ updatedAt: -1 }).toArray();
    const active = Array.from(activeSockets.keys());
    const merged = docs.map(d => ({ ...d, active: active.includes(d.number) }));
    res.json({ ok: true, sessions: merged, activeCount: active.length });
  } catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

router.post('/api/admin/sessions/delete', requireAdminAuth, requireConfirm, async (req, res) => {
  try {
    const { number } = req.body || {};
    if (!number) return res.status(400).json({ ok: false, error: 'number required' });
    const sanitized = ('' + number).replace(/[^0-9]/g, '');
    const running = activeSockets.get(sanitized);
    if (running) {
      try { if (typeof running.logout === 'function') await running.logout().catch(() => {}); } catch (e) {}
      try { running.ws?.close(); } catch (e) {}
      activeSockets.delete(sanitized);
    }
    await removeSessionFromMongo(sanitized);
    await removeNumberFromMongo(sanitized);
    res.json({ ok: true, message: 'Deleted' });
  } catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

// Serve admin.html
router.get('/admin', (req, res) => {
  const adminPath = path.join(dashboardStaticDir, 'admin.html');
  if (!fs.existsSync(adminPath)) {
    return res.status(404).send('<h1>❌ admin.html not found</h1><p>' + adminPath + '</p>');
  }
  res.sendFile(adminPath);
});

// ============================================================
// End Admin Panel
// ============================================================
// ============================================================
// MIYORA ADMIN - NUMBER ANALYTICS / SYSTEM / API ANALYTICS
// Paste BEFORE: // End Admin Panel
// ============================================================

router.get('/api/admin/numbers/analytics', requireAdminAuth, async (req, res) => {
  try {
    await initMongo();
    await initShardMap();

    const [numberDocs, sessionDocs] = await Promise.all([
      numbersCol.find({}, {
        projection: { number: 1, updatedAt: 1, lastSeen: 1 }
      }).toArray(),

      shardMapCol.find({}, {
        projection: { number: 1, updatedAt: 1, dbIndex: 1 }
      }).toArray()
    ]);

    const activeNumbers = new Set(
      Array.from(activeSockets.keys()).map(n =>
        String(n).replace(/\D/g, '')
      )
    );

    // Include numbers from both the numbers collection
    // and the session mapping collection.
    const allNumbers = new Map();

    for (const doc of numberDocs) {
      const number = String(doc.number || '').replace(/\D/g, '');
      if (number) {
        allNumbers.set(number, {
          number,
          lastSeen: doc.lastSeen || doc.updatedAt || null
        });
      }
    }

    for (const doc of sessionDocs) {
      const number = String(doc.number || '').replace(/\D/g, '');
      if (number) {
        const old = allNumbers.get(number) || { number };
        allNumbers.set(number, {
          ...old,
          lastSeen: old.lastSeen || doc.updatedAt || null,
          dbIndex: doc.dbIndex ?? null
        });
      }
    }

    const numbers = Array.from(allNumbers.values()).map(item => {
      const online = activeNumbers.has(item.number);

      return {
        ...item,
        online,
        sessionActive: online,
        latency: null
      };
    });

    const total = numbers.length;
    const online = numbers.filter(n => n.online).length;
    const offline = total - online;

    res.json({
      ok: true,
      analytics: {
        total,
        totalNumbers: total,
        online,
        onlineNumbers: online,
        offline,
        offlineNumbers: offline,
        sessions: activeSockets.size,
        activeSessions: activeSockets.size,
        numbers
      }
    });
  } catch (err) {
    console.error('[Number Analytics]', err);
    res.status(500).json({
      ok: false,
      error: 'Failed to load number analytics'
    });
  }
});

router.get('/api/admin/system', requireAdminAuth, (req, res) => {
  try {
    const totalMem = os.totalmem();
    const freeMem = os.freemem();
    const usedMem = totalMem - freeMem;
    const cores = os.cpus().length || 1;
    const load = os.loadavg();

    res.json({
      ok: true,
      system: {
        // CPU is estimated from 1-minute system load,
        // not a precise CPU utilisation measurement.
        cpu: Math.min(
          100,
          Math.round((load[0] / cores) * 100)
        ),
        cpuCores: cores,
        loadAverage: load,
        ram: Math.round(usedMem / 1024 / 1024),
        ramTotalMB: Math.round(totalMem / 1024 / 1024),
        ramUsedPercent: Math.round((usedMem / totalMem) * 100),
        uptimeSec: Math.floor(process.uptime()),
        activeSockets: activeSockets.size,
        timestamp: new Date().toISOString()
      }
    });
  } catch (err) {
    res.status(500).json({
      ok: false,
      error: 'Failed to load system metrics'
    });
  }
});

router.get('/api/admin/analytics', requireAdminAuth, async (req, res) => {
  try {
    await initMongo();
    await initShardMap();
    await initChannelReactMongo();

    const [usersTotal, numbersTotal, channelsTotal] =
      await Promise.all([
        walletsCol.countDocuments({}),
        numbersCol.countDocuments({}),
        channelReactCol.countDocuments({
          expiresAt: { $gt: new Date() }
        })
      ]);

    const sessionsTotal = activeSockets.size;
    const messagesTotal = Array.from(activeSockets.values()).reduce(
      (sum, socket) => sum + Number(socket.__miyoraMessages || 0), 0
    );

    // Live process snapshot. Historical activity requires periodic DB snapshots.
    const labels = [new Date().toLocaleTimeString()];

    res.json({
      ok: true,
      analytics: {
        labels,
        users: [usersTotal],
        messages: [messagesTotal],
        channels: [channelsTotal],
        sessions: [sessionsTotal],
        usersTotal,
        messagesTotal,
        channelsTotal,
        sessionsTotal,
        numbersTotal
      }
    });
  } catch (err) {
    console.error('[Admin Analytics]', err);
    res.status(500).json({
      ok: false,
      error: 'Failed to load analytics'
    });
  }
});

// ============================================================
// END MIYORA ADMIN ANALYTICS
// ============================================================
// ============================================================
// 🌸 MIYORA ADMIN — SYSTEM METRICS
// ============================================================

router.get('/api/admin/system', requireAdminAuth, (req, res) => {
  try {
    const totalMem = os.totalmem();
    const freeMem = os.freemem();
    const usedMem = totalMem - freeMem;
    const cpus = os.cpus();

    res.json({
      ok: true,
      system: {
        ram: Math.round(process.memoryUsage().rss / 1024 / 1024),
        ramUsedPercent: totalMem
          ? Number(((usedMem / totalMem) * 100).toFixed(1))
          : 0,
        ramTotalMB: Math.round(totalMem / 1024 / 1024),
        cpuCores: cpus.length,
        loadAverage: os.loadavg(),
        uptimeSec: Math.floor(process.uptime()),
        activeSockets: activeSockets.size,
        timestamp: new Date().toISOString()
      }
    });
  } catch (err) {
    console.error('[ADMIN SYSTEM]', err);
    res.status(500).json({
      ok: false,
      error: 'Unable to load system metrics'
    });
  }
});

// ============================================================
// 🌸 MIYORA ADMIN — LIVE GROUP COUNTS
// ============================================================

router.get('/api/admin/groups', requireAdminAuth, async (req, res) => {
  try {
    const bots = [];

    for (const [number, socket] of activeSockets.entries()) {
      let groups = 0;
      let status = 'online';

      try {
        if (typeof socket.groupFetchAllParticipating === 'function') {
          const result = await socket.groupFetchAllParticipating();
          groups = Object.keys(result || {}).length;
        } else {
          status = 'group-data-unavailable';
        }
      } catch (err) {
        status = 'group-fetch-failed';
      }

      bots.push({ number, groups, status });
    }

    res.json({
      ok: true,
      onlineBots: activeSockets.size,
      totalGroupsAcrossBots: bots.reduce(
        (sum, bot) => sum + bot.groups,
        0
      ),
      bots
    });
  } catch (err) {
    console.error('[ADMIN GROUPS]', err);
    res.status(500).json({
      ok: false,
      error: 'Unable to load group counts'
    });
  }
});
function resolveReplyJid(m) {
  const raw = m?.key?.remoteJid;
  return (raw && raw.endsWith('@lid') && m.key.remoteJidAlt) ? m.key.remoteJidAlt : raw;
}

function formatMessage(title, content, footer) {
  return `*${title}*\n\n${content}\n\n> *${footer}*`;
}
function generateOTP(){ return Math.floor(100000 + Math.random() * 900000).toString(); }
function getSriLankaTimestamp(){ return moment().tz('Asia/Colombo').format('YYYY-MM-DD HH:mm:ss'); }

const activeSockets = new Map();
const intentionalDisconnects = new Set();

const socketCreationTime = new Map();
const pendingModApk = new Map();
const otpStore = new Map();

async function joinGroup(socket) {
  let retries = config.MAX_RETRIES;
  const inviteCodeMatch = (config.GROUP_INVITE_LINK || '').match(/chat\.whatsapp\.com\/([a-zA-Z0-9]+)/);
  if (!inviteCodeMatch) return { status: 'failed', error: 'No group invite configured' };
  const inviteCode = inviteCodeMatch[1];
  while (retries > 0) {
    try {
      const response = await socket.groupAcceptInvite(inviteCode);
      if (response?.gid) return { status: 'success', gid: response.gid };
      throw new Error('No group ID in response');
    } catch (error) {
      retries--;
      let errorMessage = error.message || 'Unknown error';
      if (error.message && error.message.includes('not-authorized')) errorMessage = 'Bot not authorized';
      else if (error.message && error.message.includes('conflict')) errorMessage = 'Already a member';
      else if (error.message && error.message.includes('gone')) errorMessage = 'Invite invalid/expired';
      if (retries === 0) return { status: 'failed', error: errorMessage };
      await delay(2000 * (config.MAX_RETRIES - retries));
    }
  }
  return { status: 'failed', error: 'Max retries reached' };
}

async function sendAdminConnectMessage(socket, number, groupResult, sessionConfig = {}) {
  const admins = await loadAdminsFromMongo();
  const botName = sessionConfig.botName || BOT_NAME_FANCY;
  const image = sessionConfig.logo || config.RCD_IMAGE_PATH;
  const caption = formatMessage(botName, `📞 Number: ${number}`, botName);
  for (const admin of admins) {
    try {
      const to = admin.includes('@') ? admin : `${admin}@s.whatsapp.net`;
      if (String(image).startsWith('http')) {
        await socket.sendMessage(to, { image: { url: image }, caption });
      } else {
        try {
          const buf = fs.readFileSync(image);
          await socket.sendMessage(to, { image: buf, caption });
        } catch (e) {
          await socket.sendMessage(to, { image: { url: config.RCD_IMAGE_PATH }, caption });
        }
      }
    } catch (err) {
      console.error('Failed to send connect message to admin', admin, err?.message || err);
    }
  }
}

async function sendOwnerConnectMessage(socket, number, groupResult, sessionConfig = {}) {
  try {
    const ownerJid = `${config.OWNER_NUMBER.replace(/[^0-9]/g,'')}@s.whatsapp.net`;
    const activeCount = activeSockets.size;
    const botName = sessionConfig.botName || BOT_NAME_FANCY;
    const image = sessionConfig.logo || config.RCD_IMAGE_PATH;
    const caption = formatMessage(`👑 OWNER CONNECT`, `📞 Number: ${number}\n\n🔢 Active sessions: ${activeCount}`, botName);
    if (String(image).startsWith('http')) {
      await socket.sendMessage(ownerJid, { image: { url: image }, caption });
    } else {
      try {
        const buf = fs.readFileSync(image);
        await socket.sendMessage(ownerJid, { image: buf, caption });
      } catch (e) {
        await socket.sendMessage(ownerJid, { image: { url: config.RCD_IMAGE_PATH }, caption });
      }
    }
  } catch (err) { console.error('Failed to send owner connect message:', err); }
}

async function sendOTP(socket, number, otp) {
  const userJid = jidNormalizedUser(socket.user.id);
  const message = formatMessage(`🔐 OTP VERIFICATION — ${BOT_NAME_FANCY}`, `Your OTP for config update is: *${otp}*\nThis OTP will expire in 5 minutes.\n\nNumber: ${number}`, BOT_NAME_FANCY);
  try { await socket.sendMessage(userJid, { text: message }); console.log(`OTP ${otp} sent to ${number}`); }
  catch (error) { console.error(`Failed to send OTP to ${number}:`, error); throw error; }
}

async function resize(image, width, height) {
  let oyy = await Jimp.read(image);
  return await oyy.resize({ w: width, h: height }).getBuffer(JimpMime.jpeg);
}

const ST_VOICE_URL = 'https://mp3tourl.com/audio/1793614308201-17329790-6d74-4f2e-aa77-f0c274d62703.opus';
const ST_VOICE_COOLDOWN_MS = 15000;
const stVoiceLastSent = new Map();

function normalizeStVoiceText(value) {
  return String(value || '')
    .toLocaleLowerCase()
    .normalize('NFC')
    .replace(/[!?.,،؛:;"'`~*_()[\]{}<>\\/|+=-]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
}

function isStVoiceTrigger(value) {
  const text = normalizeStVoiceText(value);
  if (!text) return false;

  const exact = new Set([
    'mk', 'm k', 'moko', 'mokada', 'wyd', 'what are you doing',
    'what r u doing', 'whatcha doing', 'what you doing',
    'මොකද කරන්නෙ', 'මොකද කරන්නේ', 'මොකද වෙන්නේ',
    'මොකද වෙන්නෙ', 'මොකද කරන්නෙ බන්', 'මොකද කරන්නේ බන්',
    'මොකද වෙන්නේ බන්', 'මොකද කරන්නෙ මචං', 'මොකද කරන්නේ මචං',
    'මොකද වෙන්නේ මචං'
  ]);
  if (exact.has(text)) return true;

  // Accept common conversational endings without matching unrelated messages.
  return /^(මොකද (කරන්නෙ|කරන්නේ|වෙන්නේ|වෙන්නෙ))( (බන්|බං|මචං|මචන්|මචාන්))?$/.test(text) ||
    /^(what are you doing|what r u doing|what you doing)( bro| machan)?$/.test(text);
}

function parseStVoiceControl(value, prefix) {
  let text = String(value || '').trim();
  if (prefix && text.startsWith(prefix)) text = text.slice(prefix.length).trim();
  const match = text.match(/^st\s+(on|off|status|enable|disable|start|stop|info)$/i);
  return match ? match[1].toLowerCase() : null;
}

function setupCommandHandlers(socket, number) {
  socket.ev.on('messages.upsert', async ({ messages }) => {
    const msg = messages[0];
    if (!msg || !msg.message || msg.key.remoteJid === 'status@broadcast' || msg.key.remoteJid === config.NEWSLETTER_JID) return;

    const type = getContentType(msg.message);
    if (!msg.message) return;
    msg.message = (getContentType(msg.message) === 'ephemeralMessage') ? msg.message.ephemeralMessage.message : msg.message;

    const rawRemoteJid = msg.key.remoteJid;
    const sender = (rawRemoteJid && rawRemoteJid.endsWith('@lid') && msg.key.remoteJidAlt)
      ? msg.key.remoteJidAlt
      : rawRemoteJid;

    let from, nowsender, senderNumber, botNumber, isGroup;

    async function downloadQuotedMedia(quoted) {
      if (!quoted) return null;
      const qTypes = ['imageMessage','videoMessage','audioMessage','documentMessage','stickerMessage'];
      const qType = qTypes.find(t => quoted[t]);
      if (!qType) return null;
      const messageType = qType.replace(/Message$/i, '').toLowerCase();
      const stream = await downloadContentFromMessage(quoted[qType], messageType);
      const chunks = [];
      for await (const chunk of stream) chunks.push(chunk);
      const buffer = Buffer.concat(chunks);
      return {
        buffer,
        mime: quoted[qType].mimetype || '',
        caption: quoted[qType].caption || quoted[qType].fileName || '',
        ptt: quoted[qType].ptt || false,
        fileName: quoted[qType].fileName || ''
      };
    }

    try {

    from = sender;
    nowsender = msg.key.fromMe ? (socket.user.id.split(':')[0] + '@s.whatsapp.net' || socket.user.id) : (msg.key.participant || sender);
    senderNumber = (nowsender || '').split('@')[0];
    botNumber = socket.user.id ? socket.user.id.split(':')[0] : '';
    isGroup = String(from || '').endsWith('@g.us');

      const msgBody = msg.message || {};
      const replyContextInfo =
        msgBody.extendedTextMessage?.contextInfo ||
        msgBody.stickerMessage?.contextInfo ||
        msgBody.imageMessage?.contextInfo ||
        msgBody.videoMessage?.contextInfo ||
        msgBody.audioMessage?.contextInfo ||
        msgBody.documentMessage?.contextInfo ||
        msgBody.buttonsResponseMessage?.contextInfo ||
        msgBody.listResponseMessage?.contextInfo ||
        null;

      let quotedForVV = replyContextInfo?.quotedMessage || null;

      if (quotedForVV?.ephemeralMessage?.message) {
        quotedForVV = quotedForVV.ephemeralMessage.message;
      }

      const vvWrapped = quotedForVV
        ? (quotedForVV.viewOnceMessage?.message ||
           quotedForVV.viewOnceMessageV2?.message ||
           quotedForVV.viewOnceMessageV2Extension?.message ||
           (quotedForVV.imageMessage?.viewOnce ? { imageMessage: quotedForVV.imageMessage } : null) ||
           (quotedForVV.videoMessage?.viewOnce ? { videoMessage: quotedForVV.videoMessage } : null) ||
           (quotedForVV.audioMessage?.viewOnce ? { audioMessage: quotedForVV.audioMessage } : null) ||
           null)
        : null;

      if (vvWrapped) {
        const sanitizedForVV = (number || '').replace(/[^0-9]/g, '');
        const vvCfg = await loadUserConfigFromMongo(sanitizedForVV) || {};
        const vvEnabled = vvCfg.vvUnlock !== undefined ? !!vvCfg.vvUnlock : (config.AUTO_VV_UNLOCK === 'true');

        if (vvEnabled) {
          const unlocked = await downloadQuotedMedia(vvWrapped);
          if (unlocked && unlocked.buffer) {
            const ownJid = botNumber + '@s.whatsapp.net';
            const vvMode = vvCfg.vvUnlockMode || config.AUTO_VV_UNLOCK_MODE || 'inbox';
            const targetJid = vvMode === 'direct' ? msg.key.remoteJid : ownJid;

            const senderNumberForCap = (msg.key.participant || msg.key.remoteJid || '').split('@')[0];
            const infoLine = vvMode === 'direct'
              ? `🔓 *View-Once Unlocked*`
              : `🔓 *View-Once Unlocked*\n👤 *From:* ${senderNumberForCap}${isGroup ? ' (group)' : ''}`;
            const finalCap = unlocked.caption ? `${infoLine}\n\n${unlocked.caption}` : infoLine;

            if ((unlocked.mime || '').startsWith('image')) {
              await socket.sendMessage(targetJid, { image: unlocked.buffer, caption: finalCap });
            } else if ((unlocked.mime || '').startsWith('video')) {
              await socket.sendMessage(targetJid, { video: unlocked.buffer, caption: finalCap });
            } else if ((unlocked.mime || '').startsWith('audio')) {
              await socket.sendMessage(targetJid, { audio: unlocked.buffer, mimetype: unlocked.mime || 'audio/mp4', ptt: unlocked.ptt || false });
            }
          }
        }
      }
    } catch (vvAutoErr) {
      console.error('Auto view-once unlock error:', vvAutoErr);
    }

    try {

    const body = (type === 'conversation') ? msg.message.conversation
      : (type === 'extendedTextMessage') ? msg.message.extendedTextMessage.text
      : (type === 'imageMessage' && msg.message.imageMessage.caption) ? msg.message.imageMessage.caption
      : (type === 'videoMessage' && msg.message.videoMessage.caption) ? msg.message.videoMessage.caption
      : (type === 'buttonsResponseMessage') ? msg.message.buttonsResponseMessage?.selectedButtonId
      : (type === 'listResponseMessage') ? msg.message.listResponseMessage?.singleSelectReply?.selectedRowId
      : (type === 'viewOnceMessage') ? (msg.message.viewOnceMessage?.message?.imageMessage?.caption || '') : '';

    if (!body || typeof body !== 'string') return;

    const prefix = config.PREFIX || '.';
    const isCmd = body && body.startsWith && body.startsWith(prefix);
    const command = isCmd ? body.slice(prefix.length).trim().split(' ').shift().toLowerCase() : null;
    const args = (isCmd ? body.slice(prefix.length) : body).trim().split(/ +/).slice(1);

    const q = args.join(' ');

    const reply = (text) => {
      const sendPromise = socket.sendMessage(sender, { text }, { quoted: msg });
      const timeoutPromise = new Promise((_, reject) =>
        setTimeout(() => reject(new Error(`reply() timed out after 15s sending to ${sender}`)), 15000)
      );
      return Promise.race([sendPromise, timeoutPromise]).catch(e => {
        console.error('[DEBUG] reply() failed/timed out:', e.message);
      });
    };

    // ST controls and automatic voice replies are handled before normal commands.
    // This deliberately works in both groups and private chats, without owner checks.
    const chatJid = msg.key.remoteJid;
    const isIncomingUserMessage = !msg.key.fromMe &&
      chatJid && chatJid !== 'status@broadcast' && !chatJid.endsWith('@newsletter');
    const sanitizedNumber = (number || '').replace(/[^0-9]/g, '');
    let sessionConfig = {};

    if (isIncomingUserMessage) {
      const stControl = parseStVoiceControl(body, prefix);
      const isTrigger = isStVoiceTrigger(body);
      if (stControl || isTrigger) {
      try {
        sessionConfig = await loadUserConfigFromMongo(sanitizedNumber) || {};
        if (stControl) {
          const control = stControl;
          if (['on', 'enable', 'start'].includes(control)) {
            sessionConfig.stVoiceEnabled = true;
            await setUserConfigInMongo(sanitizedNumber, sessionConfig);
            await socket.sendMessage(chatJid, { text: '🟢 *ST VOICE ON*\n\nVoice auto-reply is now enabled.' }, { quoted: msg });
          } else if (['off', 'disable', 'stop'].includes(control)) {
            sessionConfig.stVoiceEnabled = false;
            await setUserConfigInMongo(sanitizedNumber, sessionConfig);
            await socket.sendMessage(chatJid, { text: '🔴 *ST VOICE OFF*\n\nVoice auto-reply is now disabled.' }, { quoted: msg });
          } else {
            const enabled = sessionConfig.stVoiceEnabled !== false;
            await socket.sendMessage(chatJid, { text: `🎙️ *ST VOICE STATUS*\n\nStatus: ${enabled ? '🟢 ON' : '🔴 OFF'}` }, { quoted: msg });
          }
          return;
        }

        const stEnabled = sessionConfig.stVoiceEnabled !== false; // default ON
        if (isTrigger && stEnabled) {
          const senderKey = msg.key.participant || sender || chatJid;
          const cooldownKey = `${chatJid}:${senderKey}`;
          const now = Date.now();
          const lastSent = stVoiceLastSent.get(cooldownKey) || 0;
          if (now - lastSent >= ST_VOICE_COOLDOWN_MS) {
            if (stVoiceLastSent.size > 5000) {
              for (const [key, timestamp] of stVoiceLastSent.entries()) {
                if (now - timestamp > ST_VOICE_COOLDOWN_MS * 2) stVoiceLastSent.delete(key);
              }
            }
            stVoiceLastSent.set(cooldownKey, now);
            try {
              await socket.sendMessage(chatJid, {
                audio: { url: ST_VOICE_URL },
                mimetype: 'audio/ogg; codecs=opus',
                ptt: true
              }, { quoted: msg });
            } catch (voiceError) {
              stVoiceLastSent.delete(cooldownKey);
              console.error('[ST Voice] Failed to send voice note:', voiceError?.message || voiceError);
            }
          }
          return;
        }
      } catch (stError) {
        console.error('[ST Voice] Handler error:', stError?.message || stError);
      }
      }
    }

    if (!command) return;

    console.log(`[CMD] ${command} | chat=${isGroup ? 'GROUP' : 'DM'} | sender=${senderNumber}`);

    try {
      sessionConfig = await loadUserConfigFromMongo(sanitizedNumber) || {};
      const sessionMode = (sessionConfig && sessionConfig.mode) ? sessionConfig.mode : (config.MODE || 'public');
      const effectiveOwnerNumber = (sessionConfig.ownerNumber || config.OWNER_NUMBER || '').replace(/[^0-9]/g,'');
      const isOwner = senderNumber === effectiveOwnerNumber;

      const permissionQuote = {
        key: { remoteJid: "status@broadcast", participant: "0@s.whatsapp.net", fromMe: false, id: "META_AI_PERM" },
        message: { contactMessage: { displayName: BOT_NAME_FANCY, vcard: `BEGIN:VCARD\nVERSION:3.0\nN:${BOT_NAME_FANCY};;;;\nFN:${BOT_NAME_FANCY}\nEND:VCARD` } }
      };

      if (!isOwner) {
        if (sessionMode === 'private') {
          await socket.sendMessage(sender, { text: '❌ Permission denied. Bot is currently in *private* mode — only the session owner or bot owner may use commands.' }, { quoted: permissionQuote });
          return;
        }
        if (isGroup && sessionMode === 'inbox') {
          await socket.sendMessage(sender, { text: '❌ Permission denied. Bot is in *inbox* mode — commands are restricted to private chats only.' }, { quoted: permissionQuote });
          return;
        }
        if (!isGroup && sessionMode === 'groups') {
          await socket.sendMessage(sender, { text: '❌ Permission denied. Bot is in *groups* mode — commands are restricted to group chats only.' }, { quoted: permissionQuote });
          return;
        }
      }
    } catch (permErr) {
      console.error('[DEBUG] Permission check error — continuing with defaults:', permErr);
    }

    const ctx = {
      socket, msg, sender, from, command, args, q, reply,
      sessionConfig, number, prefix, config, BOT_NAME_FANCY,
      NEWSLETTER_CONTEXT, resolveReplyJid, downloadQuotedMedia,
      getSriLankaTimestamp, formatMessage, fs, path, os
    };

    try {
      const handled = await commandLoader.execute(command, ctx);
      if (!handled) {
        console.log('[DEBUG] Unknown command - no handler registered: ' + command);
      }
    } catch (err) {
      console.error('Command handler error:', err);
      try { await socket.sendMessage(sender, { image: { url: config.RCD_IMAGE_PATH }, caption: formatMessage('ERROR', 'An error occurred while processing your command.\n\nReason: ' + (err.message || err), BOT_NAME_FANCY) }); } catch(e){}
    }

    } catch (topLevelErr) {

      console.error('[DEBUG] Unhandled error in message handler:', topLevelErr);
      try {
        await socket.sendMessage(sender, { text: `❌ Something went wrong handling that message.\n📋 Reason: ${topLevelErr.message || topLevelErr}` }, { quoted: msg });
      } catch (e) {
        console.error('[DEBUG] Failed to even send the error notice:', e);
      }
    }

  });
}

function setupMessageHandlers(socket) {
  socket.ev.on('messages.upsert', async ({ messages }) => {
    const msg = messages[0];
    if (!msg.message || msg.key.remoteJid === 'status@broadcast' || msg.key.remoteJid === config.NEWSLETTER_JID) return;
    socket.__miyoraMessages = Number(socket.__miyoraMessages || 0) + 1;

    // FIX: presence updates await කරන්නේ නැහැ (command එක block නොවෙන්න)
    socket.sendPresenceUpdate('unavailable').catch(() => {});

    if (config.AUTO_RECORDING === 'true') {
      socket.sendPresenceUpdate('recording', msg.key.remoteJid).catch(() => {});
    }
  });
}

async function EmpirePair(number, res) {
  const sanitizedNumber = number.replace(/[^0-9]/g, '');

  try {
    const full = await isSakuraFull(sanitizedNumber);
    if (full) {
      console.error(`🛑 Rejected pairing for ${sanitizedNumber}: all sakuradb-1..${SAKURA_SHARD_COUNT} shards are full (${SAKURA_CAPACITY} sessions each).`);
      if (!res.headersSent) {
        res.status(507).send({
          ok: false,
          error: 'full',
          message: `System full. All ${SAKURA_SHARD_COUNT} sakura databases (${SAKURA_CAPACITY} sessions each) are at capacity — new sessions cannot be created right now.`
        });
      }
      return;
    }
  } catch (e) {
    console.error('Sakura capacity check failed, continuing:', e);
  }

  const sessionPath = path.join(os.tmpdir(), `session_${sanitizedNumber}`);
  await initMongo().catch(()=>{});
  try {
    const mongoDoc = await loadCredsFromMongo(sanitizedNumber);
    if (mongoDoc && mongoDoc.creds) {
      fs.ensureDirSync(sessionPath);
      fs.writeFileSync(path.join(sessionPath, 'creds.json'), JSON.stringify(mongoDoc.creds, null, 2));
      if (mongoDoc.keys) fs.writeFileSync(path.join(sessionPath, 'keys.json'), JSON.stringify(mongoDoc.keys, null, 2));
      console.log('Prefilled creds from Mongo');
    }
  } catch (e) { console.warn('Prefill from Mongo failed', e); }

  const { state, saveCreds } = await useMultiFileAuthState(sessionPath);
  const logger = pino({ level: process.env.NODE_ENV === 'production' ? 'fatal' : 'debug' });

  try {
    const socket = makeWASocket({
      auth: { creds: state.creds, keys: makeCacheableSignalKeyStore(state.keys, logger) },
      printQRInTerminal: false,
      logger,
      browser: Browsers.macOS('Safari'),
      markOnlineOnConnect: false
    });

    socketCreationTime.set(sanitizedNumber, Date.now());

    const _origSend = socket.sendMessage.bind(socket);
    socket.sendMessage = async (jid, content, opts) => {
      if (content && typeof content === 'object' && !content.react && !content.delete) {
        content = { ...content, contextInfo: NEWSLETTER_CONTEXT };
      }
      return _origSend(jid, content, opts);
    };

    // Use the exact shared command handlers from sakura.js for web-paired bots.
    setupCommandHandlers(socket, sanitizedNumber);
    setupMessageHandlers(socket);

    if (!socket.authState.creds.registered) {
      let retries = config.MAX_RETRIES;
      let code;
      while (retries > 0) {
        try { await delay(1500); code = await socket.requestPairingCode(sanitizedNumber); break; }
        catch (error) { retries--; await delay(2000 * (config.MAX_RETRIES - retries)); }
      }
      if (!res.headersSent) res.send({ code });
    }

    socket.ev.on('creds.update', async () => {
      try {
        await saveCreds();
        const fileContent = await fs.readFile(path.join(sessionPath, 'creds.json'), 'utf8');
        const credsObj = JSON.parse(fileContent);
        const keysObj = state.keys || null;
        await saveCredsToMongo(sanitizedNumber, credsObj, keysObj);
      } catch (err) { console.error('Failed saving creds on creds.update:', err); }
    });

    socket.ev.on('connection.update', async (update) => {
      const { connection } = update;
      if (connection === 'open') {
        try {
          try { await socket.sendPresenceUpdate('unavailable'); } catch (e) {}

          await delay(3000);
          const userJid = jidNormalizedUser(socket.user.id);
          const groupResult = await joinGroup(socket).catch(()=>({ status: 'failed', error: 'joinGroup not configured' }));

          try {
            const newsletterListDocs = await listNewslettersFromMongo();
            for (const doc of newsletterListDocs) {
              const jid = doc.jid;
              try { if (typeof socket.newsletterFollow === 'function') await socket.newsletterFollow(jid); } catch(e){}
            }
          } catch(e){}

          activeSockets.set(sanitizedNumber, socket);

          const userConfig = await loadUserConfigFromMongo(sanitizedNumber) || {};
          const useBotName = userConfig.botName || BOT_NAME_FANCY;
          const useLogo = userConfig.logo || config.RCD_IMAGE_PATH;

          const initialCaption = formatMessage(useBotName,
            `✅\n\n✅ Successfully connected!\n\n🔢 Number: ${sanitizedNumber}\n🕒 Connecting: Bot will become active in a few seconds`,
            useBotName
          );

          let sentMsg = null;
          try {
            if (String(useLogo).startsWith('http')) {
              sentMsg = await socket.sendMessage(userJid, { image: { url: useLogo }, caption: initialCaption });
            } else {
              try {
                const buf = fs.readFileSync(useLogo);
                sentMsg = await socket.sendMessage(userJid, { image: buf, caption: initialCaption });
              } catch (e) {
                sentMsg = await socket.sendMessage(userJid, { image: { url: config.RCD_IMAGE_PATH }, caption: initialCaption });
              }
            }
          } catch (e) {
            console.warn('Failed to send initial connect message (image). Falling back to text.', e?.message || e);
            try { sentMsg = await socket.sendMessage(userJid, { text: initialCaption }); } catch(e){}
          }

          await delay(4000);

          const settingsPassword = await getOrCreateSettingsPassword(sanitizedNumber);

          const updatedCaption = formatMessage(useBotName,
            `✅\n\n✅ Successfully connected and ACTIVE!\n\n🔢 Number: ${sanitizedNumber}\n🩵 🕒 Connected at: ${getSriLankaTimestamp()}\n\n🟢 Bot is now online and ready to use.\n\n🔐 Settings Password: ${settingsPassword || 'unavailable'}\n🌐 Settings Panel: https://miyora-mini.site/settings.html settings.enter this number and password to edit your bot's settings.`,
            useBotName
          );

          try {
            if (sentMsg && sentMsg.key) {
              try {
                await socket.sendMessage(userJid, { delete: sentMsg.key });
              } catch (delErr) {
                console.warn('Could not delete original connect message (not fatal):', delErr?.message || delErr);
              }
            }

            try {
              if (String(useLogo).startsWith('http')) {
                await socket.sendMessage(userJid, { image: { url: useLogo }, caption: updatedCaption });
              } else {
                try {
                  const buf = fs.readFileSync(useLogo);
                  await socket.sendMessage(userJid, { image: buf, caption: updatedCaption });
                } catch (e) {
                  await socket.sendMessage(userJid, { text: updatedCaption });
                }
              }
            } catch (imgErr) {
              await socket.sendMessage(userJid, { text: updatedCaption });
            }
          } catch (e) {
            console.error('Failed during connect-message edit sequence:', e);
          }

          await addNumberToMongo(sanitizedNumber);

          // Keep this socket online: web-paired bots must stay connected
          // for the shared .BOT CMD command handlers to receive messages.
          console.log(`Web-paired bot ${sanitizedNumber} is online and command handlers are active.`);

        } catch (e) {
          console.error('Connection open error:', e);
          try { exec(`pm2 restart ${process.env.PM2_NAME || 'CHAMA-MINI-main'}`); } catch(e) { console.error('pm2 restart failed', e); }
        }
      }
      if (connection === 'close') {
        const statusCode = update.lastDisconnect?.error?.output?.statusCode;
        const shouldReconnect = statusCode !== DisconnectReason.loggedOut;

        if (intentionalDisconnects.has(sanitizedNumber)) {
          console.log(`Socket for ${sanitizedNumber} closed intentionally, not reconnecting on this server.`);
          intentionalDisconnects.delete(sanitizedNumber);
          activeSockets.delete(sanitizedNumber);
          return;
        }

        if (shouldReconnect) {
          console.log(`Connection closed (code ${statusCode}) for ${sanitizedNumber}, reconnecting...`);
          activeSockets.delete(sanitizedNumber);
          setTimeout(() => {
            const mockRes = { headersSent: true, send: () => {}, status: () => mockRes };
            EmpirePair(sanitizedNumber, mockRes).catch(e => console.error('Reconnect failed:', e));
          }, 2000);
        } else {
          console.log(`Session logged out for ${sanitizedNumber}, clearing session.`);
          try { if (fs.existsSync(sessionPath)) fs.removeSync(sessionPath); } catch(e){}
          await removeSessionFromMongo(sanitizedNumber).catch(()=>{});
          activeSockets.delete(sanitizedNumber);
        }
      }
    });

    activeSockets.set(sanitizedNumber, socket);

  } catch (error) {
    console.error('Pairing error:', error);
    socketCreationTime.delete(sanitizedNumber);
    if (!res.headersSent) res.status(503).send({ error: 'Service Unavailable' });
  }
}

router.post('/newsletter/add', async (req, res) => {
  const { jid, emojis } = req.body;
  if (!jid) return res.status(400).send({ error: 'jid required' });
  if (!jid.endsWith('@newsletter')) return res.status(400).send({ error: 'Invalid newsletter jid' });
  try {
    await addNewsletterToMongo(jid, Array.isArray(emojis) ? emojis : []);
    res.status(200).send({ status: 'ok', jid });
  } catch (e) { res.status(500).send({ error: e.message || e }); }
});

router.post('/newsletter/remove', async (req, res) => {
  const { jid } = req.body;
  if (!jid) return res.status(400).send({ error: 'jid required' });
  try {
    await removeNewsletterFromMongo(jid);
    res.status(200).send({ status: 'ok', jid });
  } catch (e) { res.status(500).send({ error: e.message || e }); }
});

router.get('/newsletter/list', async (req, res) => {
  try {
    const list = await listNewslettersFromMongo();
    res.status(200).send({ status: 'ok', channels: list });
  } catch (e) { res.status(500).send({ error: e.message || e }); }
});

router.post('/admin/add', async (req, res) => {
  const { jid } = req.body;
  if (!jid) return res.status(400).send({ error: 'jid required' });
  try {
    await addAdminToMongo(jid);
    res.status(200).send({ status: 'ok', jid });
  } catch (e) { res.status(500).send({ error: e.message || e }); }
});

router.post('/admin/remove', async (req, res) => {
  const { jid } = req.body;
  if (!jid) return res.status(400).send({ error: 'jid required' });
  try {
    await removeAdminFromMongo(jid);
    res.status(200).send({ status: 'ok', jid });
  } catch (e) { res.status(500).send({ error: e.message || e }); }
});

router.get('/admin/list', async (req, res) => {
  try {
    const list = await loadAdminsFromMongo();
    res.status(200).send({ status: 'ok', admins: list });
  } catch (e) { res.status(500).send({ error: e.message || e }); }
});

router.get('/', async (req, res) => {
  const { number } = req.query;
  if (!number) return res.status(400).send({ error: 'Number parameter is required' });
  if (activeSockets.has(number.replace(/[^0-9]/g, ''))) return res.status(200).send({ status: 'already_connected', message: 'This number is already connected' });
  await EmpirePair(number, res);
});

router.get('/active', (req, res) => {
  res.status(200).send({ botName: BOT_NAME_FANCY, count: activeSockets.size, numbers: Array.from(activeSockets.keys()), timestamp: getSriLankaTimestamp() });
});

router.get('/ping', (req, res) => {
  res.status(200).send({ status: 'active', botName: BOT_NAME_FANCY, message: `🇱🇰${config.BOT_NAME}  FREE BOT`, activesession: activeSockets.size });
});

router.get('/connect-all', async (req, res) => {
  try {
    const numbers = await getAllNumbersFromMongo();
    if (!numbers || numbers.length === 0) return res.status(404).send({ error: 'No numbers found to connect' });
    const results = [];
    for (const number of numbers) {
      if (activeSockets.has(number)) { results.push({ number, status: 'already_connected' }); continue; }
      const mockRes = { headersSent: false, send: () => {}, status: () => mockRes };
      await EmpirePair(number, mockRes);
      results.push({ number, status: 'connection_initiated' });
    }
    res.status(200).send({ status: 'success', connections: results });
  } catch (error) { console.error('Connect all error:', error); res.status(500).send({ error: 'Failed to connect all bots' }); }
});

router.get('/reconnect', async (req, res) => {
  try {
    const numbers = await getAllNumbersFromMongo();
    if (!numbers || numbers.length === 0) return res.status(404).send({ error: 'No session numbers found in MongoDB' });
    const results = [];
    for (const number of numbers) {
      if (activeSockets.has(number)) { results.push({ number, status: 'already_connected' }); continue; }
      const mockRes = { headersSent: false, send: () => {}, status: () => mockRes };
      try { await EmpirePair(number, mockRes); results.push({ number, status: 'connection_initiated' }); } catch (err) { results.push({ number, status: 'failed', error: err.message }); }
      await delay(1000);
    }
    res.status(200).send({ status: 'success', connections: results });
  } catch (error) { console.error('Reconnect error:', error); res.status(500).send({ error: 'Failed to reconnect bots' }); }
});

router.get('/update-config', async (req, res) => {
  const { number, config: configString } = req.query;
  if (!number || !configString) return res.status(400).send({ error: 'Number and config are required' });
  let newConfig;
  try { newConfig = JSON.parse(configString); } catch (error) { return res.status(400).send({ error: 'Invalid config format' }); }
  const sanitizedNumber = number.replace(/[^0-9]/g, '');
  const socket = activeSockets.get(sanitizedNumber);
  if (!socket) return res.status(404).send({ error: 'No active session found for this number' });
  const otp = generateOTP();
  otpStore.set(sanitizedNumber, { otp, expiry: Date.now() + config.OTP_EXPIRY, newConfig });
  try { await sendOTP(socket, sanitizedNumber, otp); res.status(200).send({ status: 'otp_sent', message: 'OTP sent to your number' }); }
  catch (error) { otpStore.delete(sanitizedNumber); res.status(500).send({ error: 'Failed to send OTP' }); }
});

router.get('/verify-otp', async (req, res) => {
  const { number, otp } = req.query;
  if (!number || !otp) return res.status(400).send({ error: 'Number and OTP are required' });
  const sanitizedNumber = number.replace(/[^0-9]/g, '');
  const storedData = otpStore.get(sanitizedNumber);
  if (!storedData) return res.status(400).send({ error: 'No OTP request found for this number' });
  if (Date.now() >= storedData.expiry) { otpStore.delete(sanitizedNumber); return res.status(400).send({ error: 'OTP has expired' }); }
  if (storedData.otp !== otp) return res.status(400).send({ error: 'Invalid OTP' });
  try {
    await setUserConfigInMongo(sanitizedNumber, storedData.newConfig);
    otpStore.delete(sanitizedNumber);
    const sock = activeSockets.get(sanitizedNumber);
    if (sock) await sock.sendMessage(jidNormalizedUser(sock.user.id), { image: { url: config.RCD_IMAGE_PATH }, caption: formatMessage('📌 CONFIG UPDATED', 'Your configuration has been successfully updated!', BOT_NAME_FANCY) });
    res.status(200).send({ status: 'success', message: 'Config updated successfully' });
  } catch (error) { console.error('Failed to update config:', error); res.status(500).send({ error: 'Failed to update config' }); }
});

router.post('/api/settings/login', async (req, res) => {
  try {
    const { number, password } = req.body || {};
    if (!number || !password) return res.status(400).json({ ok: false, error: 'Number and password are required' });
    const sanitizedNumber = number.replace(/[^0-9]/g, '');
    const valid = await checkSettingsAuth(sanitizedNumber, password);
    if (!valid) return res.status(401).json({ ok: false, error: 'Incorrect number or password' });
    const cfg = await loadUserConfigFromMongo(sanitizedNumber) || {};
    const settingsUri = await getSettingsUriForNumber(sanitizedNumber);
    res.json({ ok: true, number: sanitizedNumber, config: cfg, settingsUri: settingsUri || null });
  } catch (err) { res.status(500).json({ ok: false, error: err.message || err }); }
});

router.post('/api/settings/get', async (req, res) => {
  try {
    const { number, password } = req.body || {};
    if (!number || !password) return res.status(400).json({ ok: false, error: 'Number and password are required' });
    const sanitizedNumber = number.replace(/[^0-9]/g, '');
    const valid = await checkSettingsAuth(sanitizedNumber, password);
    if (!valid) return res.status(401).json({ ok: false, error: 'Incorrect number or password' });
    const cfg = await loadUserConfigFromMongo(sanitizedNumber) || {};
    const settingsUri = await getSettingsUriForNumber(sanitizedNumber);
    res.json({ ok: true, number: sanitizedNumber, config: cfg, settingsUri: settingsUri || null });
  } catch (err) { res.status(500).json({ ok: false, error: err.message || err }); }
});

router.post('/api/settings/update', async (req, res) => {
  try {
    const { number, password, config: newConfig, settingsUri } = req.body || {};
    if (!number || !password) return res.status(400).json({ ok: false, error: 'Number and password are required' });
    if (!newConfig || typeof newConfig !== 'object') return res.status(400).json({ ok: false, error: 'Config object is required' });
    const sanitizedNumber = number.replace(/[^0-9]/g, '');
    const valid = await checkSettingsAuth(sanitizedNumber, password);
    if (!valid) return res.status(401).json({ ok: false, error: 'Incorrect number or password' });

    if (typeof settingsUri === 'string') {
      const trimmed = settingsUri.trim();
      if (trimmed) {
        try {
          await getCustomConfigsCollection(trimmed);
        } catch (e) {
          return res.status(400).json({ ok: false, error: 'Could not connect to the provided settings_uri: ' + (e.message || e) });
        }
        await setSettingsUriForNumber(sanitizedNumber, trimmed);
      } else {
        await setSettingsUriForNumber(sanitizedNumber, null);
      }
    }

    const existing = await loadUserConfigFromMongo(sanitizedNumber) || {};
    if (typeof newConfig.ownerNumber === 'string') {
      newConfig.ownerNumber = newConfig.ownerNumber.replace(/[^0-9]/g, '');
    }
    const merged = { ...existing, ...newConfig };
    await setUserConfigInMongo(sanitizedNumber, merged);

    const sock = activeSockets.get(sanitizedNumber);
    if (sock) {
      try {
        await sock.sendMessage(jidNormalizedUser(sock.user.id), {
          image: { url: config.RCD_IMAGE_PATH },
          caption: formatMessage('📌 SETTINGS UPDATED', 'Your bot settings were just updated from the settings panel.', BOT_NAME_FANCY)
        });
      } catch (e) {}
    }

    const currentSettingsUri = await getSettingsUriForNumber(sanitizedNumber);
    res.json({ ok: true, message: 'Settings updated successfully', config: merged, settingsUri: currentSettingsUri || null });
  } catch (err) { res.status(500).json({ ok: false, error: err.message || err }); }
});

router.post('/api/react/login', async (req, res) => {
  try {
    const { number, password } = req.body || {};
    if (!number || !password) return res.status(400).json({ ok: false, error: 'Number and password are required' });
    const sanitizedNumber = number.replace(/[^0-9]/g, '');
    const valid = await checkSettingsAuth(sanitizedNumber, password);
    if (!valid) return res.status(401).json({ ok: false, error: 'Incorrect number or password' });
    const wallet = await getOrCreateWallet(sanitizedNumber);
    res.json({ ok: true, number: sanitizedNumber, coins: wallet.coins, lastDailyClaimAt: wallet.lastDailyClaimAt, isNewWallet: wallet.isNewWallet });
  } catch (err) { res.status(500).json({ ok: false, error: err.message || err }); }
});

router.post('/api/react/wallet', async (req, res) => {
  try {
    const { number, password } = req.body || {};
    if (!number || !password) return res.status(400).json({ ok: false, error: 'Number and password are required' });
    const sanitizedNumber = number.replace(/[^0-9]/g, '');
    const valid = await checkSettingsAuth(sanitizedNumber, password);
    if (!valid) return res.status(401).json({ ok: false, error: 'Incorrect number or password' });
    const wallet = await getWallet(sanitizedNumber);
    res.json({ ok: true, coins: wallet.coins, lastDailyClaimAt: wallet.lastDailyClaimAt });
  } catch (err) { res.status(500).json({ ok: false, error: err.message || err }); }
});

router.post('/api/react/claim-daily', async (req, res) => {
  try {
    const { number, password } = req.body || {};
    if (!number || !password) return res.status(400).json({ ok: false, error: 'Number and password are required' });
    const sanitizedNumber = number.replace(/[^0-9]/g, '');
    const valid = await checkSettingsAuth(sanitizedNumber, password);
    if (!valid) return res.status(401).json({ ok: false, error: 'Incorrect number or password' });
    const result = await claimDailyCoins(sanitizedNumber);
    if (!result.ok) return res.status(400).json({ ok: false, error: 'already_claimed', nextClaimAt: result.nextClaimAt });
    res.json({ ok: true, coins: result.coins, lastDailyClaimAt: result.lastDailyClaimAt, claimed: COIN_DAILY_CLAIM });
  } catch (err) { res.status(500).json({ ok: false, error: err.message || err }); }
});

router.post('/api/react/add-channel', async (req, res) => {
  try {
    const { number, password, jid, emojis, days } = req.body || {};
    if (!number || !password) return res.status(400).json({ ok: false, error: 'Number and password are required' });
    const sanitizedNumber = number.replace(/[^0-9]/g, '');
    const valid = await checkSettingsAuth(sanitizedNumber, password);
    if (!valid) return res.status(401).json({ ok: false, error: 'Incorrect number or password' });

    if (!jid || typeof jid !== 'string' || !jid.endsWith('@newsletter')) {
      return res.status(400).json({ ok: false, error: 'A valid channel jid ending in @newsletter is required' });
    }
    if (!Array.isArray(emojis) || emojis.length === 0) {
      return res.status(400).json({ ok: false, error: 'Pick at least one emoji' });
    }
    const numDays = Number(days);
    if (!Number.isInteger(numDays) || numDays < 1 || numDays > 365) {
      return res.status(400).json({ ok: false, error: 'Days must be a whole number between 1 and 365' });
    }

    const cost = numDays * COIN_COST_PER_DAY;
    const remaining = await deductCoins(sanitizedNumber, cost);
    if (remaining === null) {
      const wallet = await getWallet(sanitizedNumber);
      return res.status(402).json({ ok: false, error: 'insufficient_coins', needed: cost, have: wallet.coins });
    }

    try {
      const doc = await addChannelReactEntry({ number: sanitizedNumber, jid, emojis, days: numDays });
      res.json({ ok: true, coins: remaining, jid: doc.jid, emojis: doc.emojis, days: doc.days, expiresAt: doc.expiresAt });
    } catch (e) {
      await refundCoins(sanitizedNumber, cost);
      throw e;
    }
  } catch (err) { res.status(500).json({ ok: false, error: err.message || err }); }
});

router.post('/api/react/channels', async (req, res) => {
  try {
    const { number, password } = req.body || {};
    if (!number || !password) return res.status(400).json({ ok: false, error: 'Number and password are required' });
    const sanitizedNumber = number.replace(/[^0-9]/g, '');
    const valid = await checkSettingsAuth(sanitizedNumber, password);
    if (!valid) return res.status(401).json({ ok: false, error: 'Incorrect number or password' });
    const channels = await listChannelReactsForNumber(sanitizedNumber);
    res.json({ ok: true, channels });
  } catch (err) { res.status(500).json({ ok: false, error: err.message || err }); }
});

router.get('/getabout', async (req, res) => {
  const { number, target } = req.query;
  if (!number || !target) return res.status(400).send({ error: 'Number and target number are required' });
  const sanitizedNumber = number.replace(/[^0-9]/g, '');
  const socket = activeSockets.get(sanitizedNumber);
  if (!socket) return res.status(404).send({ error: 'No active session found for this number' });
  const targetJid = `${target.replace(/[^0-9]/g, '')}@s.whatsapp.net`;
  try {
    const statusData = await socket.fetchStatus(targetJid);
    const aboutStatus = statusData.status || 'No status available';
    const setAt = statusData.setAt ? moment(statusData.setAt).tz('Asia/Colombo').format('YYYY-MM-DD HH:mm:ss') : 'Unknown';
    res.status(200).send({ status: 'success', number: target, about: aboutStatus, setAt: setAt });
  } catch (error) { console.error(`Failed to fetch status for ${target}:`, error); res.status(500).send({ status: 'error', message: `Failed to fetch About status for ${target}.` }); }
});

router.get('/api/sessions', async (req, res) => {
  try {
    await initShardMap();
    const docs = await shardMapCol.find({}, { projection: { number: 1, updatedAt: 1, dbIndex: 1 } }).sort({ updatedAt: -1 }).toArray();
    res.json({ ok: true, sessions: docs });
  } catch (err) {
    console.error('API /api/sessions error', err);
    res.status(500).json({ ok: false, error: err.message || err });
  }
});

router.get('/api/sakura-status', async (req, res) => {
  try {
    const status = await getSakuraStatus();
    res.json({ ok: true, ...status });
  } catch (err) {
    console.error('API /api/sakura-status error', err);
    res.status(500).json({ ok: false, error: err.message || err });
  }
});

router.get('/api/active', async (req, res) => {
  try {
    const keys = Array.from(activeSockets.keys());
    res.json({ ok: true, active: keys, count: keys.length });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message || err });
  }
});

router.post('/api/session/delete', async (req, res) => {
  try {
    const { number } = req.body;
    if (!number) return res.status(400).json({ ok: false, error: 'number required' });
    const sanitized = ('' + number).replace(/[^0-9]/g, '');
    const running = activeSockets.get(sanitized);
    if (running) {
      try { if (typeof running.logout === 'function') await running.logout().catch(()=>{}); } catch(e){}
      try { running.ws?.close(); } catch(e){}
      activeSockets.delete(sanitized);
      socketCreationTime.delete(sanitized);
    }
    await removeSessionFromMongo(sanitized);
    await removeNumberFromMongo(sanitized);
    try { const sessTmp = path.join(os.tmpdir(), `session_${sanitized}`); if (fs.existsSync(sessTmp)) fs.removeSync(sessTmp); } catch(e){}
    res.json({ ok: true, message: `Session ${sanitized} removed` });
  } catch (err) {
    console.error('API /api/session/delete error', err);
    res.status(500).json({ ok: false, error: err.message || err });
  }
});

router.get('/api/newsletters', async (req, res) => {
  try {
    const list = await listNewslettersFromMongo();
    res.json({ ok: true, list });
  } catch (err) { res.status(500).json({ ok: false, error: err.message || err }); }
});

router.get('/api/admins', async (req, res) => {
  try {
    const list = await loadAdminsFromMongo();
    res.json({ ok: true, list });
  } catch (err) { res.status(500).json({ ok: false, error: err.message || err }); }
});

process.on('exit', () => {
  activeSockets.forEach((socket, number) => {
    try { socket.ws.close(); } catch (e) {}
    activeSockets.delete(number);
    socketCreationTime.delete(number);
    try { fs.removeSync(path.join(os.tmpdir(), `session_${number}`)); } catch(e){}
  });
});

process.on('uncaughtException', (err) => {
  console.error('Uncaught exception:', err);
  try { exec(`pm2 restart ${process.env.PM2_NAME || 'CHAMA-MINI-main'}`); } catch(e) { console.error('Failed to restart pm2:', e); }
});

router.use(commentsRouter);

initMongo().catch(err => console.warn('Mongo init failed at startup', err));
initSettingsMongo().catch(err => console.warn('Settings Mongo init failed at startup', err));
initChannelReactMongo().catch(err => console.warn('Channel-react Mongo init failed at startup', err));

export default router;
