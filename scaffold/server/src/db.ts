import { MongoClient, type Db } from 'mongodb';
import { config } from './config.js';

let client: MongoClient | undefined;

// Connects on first use. Call from anywhere: const db = await getDb();
export async function getDb(): Promise<Db> {
  if (!client) {
    client = new MongoClient(config.mongoUrl);
    await client.connect();
  }
  return client.db();
}

export async function ensureIndexes(): Promise<void> {
  const db = await getDb();
  await Promise.all([
    db.collection('messages').createIndex({ workspace: 1, message_id: 1 }, { unique: true }),
    db.collection('messages').createIndex({ workspace: 1, contact: 1, occurred_at: 1, message_id: 1 }),
    db.collection('conversations').createIndex({ workspace: 1, contact: 1 }, { unique: true }),
    db.collection('conversations').createIndex({ workspace: 1, lastActivityAt: -1, _id: -1 }),
    db.collection('outbound').createIndex({ client_ref: 1 }, { unique: true }),
    db.collection('outbound').createIndex({ done: 1, nextAttemptAt: 1 }),
    db.collection('events').createIndex({ workspace: 1, seq: 1 }, { unique: true }),
    db.collection('events').createIndex({ workspace: 1, key: 1 }, { unique: true }),
    db.collection('webhook_events').createIndex({ event_id: 1 }, { unique: true }),
  ]);
}
