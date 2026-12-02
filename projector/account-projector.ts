import {
  connect,
  consumerOpts,
  createInbox,
  RetentionPolicy,
  StorageType,
  StringCodec,
  type JetStreamClient,
  type JetStreamManager,
  type KV,
  type NatsConnection
} from "nats";
import type { AccountUpdatedEvent, SupplyEvent } from "@/lib/types";

const NATS_URL = process.env.NATS_URL || "nats://127.0.0.1:4222";
const SUPPLY_SUBJECT = "supplies.changed";
const SUPPLY_STREAM = "SUPPLIES";
const ACCOUNT_SUBJECT_PREFIX = "accounts.updated";
const ACCOUNT_SUBJECT_WILDCARD = "accounts.updated.*";
const ACCOUNT_STREAM = "ACCOUNTS";
const ACCOUNT_KV_BUCKET = "ACCOUNT_STATE";
const PROJECTOR_DURABLE = "ACCOUNT_PROJECTOR";

const sc = StringCodec();
const accounts = new Map<string, AccountUpdatedEvent>();

let nc: NatsConnection;
let js: JetStreamClient;
let jsm: JetStreamManager;
let kv: KV;

function accountKey(itemName: string): string {
  return encodeURIComponent(itemName);
}

function getAccountSubject(itemName: string): string {
  return `${ACCOUNT_SUBJECT_PREFIX}.${encodeURIComponent(itemName)}`;
}

async function ensureSupplyStream(): Promise<void> {
  try {
    await jsm.streams.info(SUPPLY_STREAM);
  } catch {
    await jsm.streams.add({
      name: SUPPLY_STREAM,
      subjects: [SUPPLY_SUBJECT],
      storage: StorageType.File,
      retention: RetentionPolicy.Limits
    });
  }
}

async function ensureAccountStream(): Promise<void> {
  try {
    await jsm.streams.info(ACCOUNT_STREAM);
  } catch {
    await jsm.streams.add({
      name: ACCOUNT_STREAM,
      subjects: [ACCOUNT_SUBJECT_WILDCARD],
      storage: StorageType.File,
      retention: RetentionPolicy.Limits
    });
  }
}

async function loadStateFromKv(): Promise<void> {
  const keys = await kv.keys();
  for await (const key of keys) {
    const entry = await kv.get(key);
    if (!entry || entry.operation !== "PUT") {
      continue;
    }

    const event = entry.json<AccountUpdatedEvent>();
    accounts.set(event.itemName, event);
  }
}

function applySupplyToAccounts(event: SupplyEvent): void {
  const previous = accounts.get(event.itemName);
  const updated: AccountUpdatedEvent = {
    itemName: event.itemName,
    count: (previous?.count ?? 0) + event.quantity,
    amount: (previous?.amount ?? 0) + event.amount,
    sourceSupplyId: event.id,
    updatedAt: new Date().toISOString()
  };

  accounts.set(event.itemName, updated);
}

async function rebuildStateFromSupplyStream(): Promise<void> {
  const info = await jsm.streams.info(SUPPLY_STREAM);
  const lastSeq = info.state.last_seq;

  for (let seq = 1; seq <= lastSeq; seq += 1) {
    try {
      const stored = await jsm.streams.getMessage(SUPPLY_STREAM, { seq });
      const event = JSON.parse(sc.decode(stored.data)) as SupplyEvent;
      applySupplyToAccounts(event);
    } catch {
      // Skip missing/deleted stream sequence slots.
    }
  }
}

async function publishAccountSnapshot(
  updated: AccountUpdatedEvent,
  itemName: string
): Promise<void> {
  await kv.put(accountKey(itemName), sc.encode(JSON.stringify(updated)));
  await js.publish(getAccountSubject(itemName), sc.encode(JSON.stringify(updated)));
}

async function publishAllAccountSnapshots(sourceSupplyId: string): Promise<void> {
  const now = new Date().toISOString();
  for (const [itemName, account] of accounts) {
    const snapshot: AccountUpdatedEvent = {
      ...account,
      sourceSupplyId,
      updatedAt: now
    };
    accounts.set(itemName, snapshot);
    await publishAccountSnapshot(snapshot, itemName);
  }
}

async function handleSupplyEvent(event: SupplyEvent): Promise<void> {
  applySupplyToAccounts(event);
  const updated = accounts.get(event.itemName);
  if (!updated) {
    return;
  }
  await publishAccountSnapshot(updated, event.itemName);
}

async function start(): Promise<void> {
  nc = await connect({ servers: NATS_URL });
  js = nc.jetstream();
  jsm = await nc.jetstreamManager();

  await ensureSupplyStream();
  await ensureAccountStream();

  kv = await js.views.kv(ACCOUNT_KV_BUCKET, {
    history: 1,
    storage: StorageType.File
  });

  await loadStateFromKv();
  if (accounts.size === 0) {
    await rebuildStateFromSupplyStream();
    await publishAllAccountSnapshots("bootstrap-rebuild");
  }

  const opts = consumerOpts();
  opts.durable(PROJECTOR_DURABLE);
  opts.deliverAll();
  opts.deliverTo(createInbox());
  opts.ackExplicit();
  opts.manualAck();

  const sub = await js.subscribe(SUPPLY_SUBJECT, opts);
  console.log(`[account-projector] ready on ${NATS_URL}`);

  for await (const msg of sub) {
    try {
      const event = JSON.parse(sc.decode(msg.data)) as SupplyEvent;
      await handleSupplyEvent(event);
      console.log(
        `[account-projector] processed supply event id=${event.id} item=${event.itemName} quantity=${event.quantity} amount=${event.amount}`
      );
    } catch (error) {
      console.error("[account-projector] failed to handle supply event", error);
    } finally {
      msg.ack();
    }
  }
}

start().catch((error: unknown) => {
  console.error("[account-projector] fatal", error);
  process.exit(1);
});
