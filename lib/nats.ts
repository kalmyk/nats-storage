import {
  connect,
  consumerOpts,
  createInbox,
  RetentionPolicy,
  StorageType,
  StringCodec,
  type JetStreamClient,
  type JetStreamManager,
  type NatsConnection
} from "nats";
import {
  applyAccountUpdatedEvent,
  applySupplyEvent,
  resetItemAccounts,
  resetSupplies
} from "@/lib/store";
import type { AccountUpdatedEvent, SupplyEvent } from "@/lib/types";

const NATS_URL = process.env.NATS_URL || "nats://127.0.0.1:4222";
const SUPPLY_SUBJECT = "supplies.changed";
const SUPPLY_STREAM = "SUPPLIES";
const ACCOUNT_SUBJECT_PREFIX = "accounts.updated";
const ACCOUNT_SUBJECT_WILDCARD = "accounts.updated.*";
const ACCOUNT_STREAM = "ACCOUNTS";

let ncPromise: Promise<NatsConnection> | undefined;
let jsPromise: Promise<JetStreamClient> | undefined;
let subscriberStarted = false;
let subscriberStartPromise: Promise<void> | undefined;
const sc = StringCodec();

async function getConnection(): Promise<NatsConnection> {
  if (!ncPromise) {
    ncPromise = connect({ servers: NATS_URL });
  }
  return ncPromise;
}

async function getJetStream(): Promise<JetStreamClient> {
  if (!jsPromise) {
    const nc = await getConnection();
    jsPromise = Promise.resolve(nc.jetstream());
  }
  return jsPromise;
}

async function getJetStreamManager(): Promise<JetStreamManager> {
  const nc = await getConnection();
  return nc.jetstreamManager();
}

async function ensureSupplyStream(): Promise<void> {
  const jsm = await getJetStreamManager();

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
  const jsm = await getJetStreamManager();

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

export function getAccountSubject(itemName: string): string {
  return `${ACCOUNT_SUBJECT_PREFIX}.${encodeURIComponent(itemName)}`;
}

export async function publishSupplyEvent(event: SupplyEvent): Promise<void> {
  await ensureSupplyStream();
  const js = await getJetStream();
  await js.publish(SUPPLY_SUBJECT, sc.encode(JSON.stringify(event)));
}

export async function ensureAppSubscribers(): Promise<void> {
  if (subscriberStarted) {
    return;
  }
  if (subscriberStartPromise) {
    await subscriberStartPromise;
    return;
  }

  subscriberStartPromise = (async () => {
    await ensureSupplyStream();
    await ensureAccountStream();

    const js = await getJetStream();

    const supplyOpts = consumerOpts();
    supplyOpts.deliverAll();
    supplyOpts.deliverTo(createInbox());
    supplyOpts.ackExplicit();
    supplyOpts.manualAck();

    const accountOpts = consumerOpts();
    accountOpts.deliverAll();
    accountOpts.deliverTo(createInbox());
    accountOpts.ackExplicit();
    accountOpts.manualAck();

    const supplySub = await js.subscribe(SUPPLY_SUBJECT, supplyOpts);
    const accountSub = await js.subscribe(ACCOUNT_SUBJECT_WILDCARD, accountOpts);

    resetSupplies();
    resetItemAccounts();
    subscriberStarted = true;

    (async () => {
      for await (const msg of supplySub) {
        try {
          const event = JSON.parse(sc.decode(msg.data)) as SupplyEvent;
          applySupplyEvent(event);
        } catch (error) {
          console.error("Failed to process supply event:", error);
        } finally {
          msg.ack();
        }
      }
    })().catch((error: unknown) => {
      console.error("Supply subscriber stopped:", error);
      subscriberStarted = false;
      subscriberStartPromise = undefined;
    });

    (async () => {
      for await (const msg of accountSub) {
        try {
          const event = JSON.parse(sc.decode(msg.data)) as AccountUpdatedEvent;
          applyAccountUpdatedEvent(event);
        } catch (error) {
          console.error("Failed to process account update event:", error);
        } finally {
          msg.ack();
        }
      }
    })().catch((error: unknown) => {
      console.error("Account subscriber stopped:", error);
      subscriberStarted = false;
      subscriberStartPromise = undefined;
    });
  })();

  try {
    await subscriberStartPromise;
  } finally {
    if (subscriberStarted) {
      subscriberStartPromise = undefined;
    }
  }
}
