# Small Shop Implementation Details

This project demonstrates an event-driven small shop system built on Next.js and NATS JetStream.

## Goal

- Collect supply data (`supplierName`, `itemName`, `quantity`, `amount`)
- Build and maintain item-account totals (`itemName`, `count`, `amount`)
- Stream live UI updates using SSE
- Persist events and projection state across restarts

## Decoupling Data Collection and Processing

The architecture intentionally **decouples data collection from data processing**:

- Data collection is handled by the web API:
  - `POST /api/supplies` validates input and publishes `supplies.changed`
- Data processing is handled by a dedicated process:
  - `projector/account-projector.ts` consumes `supplies.changed`
  - computes account totals
  - publishes `accounts.updated.<item>`
  - stores latest account state in JetStream KV (`ACCOUNT_STATE`)

This separation means the API can stay lightweight while processing logic evolves independently.

## Event Flows

1. User submits supply form.
2. Next.js route publishes `supplies.changed` to `SUPPLIES` stream.
3. Account projector consumes supply events with durable consumer `ACCOUNT_PROJECTOR`.
4. Projector updates account totals and publishes `accounts.updated.<item>` to `ACCOUNTS` stream.
5. Next.js app subscribers materialize in-memory read models for UI.
6. SSE endpoint pushes updates to browser clients.

## Persistence Model

- Source-of-truth event history for supplies: JetStream stream `SUPPLIES`
- Derived account updates: JetStream stream `ACCOUNTS`
- Latest account snapshot per item: JetStream KV `ACCOUNT_STATE`
- Durable consumer cursor: JetStream consumer state (`ACCOUNT_PROJECTOR`)

## Runtime Components

- `npm run dev`: Next.js web app (form, tables, SSE)
- `npm run projector`: dedicated account projection process
- `docker compose up -d`: NATS server with JetStream enabled

## Why This Design

- Better scalability: ingestion and processing can scale independently
- Better reliability: durable stream + durable consumer offset
- Better maintainability: business projection logic isolated in one process
- Better extensibility: additional processors can subscribe to the same supply events
