# Small Shop (Next.js + NATS)

This app has:
- `supplies` entity: `supplierName`, `itemName`, `quantity`, `amount`
- `item-account` table: grouped by item, with total `count` and `amount`
- item-account updates are event-driven by a dedicated projector process

## Run

1. Start NATS server:
```bash
docker compose up -d
```

2. Install dependencies:
```bash
npm install
```

3. Start dedicated account projector process:
```bash
npm run projector
```

4. Start Next.js app:
```bash
npm run dev
```

5. Open:
- http://localhost:3000

## Notes

- Next.js API route `POST /api/supplies` publishes supply events to NATS JetStream stream `SUPPLIES`.
- `projector/account-projector.ts` is a dedicated process that consumes `SUPPLIES` and publishes account snapshots to stream `ACCOUNTS` (`accounts.updated.<item>` subjects).
- The projector keeps last account state in JetStream KV bucket `ACCOUNT_STATE`.
- Next.js server subscribers only materialize UI views from `SUPPLIES` and `ACCOUNTS`.
- UI uses SSE endpoint `GET /api/item-accounts/events` for live item-account updates.
- In-memory views are rebuilt from JetStream after server restart.

## Environment

Optional:
- `NATS_URL` (default: `nats://127.0.0.1:4222`)
