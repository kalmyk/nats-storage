import { randomUUID } from "node:crypto";
import { publishSupplyEvent } from "@/lib/nats";
import type { SupplyEvent, SupplyPayload } from "@/lib/types";

function toSupplyPayload(payload: unknown): SupplyPayload {
  const source = (payload ?? {}) as Record<string, unknown>;
  return {
    supplierName: String(source.supplierName || "").trim(),
    itemName: String(source.itemName || "").trim(),
    quantity: Number(source.quantity),
    amount: Number(source.amount)
  };
}

export async function POST(request: Request): Promise<Response> {
  try {
    const payload = toSupplyPayload(await request.json());

    if (!payload.supplierName || !payload.itemName) {
      return Response.json(
        { error: "supplierName and itemName are required" },
        { status: 400 }
      );
    }

    if (!Number.isFinite(payload.quantity) || payload.quantity <= 0) {
      return Response.json(
        { error: "quantity must be a positive number" },
        { status: 400 }
      );
    }

    if (!Number.isFinite(payload.amount) || payload.amount < 0) {
      return Response.json(
        { error: "amount must be a non-negative number" },
        { status: 400 }
      );
    }

    const event: SupplyEvent = {
      id: randomUUID(),
      supplierName: payload.supplierName,
      itemName: payload.itemName,
      quantity: payload.quantity,
      amount: payload.amount,
      createdAt: new Date().toISOString()
    };

    await publishSupplyEvent(event);
    return Response.json({ ok: true, event });
  } catch (error) {
    console.error(error);
    return Response.json({ error: "Internal server error" }, { status: 500 });
  }
}
