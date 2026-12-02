import { ensureAppSubscribers } from "@/lib/nats";
import {
  getItemAccounts,
  getSupplies,
  subscribeItemAccounts,
  subscribeSupplies
} from "@/lib/store";
import type {
  ItemAccount,
  ItemAccountsSsePayload,
  SuppliesSsePayload
} from "@/lib/types";

function encodeSse(eventName: string, data: ItemAccountsSsePayload): string {
  return `event: ${eventName}\ndata: ${JSON.stringify(data)}\n\n`;
}

function encodeSuppliesSse(data: SuppliesSsePayload): string {
  return `event: supplies\ndata: ${JSON.stringify(data)}\n\n`;
}

export async function GET(request: Request): Promise<Response> {
  try {
    await ensureAppSubscribers();
    const encoder = new TextEncoder();

    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        const send = (items: ItemAccount[]) => {
          controller.enqueue(encoder.encode(encodeSse("item-accounts", { items })));
          controller.enqueue(
            encoder.encode(encodeSuppliesSse({ supplies: getSupplies() }))
          );
        };

        send(getItemAccounts());

        const unsubscribe = subscribeItemAccounts((items: ItemAccount[]) => {
          send(items);
        });
        const unsubscribeSupplies = subscribeSupplies(() => {
          controller.enqueue(
            encoder.encode(encodeSuppliesSse({ supplies: getSupplies() }))
          );
        });

        const ping = setInterval(() => {
          controller.enqueue(encoder.encode(`: ping ${Date.now()}\n\n`));
        }, 25000);

        request.signal.addEventListener("abort", () => {
          clearInterval(ping);
          unsubscribe();
          unsubscribeSupplies();
          controller.close();
        });
      }
    });

    return new Response(stream, {
      headers: {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache, no-transform",
        Connection: "keep-alive"
      }
    });
  } catch (error) {
    console.error(error);
    return Response.json({ error: "Internal server error" }, { status: 500 });
  }
}
