import { ensureAppSubscribers } from "@/lib/nats";
import { getItemAccounts } from "@/lib/store";

export async function GET(): Promise<Response> {
  try {
    await ensureAppSubscribers();
    return Response.json({ items: getItemAccounts() });
  } catch (error) {
    console.error(error);
    return Response.json({ error: "Internal server error" }, { status: 500 });
  }
}
