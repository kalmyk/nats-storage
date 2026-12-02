import type {
  AccountUpdatedEvent,
  ItemAccount,
  SupplyEvent,
  SupplyRecord
} from "@/lib/types";

interface StoreState {
  supplies: SupplyRecord[];
  itemAccounts: Record<string, ItemAccount>;
}

const state: StoreState = {
  supplies: [],
  itemAccounts: {}
};

const itemAccountListeners = new Set<(items: ItemAccount[]) => void>();
const supplyListeners = new Set<(supplies: SupplyRecord[]) => void>();

export function applySupplyEvent(event: SupplyEvent): void {
  const quantity = Number(event.quantity);
  const amount = Number(event.amount);

  if (!Number.isFinite(quantity) || !Number.isFinite(amount)) {
    throw new Error("Invalid quantity or amount");
  }

  state.supplies.push({
    id: event.id,
    supplierName: event.supplierName,
    itemName: event.itemName,
    quantity,
    amount,
    createdAt: event.createdAt
  });
  notifySuppliesListeners();
}

export function applyAccountUpdatedEvent(event: AccountUpdatedEvent): void {
  state.itemAccounts[event.itemName] = {
    itemName: event.itemName,
    count: Number(event.count),
    amount: Number(event.amount)
  };
  notifyItemAccountListeners();
}

export function getItemAccounts(): ItemAccount[] {
  return Object.values(state.itemAccounts).sort((a, b) =>
    a.itemName.localeCompare(b.itemName)
  );
}

export function getSupplies(): SupplyRecord[] {
  return [...state.supplies];
}

export function resetSupplies(): void {
  state.supplies = [];
  notifySuppliesListeners();
}

export function resetItemAccounts(): void {
  state.itemAccounts = {};
  notifyItemAccountListeners();
}

function notifyItemAccountListeners(): void {
  const payload = getItemAccounts();
  for (const listener of itemAccountListeners) {
    listener(payload);
  }
}

export function subscribeItemAccounts(listener: (items: ItemAccount[]) => void): () => void {
  itemAccountListeners.add(listener);
  return () => {
    itemAccountListeners.delete(listener);
  };
}

function notifySuppliesListeners(): void {
  const payload = getSupplies();
  for (const listener of supplyListeners) {
    listener(payload);
  }
}

export function subscribeSupplies(listener: (supplies: SupplyRecord[]) => void): () => void {
  supplyListeners.add(listener);
  return () => {
    supplyListeners.delete(listener);
  };
}
