export interface SupplyPayload {
  supplierName: string;
  itemName: string;
  quantity: number;
  amount: number;
}

export interface SupplyEvent extends SupplyPayload {
  id: string;
  createdAt: string;
}

export interface SupplyRecord extends SupplyEvent {}

export interface ItemAccount {
  itemName: string;
  count: number;
  amount: number;
}

export interface AccountUpdatedEvent extends ItemAccount {
  sourceSupplyId: string;
  updatedAt: string;
}

export interface ItemAccountsSsePayload {
  items: ItemAccount[];
}

export interface SuppliesSsePayload {
  supplies: SupplyRecord[];
}
