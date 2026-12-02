"use client";

import { useEffect, useState, type ChangeEvent, type FormEvent } from "react";
import type {
  ItemAccount,
  ItemAccountsSsePayload,
  SuppliesSsePayload,
  SupplyRecord
} from "@/lib/types";

interface SupplyFormState {
  supplierName: string;
  itemName: string;
  quantity: string;
  amount: string;
}

const initialForm: SupplyFormState = {
  supplierName: "",
  itemName: "",
  quantity: "",
  amount: ""
};

export default function HomePage() {
  const [form, setForm] = useState<SupplyFormState>(initialForm);
  const [items, setItems] = useState<ItemAccount[]>([]);
  const [supplies, setSupplies] = useState<SupplyRecord[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    let isClosed = false;
    const eventSource = new EventSource("/api/item-accounts/events");

    eventSource.addEventListener("item-accounts", (event: MessageEvent<string>) => {
      try {
        const payload = JSON.parse(event.data) as ItemAccountsSsePayload;
        setItems(payload.items || []);
        setError("");
      } catch {
        setError("Invalid SSE payload");
      }
    });

    eventSource.addEventListener("supplies", (event: MessageEvent<string>) => {
      try {
        const payload = JSON.parse(event.data) as SuppliesSsePayload;
        setSupplies(payload.supplies || []);
        setError("");
      } catch {
        setError("Invalid SSE payload");
      }
    });

    eventSource.onerror = () => {
      if (!isClosed) {
        setError("SSE disconnected, reconnecting...");
      }
    };

    return () => {
      isClosed = true;
      eventSource.close();
    };
  }, []);

  function onChange(event: ChangeEvent<HTMLInputElement>) {
    const { name, value } = event.target;
    setForm((prev) => ({ ...prev, [name]: value }));
  }

  async function onSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setLoading(true);
    setError("");

    try {
      const response = await fetch("/api/supplies", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          supplierName: form.supplierName,
          itemName: form.itemName,
          quantity: Number(form.quantity),
          amount: Number(form.amount)
        })
      });

      const data = (await response.json()) as { error?: string };
      if (!response.ok) {
        throw new Error(data.error || "Failed to create supply");
      }

      setForm(initialForm);
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : "Unexpected error");
    } finally {
      setLoading(false);
    }
  }

  return (
    <main className="container">
      <h1>Small Shop Supply Tracker</h1>

      <section className="card">
        <h2>Create Supply</h2>
        <form onSubmit={onSubmit} className="formGrid">
          <label>
            Supplier Name
            <input
              name="supplierName"
              value={form.supplierName}
              onChange={onChange}
              required
            />
          </label>

          <label>
            Item Name
            <input name="itemName" value={form.itemName} onChange={onChange} required />
          </label>

          <label>
            Quantity
            <input
              type="number"
              min="0.01"
              step="0.01"
              name="quantity"
              value={form.quantity}
              onChange={onChange}
              required
            />
          </label>

          <label>
            Amount
            <input
              type="number"
              min="0"
              step="0.01"
              name="amount"
              value={form.amount}
              onChange={onChange}
              required
            />
          </label>

          <button type="submit" disabled={loading}>
            {loading ? "Saving..." : "Add Supply"}
          </button>
        </form>
      </section>

      <section className="card">
        <h2>Item-Account Table</h2>
        {error ? <p className="error">{error}</p> : null}
        <table>
          <thead>
            <tr>
              <th>Item</th>
              <th>Count</th>
              <th>Total Amount</th>
            </tr>
          </thead>
          <tbody>
            {items.length === 0 ? (
              <tr>
                <td colSpan={3}>No supply data yet</td>
              </tr>
            ) : (
              items.map((item) => (
                <tr key={item.itemName}>
                  <td>{item.itemName}</td>
                  <td>{item.count}</td>
                  <td>{item.amount.toFixed(2)}</td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </section>

      <section className="card">
        <h2>Supplies List</h2>
        <table>
          <thead>
            <tr>
              <th>Created At</th>
              <th>Supplier</th>
              <th>Item</th>
              <th>Quantity</th>
              <th>Amount</th>
            </tr>
          </thead>
          <tbody>
            {supplies.length === 0 ? (
              <tr>
                <td colSpan={5}>No supplies yet</td>
              </tr>
            ) : (
              [...supplies].reverse().map((supply) => (
                <tr key={supply.id}>
                  <td>{new Date(supply.createdAt).toLocaleString()}</td>
                  <td>{supply.supplierName}</td>
                  <td>{supply.itemName}</td>
                  <td>{supply.quantity}</td>
                  <td>{supply.amount.toFixed(2)}</td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </section>
    </main>
  );
}
