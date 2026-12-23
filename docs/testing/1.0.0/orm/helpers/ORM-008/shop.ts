import { bool, bytes, date, decimal, float, int, list, model, record, text, timestamp } from "nabedra"

export const orders = model("orders", {
  id: text(),
  customer_id: text(),
  country: text(),
  price: decimal(12, 2),
  quantity: int(),
  day: date(),
  paid_at: timestamp().optional(),
  note: text().optional(),
  express: bool(),
  weight: float(),
  tags: list(text()),
  address: record({ city: text(), zip: text().optional() }).optional(),
}, { key: "id" })

export const customers = model("customers", {
  id: text(),
  name: text(),
  country: text(),
  joined: date(),
  vip: bool(),
  score: float().optional(),
}, { key: "id" })

export const products = model("products", {
  sku: int(),
  title: text(),
  price: decimal(),
  stock: int(),
}, { key: "sku" })

export const events = model("events", {
  id: int(),
  user_id: text(),
  kind: text(),
  at: timestamp(),
  payload: bytes(),
  ms: int(),
}, { key: "id" })
