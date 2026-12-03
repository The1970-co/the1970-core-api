// A launch date is editorial metadata; it never controls publication or scheduling.
export const COLLECTION_ORDER_MODES = ["TIMELINE", "IN_STOCK_FIRST", "STOCK_DESC", "LEGACY"] as const;
export type CollectionOrderMode = typeof COLLECTION_ORDER_MODES[number];
export function collectionOrderMode(value: unknown): CollectionOrderMode {
  return COLLECTION_ORDER_MODES.find(mode => mode === value) ?? "TIMELINE";
}
export type TimelineProduct = {
  id: string;
  launchAt?: string | null;
  publishedAt?: string | null;
  sortOrder?: number;
  variants?: Array<{stock?: number}>;
};
export function launchDateInput(iso?: string | null): string {
  if (!iso) return "";
  const time = Date.parse(iso);
  return Number.isFinite(time) ? new Date(time + 7 * 3600000).toISOString().slice(0,10) : "";
}
// Date-only input interpreted as midnight Vietnam time. Reject rolled-over dates.
export function parseLaunchDate(value: unknown): Date | null {
  if (value === null || value === "") return null;
  if (typeof value !== "string" || !/^\d{4}-\d{2}-\d{2}$/.test(value) || value.slice(0,4) < "1900") throw new Error("Ngày ra mắt không hợp lệ.");
  const date = new Date(`${value}T00:00:00+07:00`);
  if (!Number.isFinite(date.getTime()) || launchDateInput(date.toISOString()) !== value) throw new Error("Ngày ra mắt không hợp lệ.");
  return date;
}
function dateValue(value?: string | null): number {
  const time = value ? Date.parse(value) : NaN;
  return Number.isFinite(time) ? time : 0;
}
export function availableStock(product: TimelineProduct): number {
  return (product.variants || []).reduce((sum, v) => {
    const qty = Number(v.stock || 0);
    return sum + (Number.isFinite(qty) ? Math.max(0,qty) : 0);
  }, 0);
}
export function effectiveLaunchAt(product: TimelineProduct): string | null {
  return product.launchAt || product.publishedAt || null;
}
export function sortCollectionProducts<T extends TimelineProduct>(items: readonly T[], mode: CollectionOrderMode = "TIMELINE"): T[] {
  return [...items].sort((a,b) => {
    if (mode === "IN_STOCK_FIRST") {
      const diff = Number(availableStock(b) > 0) - Number(availableStock(a) > 0);
      if (diff) return diff;
    }
    if (mode === "STOCK_DESC") {
      const diff = availableStock(b) - availableStock(a);
      if (diff) return diff;
    }
    if (mode === "LEGACY") {
      const diff = Number(a.sortOrder || 0) - Number(b.sortOrder || 0);
      if (diff) return diff;
    } else {
      const diff = dateValue(effectiveLaunchAt(b)) - dateValue(effectiveLaunchAt(a));
      if (diff) return diff;
    }
    return dateValue(b.publishedAt) - dateValue(a.publishedAt) || a.id.localeCompare(b.id);
  });
}
