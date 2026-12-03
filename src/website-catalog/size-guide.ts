// Shared size-guide contract. Measurements are stored in centimetres.
export type MeasurementKind = "FLAT" | "CIRCUMFERENCE" | "LENGTH";
export type SizeMeasurement = { label: string; kind: MeasurementKind; base: number | null; step: number | null };
export type SizeGuide = { sizes: string[]; baseSize: string; measurements: SizeMeasurement[]; note: string };
export const DETAIL_TEXT_KEYS = ["material", "care", "origin", "fit", "specifications", "shipping"] as const;
export type DetailTextKey = typeof DETAIL_TEXT_KEYS[number];
export type ProductDetailInfo = Partial<Record<DetailTextKey, string>> & { sizeGuide?: SizeGuide | null };
export type SizeTemplate = { id: string; name: string; guide: SizeGuide };

export function newSizeGuide(sizes: string[] = ["S", "M", "L", "XL", "XXL"]): SizeGuide {
  const labels = [...new Set(sizes.map(s=>s.trim()).filter(Boolean))];
  // Sort familiar garment sizes only; otherwise preserve the operator's order.
  const standard = ["XXXS","XXS","XS","S","M","L","XL","XXL","XXXL","4XL","5XL","6XL"];
  if (labels.length && labels.every(s=>standard.includes(s.toUpperCase()))) labels.sort((a,b)=>standard.indexOf(a.toUpperCase())-standard.indexOf(b.toUpperCase()));
  else if (labels.length && labels.every(s=>/^\d+(?:\.\d+)?$/.test(s))) labels.sort((a,b)=>Number(a)-Number(b));
  if (!labels.length) labels.push("S","M","L","XL","XXL");
  return { sizes: labels, baseSize: labels.includes("M") ? "M" : labels[Math.floor(labels.length / 2)], note: "", measurements: [
    { label: "Rộng ngực", kind: "FLAT", base: null, step: null },
    { label: "Rộng eo", kind: "FLAT", base: null, step: null },
    { label: "Rộng gấu", kind: "FLAT", base: null, step: null },
    { label: "Dài áo", kind: "LENGTH", base: null, step: null },
    { label: "Dài tay", kind: "LENGTH", base: null, step: null },
  ] };
}
export function sizeValue(guide: SizeGuide, size: string, m: SizeMeasurement): number | null {
  const i = guide.sizes.indexOf(size), b = guide.sizes.indexOf(guide.baseSize);
  if (i < 0 || b < 0 || m.base === null || m.step === null || !Number.isFinite(m.base) || !Number.isFinite(m.step)) return null;
  return Math.round((m.base + (i-b)*m.step)*100)/100;
}
const record = (v: unknown): Record<string, unknown> | null => v !== null && typeof v === "object" && !Array.isArray(v) ? v as Record<string, unknown> : null;
const text = (v: unknown, max: number) => typeof v === "string" ? v.trim().slice(0,max) : "";
export function sizeGuideError(value: unknown): string | null {
  const g = record(value);
  if (!g || !Array.isArray(g.sizes) || !g.sizes.length || g.sizes.length > 20) return "Bảng size cần từ 1 đến 20 size.";
  const sizes = g.sizes;
  if (sizes.some(s => typeof s !== "string" || !s.trim() || s !== s.trim() || s.length > 32) || new Set(sizes.map(s=>String(s).toLowerCase())).size !== sizes.length) return "Tên size không hợp lệ hoặc bị trùng.";
  if (typeof g.baseSize !== "string" || !sizes.includes(g.baseSize)) return "Chọn size chuẩn có trong bảng.";
  if (!Array.isArray(g.measurements) || !g.measurements.length || g.measurements.length > 24) return "Bảng cần từ 1 đến 24 vị trí đo.";
  const seen = new Set<string>();
  for (const value of g.measurements) {
    const m = record(value);
    if (!m || typeof m.label !== "string" || !m.label.trim() || m.label.length > 100 || seen.has(m.label.trim().toLowerCase())) return "Tên vị trí đo trống hoặc bị trùng.";
    seen.add(m.label.trim().toLowerCase());
    if (m.kind !== "FLAT" && m.kind !== "CIRCUMFERENCE" && m.kind !== "LENGTH") return "Chọn cách đo hợp lệ.";
    if (typeof m.base !== "number" || !Number.isFinite(m.base) || m.base <= 0 || m.base > 500 || typeof m.step !== "number" || !Number.isFinite(m.step) || Math.abs(m.step)>100) return `Nhập số đo và bước nhảy hợp lệ cho ${m.label}.`;
    const baseIndex = sizes.indexOf(g.baseSize);
    if (sizes.some((_, i) => {const n = Number(m.base)+(i-baseIndex)*Number(m.step);return n<=0 || n>500;})) return `Bước nhảy của ${m.label} tạo số đo ngoài khoảng 0–500 cm.`;
  }
  if (typeof g.note !== "string" || g.note.length>3000) return "Ghi chú không hợp lệ.";
  return null;
}
export function cleanSizeGuide(value: unknown): SizeGuide {
  const error = sizeGuideError(value); if(error) throw new Error(error);
  const g = value as SizeGuide;
  return { sizes: [...g.sizes], baseSize: g.baseSize, note: g.note.trim(), measurements: g.measurements.map(m=>({label:m.label.trim(),kind:m.kind,base:m.base,step:m.step})) };
}
export function cleanProductDetailInfo(value: unknown): ProductDetailInfo {
  const obj = record(value); if(!obj) throw new Error("Thông tin sản phẩm không hợp lệ.");
  const result: ProductDetailInfo = {};
  for(const key of DETAIL_TEXT_KEYS) if(Object.prototype.hasOwnProperty.call(obj,key)) {
    if(typeof obj[key] !== "string" || String(obj[key]).length>20000) throw new Error("Nội dung chi tiết không hợp lệ hoặc quá dài.");
    result[key] = text(obj[key],20000);
  }
  if(Object.prototype.hasOwnProperty.call(obj,"sizeGuide")) result.sizeGuide = obj.sizeGuide===null?null:cleanSizeGuide(obj.sizeGuide);
  return result;
}
// Ignore corrupt/legacy values on the storefront rather than rendering made-up sizes.
export function readProductDetailInfo(value: unknown): ProductDetailInfo {
  try { return cleanProductDetailInfo(value); } catch { return {}; }
}
export function displayMeasurement(value: number | null, unit: "CM" | "IN" = "CM"): string {
  if(value===null) return "—";
  const n=unit==="IN"?Math.round(value/2.54*100)/100:value;
  return String(n);
}
