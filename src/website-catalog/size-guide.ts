// Shared size-guide contract. Measurements are stored in centimetres.
export type MeasurementKind = "FLAT" | "CIRCUMFERENCE" | "LENGTH";
export type SizeMeasurement = { label: string; kind: MeasurementKind; base: number | null; step: number | null };
export type SizeGuide = { sizes: string[]; baseSize: string; measurements: SizeMeasurement[]; note: string };
export const DETAIL_TEXT_KEYS = ["introduction", "introductionTitle", "material", "care", "origin", "fit", "specifications", "shipping"] as const;
export type DetailTextKey = typeof DETAIL_TEXT_KEYS[number];
export type ProductDetailInfo = Partial<Record<DetailTextKey, string>> & { sizeGuide?: SizeGuide | null; sectionTitles?: Partial<Record<DetailSection, Partial<Record<DetailLanguage,string>>>>; showIntroductionTitle?: boolean; materialMarker?: "NONE" | "DOT" | "DASH" | "CHECK"; styleWithSlugs?: string[]; copyStyles?: Partial<Record<DetailSection, DetailCopyStyle>>; presetCopyStyles?: Partial<Record<DetailPreset, Partial<Record<DetailSection, DetailCopyStyle>>>> };
export const DETAIL_PRESETS = ["ZARA","CLASSIC","REVIVE","RL","COMPACT"] as const;
export type DetailPreset = typeof DETAIL_PRESETS[number];
export function introductionFromLegacy(description?: string|null,shortDescription?: string|null) {
  return [description,shortDescription].map(value=>value?.replace(/<[^>]*>/g," ").trim()).find(Boolean)??"";
}
export const DETAIL_SECTIONS = ["introduction","material","specifications","shipping"] as const;
export type DetailSection = typeof DETAIL_SECTIONS[number];
export type DetailLanguage = "vi" | "en";
export const DETAIL_TITLES: Record<DetailSection,Record<DetailLanguage,string>> = {
  introduction: {vi:"Giới thiệu sản phẩm",en:"Introduction"},
  material: {vi:"Chất liệu",en:"Material"},
  specifications: {vi:"Chi tiết sản phẩm",en:"Product Details"},
  shipping: {vi:"Giao hàng & đổi trả",en:"Shipping & Returns"},
};
export function detailSectionTitle(info: ProductDetailInfo | undefined, section: DetailSection, language: DetailLanguage) {
  return info?.sectionTitles?.[section]?.[language]?.trim()
    || (language==="vi" && section==="introduction" ? info?.introductionTitle?.trim() : "")
    || DETAIL_TITLES[section][language];
}
export function cleanDetailStyles(value: unknown): Partial<Record<DetailSection,DetailCopyStyle>> {
  const styles=record(value);
  return styles ? Object.fromEntries(DETAIL_SECTIONS.filter(section=>record(styles[section])).map(section=>[section,cleanCopyStyle(styles[section])])) : {};
}

export const DETAIL_FONTS = {
  "Arial":"Arial, sans-serif",
  "Georgia":"Georgia, serif",
  "Times New Roman":'"Times New Roman", serif',
  "Palatino":'"Palatino Linotype", Palatino, Georgia, serif',
  "Tahoma":"Tahoma, sans-serif",
  "Verdana":"Verdana, sans-serif",
  "Trebuchet MS":'"Trebuchet MS", sans-serif',
  "System UI":"system-ui, sans-serif",
} as const;
export type DetailFont = keyof typeof DETAIL_FONTS;
export type DetailCopyStyle = { font?: DetailFont; titleFont?: DetailFont; size?: number; titleSize?: number };
export function cleanCopyStyle(value: unknown): DetailCopyStyle {
  const source=record(value);
  const result: DetailCopyStyle = {};
  if (!source) return result;
  for (const key of ["font","titleFont"] as const) {
    const font=source[key];
    if(typeof font==="string" && Object.prototype.hasOwnProperty.call(DETAIL_FONTS,font)) result[key]=font as DetailFont;
  }
  for (const key of ["size","titleSize"] as const) {
    const size=source[key];
    if(typeof size==="number" && Number.isFinite(size)) result[key]=Math.max(10,Math.min(28,Math.round(size)));
  }
  return result;
}
export function detailCopyStyle(style?: DetailCopyStyle) {
  return {
    "--pdp-copy-font": DETAIL_FONTS[style?.font??"Arial"],
    "--pdp-copy-title-font": DETAIL_FONTS[style?.titleFont??"Arial"],
    "--pdp-copy-size": `${style?.size??13}px`,
    "--pdp-copy-title-size": `${style?.titleSize??11}px`,
  };
}
export function detailLines(value: string) {
  return value.split(/\r?\n/).map(line=>line.trim().replace(/^(?:[•✓–—*]\s*|-\s+)/,"")).filter(Boolean);
}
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
  const titles=record(obj.sectionTitles);
  if(titles)result.sectionTitles=Object.fromEntries(DETAIL_SECTIONS.flatMap(section=>{
    const entry=record(titles[section]);
    if(!entry)return [];
    const vi=text(entry.vi,120);
    const en=text(entry.en,120);
    return [[section,{...(vi?{vi}:{}),...(en?{en}:{})}]];
  }));
  const styles=record(obj.copyStyles);
  if(styles)result.copyStyles=Object.fromEntries(DETAIL_SECTIONS.filter(section=>styles[section]).map(section=>[section,cleanCopyStyle(styles[section])]));
  const presetStyles=record(obj.presetCopyStyles);
  if(presetStyles)result.presetCopyStyles=Object.fromEntries(DETAIL_PRESETS.flatMap(preset=>{
    const entry=record(presetStyles[preset]);
    return entry?[[preset,Object.fromEntries(DETAIL_SECTIONS.filter(section=>entry[section]).map(section=>[section,cleanCopyStyle(entry[section])]))]]:[];
  }));
  if (typeof obj.showIntroductionTitle === "boolean") result.showIntroductionTitle = obj.showIntroductionTitle;
  const marker = obj.materialMarker;
  if (marker === "NONE" || marker === "DOT" || marker === "DASH" || marker === "CHECK") result.materialMarker = marker;
  if (Array.isArray(obj.styleWithSlugs)) {
    const slugs = obj.styleWithSlugs.map((entry: unknown) => text(entry, 200)).filter(Boolean);
    result.styleWithSlugs = [...new Set(slugs)].slice(0, 9);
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
