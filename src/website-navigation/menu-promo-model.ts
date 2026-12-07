import {fontOptions,fontFamily,normalizeFont} from "./font-library";
// Shared JSON contract for menu promos. Legacy records remain valid.
export type PromoFont = string;
export type PromoText = { font: PromoFont; size: number; mobileSize: number; color: string; hoverColor: string; weight: number; spacing: number; underline: boolean; hover: "none" | "underline" | "fade" | "lift" | "color" };
export type PromoFields = {
  mediaType: "image" | "gif" | "video"; videoUrl: string; positionX: number; positionY: number; fit: "cover" | "contain";
  ratio: "3/4" | "4/5" | "1/1" | "4/3" | "16/9"; effect: "none" | "zoom" | "fade" | "lift";
  placement: "below" | "top" | "center" | "bottom"; align: "left" | "center" | "right"; overlay: number;
  bodyVi: string; bodyEn: string; ctaVi: string; ctaEn: string; titleLink: string; bodyLink: string; ctaLink: string;
  titleStyle: PromoText; bodyStyle: PromoText; ctaStyle: PromoText;
  autoplay: boolean; loop: boolean; soundDefault: boolean; soundControl: boolean; pauseControl: boolean; volume: number;
};
export const promoFonts: Record<PromoFont,string> = { INHERIT: "inherit", SANS: "Arial, Helvetica, sans-serif", SERIF: "Georgia, serif", GEORGIA: "Georgia, serif", TIMES: '"Times New Roman", serif', MONO: '"Courier New", monospace', ...Object.fromEntries(fontOptions.map(([id])=>[id,fontFamily(id)])) };
const string = (v: unknown) => typeof v === "string" ? v.trim() : "";
const num = (v: unknown, lo: number, hi: number, def: number) => typeof v === "number" && Number.isFinite(v) ? Math.min(hi, Math.max(lo, v)) : def;
const pick = <T extends string>(v: unknown, options: readonly T[], def: T): T => options.includes(v as T) ? v as T : def;
const color = (v: unknown, def: string) => /^#[0-9a-f]{6}$/i.test(string(v)) ? string(v) : def;
// Only relative paths and HTTP(S) destinations; never executable URLs.
export function promoLink(v: unknown): string { const s = string(v); if (/[\s\\]/.test(s)) return ""; return (/^\/(?!\/)/.test(s) && !s.includes("\\")) || /^https?:\/\//i.test(s) ? s : ""; }
export function promoMedia(v: unknown): string { return promoLink(v); }
function textStyle(raw: any, size: number, ink: string, weight: number): PromoText {
  const s = raw || {};
  return { font: normalizeFont(s.font,"INHERIT"), size: num(s.size,8,72,size), mobileSize: num(s.mobileSize,8,48,Math.min(size,16)), color: color(s.color,ink), hoverColor: color(s.hoverColor,ink), weight: num(s.weight,100,900,weight), spacing: num(s.spacing,-2,10,0), underline: s.underline === true, hover: pick(s.hover,["none","underline","fade","lift","color"],"none") };
}
export function normalizePromoFields(raw: any): PromoFields {
  const p = raw || {}; const placement = pick(p.placement,["below","top","center","bottom"],"below"); const ink = placement === "below" ? "#1f252c" : "#ffffff";
  return { mediaType: pick(p.mediaType,["image","gif","video"],"image"), videoUrl: promoMedia(p.videoUrl), positionX: num(p.positionX,0,100,50), positionY: num(p.positionY,0,100,50), fit: pick(p.fit,["cover","contain"],"cover"), ratio: pick(p.ratio,["3/4","4/5","1/1","4/3","16/9"],"4/3"), effect: pick(p.effect,["none","zoom","fade","lift"],"zoom"), placement, align: pick(p.align,["left","center","right"],"center"), overlay: num(p.overlay,0,80,25), bodyVi: string(p.bodyVi), bodyEn: string(p.bodyEn), ctaVi: string(p.ctaVi), ctaEn: string(p.ctaEn), titleLink: promoLink(p.titleLink), bodyLink: promoLink(p.bodyLink), ctaLink: promoLink(p.ctaLink), titleStyle: textStyle(p.titleStyle, p.placement && placement !== "below" ? 24 : 12,ink,600), bodyStyle: textStyle(p.bodyStyle,13,ink,400), ctaStyle: textStyle(p.ctaStyle,12,ink,500), autoplay: p.autoplay !== false, loop: p.loop !== false, soundDefault: p.soundDefault === true, soundControl: p.soundControl !== false, pauseControl: p.pauseControl !== false, volume: num(p.volume,0,100,100) };
}
