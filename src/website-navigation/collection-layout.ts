import {normalizeFont} from "./font-library";
export const collectionRatios = ["1:1", "4:5", "3:4", "8:10", "16:9"] as const;

export const defaultCollectionLayout = {
  actionFont: "sans" as string,
  actionSize: 11,
  quickTitleSize: 18,
  cardFont: "serif" as string,
  cardTitleSize: 17,
  cardMobileTitleSize: 13,
  cardPriceSize: 14,
  cardAction: "icon" as "icon" | "text" | "off",
  quickAction: "icon" as "icon" | "text" | "off",
  showSwatches: true,
  showWishlist: true,
  showFilters: true,
  desktopColumns: 3,
  mobileColumns: 2,
  ratio: "4:5" as (typeof collectionRatios)[number],
  fit: "cover" as "cover" | "contain",
  mediaType: "image" as "image" | "video",
  mediaUrl: "",
  posterUrl: "",
  desktopHeight: 420,
  mobileHeight: 280,
  shade: 35,
  autoPlay: true,
  loop: true,
};

export type CollectionLayout = typeof defaultCollectionLayout;

export function collectionSlugFromLink(link: string) {
  return link.trim().match(/^\/collections\/([a-z0-9]+(?:-[a-z0-9]+)*)(?:\/?(?:[?#].*)?)$/i)?.[1].toLowerCase();
}

function mediaUrl(value: unknown) {
  if (typeof value !== "string" || value.length > 2048) return "";
  const url = value.trim();
  if (/^\/(?![\/\\])[^\\\s]*$/.test(url)) return url;
  try {
    const parsed = new URL(url);
    return ["https:", "http:"].includes(parsed.protocol) && !parsed.username && !parsed.password
      ? parsed.href : "";
  } catch {
    return "";
  }
}

export function normalizeCollectionLayout(value: unknown): CollectionLayout {
  const layout = (value && typeof value === "object" ? value : {}) as Record<string, unknown>;
  function number(key: keyof CollectionLayout, min: number, max: number, fallback: number) {
    const raw = layout[key];
    if (typeof raw !== "number" || !Number.isFinite(raw)) return fallback;
    return Math.max(min, Math.min(max, Math.round(raw)));
  }
  return {
    actionFont: normalizeFont(layout.actionFont,"sans"),
    actionSize: number("actionSize", 9, 16, 11),
    quickTitleSize: number("quickTitleSize", 14, 30, 18),
    cardFont: normalizeFont(layout.cardFont,"serif"),
    cardTitleSize: number("cardTitleSize", 10, 28, 17),
    cardMobileTitleSize: number("cardMobileTitleSize", 10, 22, 13),
    cardPriceSize: number("cardPriceSize", 10, 22, 14),
    cardAction: layout.cardAction === "off" || layout.cardAction === "text" ? layout.cardAction : "icon",
    quickAction: layout.quickAction === "off" || layout.quickAction === "text" ? layout.quickAction : "icon",
    showSwatches: layout.showSwatches !== false,
    showWishlist: layout.showWishlist !== false,
    showFilters: layout.showFilters !== false,
    desktopColumns: number("desktopColumns", 2, 6, 3),
    mobileColumns: number("mobileColumns", 1, 3, 2),
    ratio: collectionRatios.find(ratio => ratio === layout.ratio) ?? "4:5",
    fit: layout.fit === "contain" ? "contain" : "cover",
    mediaType: layout.mediaType === "video" ? "video" : "image",
    mediaUrl: mediaUrl(layout.mediaUrl),
    posterUrl: mediaUrl(layout.posterUrl),
    desktopHeight: number("desktopHeight", 180, 850, 420),
    mobileHeight: number("mobileHeight", 140, 700, 280),
    shade: number("shade", 0, 85, 35),
    autoPlay: layout.autoPlay !== false,
    loop: layout.loop !== false,
  };
}

export function normalizeCollectionLayouts(value: unknown) {
  return Object.fromEntries(Object.entries(value && typeof value === "object" && !Array.isArray(value) ? value : {})
    .filter(([slug]) => slug.length <= 160 && Boolean(collectionSlugFromLink(`/collections/${slug}`) === slug))
    .map(([slug, layout]) => [slug, normalizeCollectionLayout(layout)]));
}
