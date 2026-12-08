import { normalizePromoFields, promoLink, promoMedia } from "./menu-promo-model";
import { normalizeCollectionLayouts } from "./collection-layout";
import { normalizeHeroPanel } from "./hero-panel";
import { Injectable, BadRequestException, ConflictException } from "@nestjs/common";
import type { Prisma } from "@prisma/client";
import { PrismaService } from "../prisma/prisma.service";

type AnyObject = Record<string, any>;

const DEFAULT_SETTINGS = {
  menuFontFamily: "SERIF",
  menuFontSize: 12,
  menuGap: 28,
  megaMenuHeightVh: 48,
  megaOverlayOpacity: 0.28,
  headerSticky: true,
  announcementEnabled: true,
  announcementTextVi: "THE 1970 — EST. 2015",
  announcementLink: "",
  siteBackgroundColor: "#F4EFE7",
  headerLogoUrl: "",
  headerLogoWidth: 118,
  headerLogoAlign: "LEFT",
  headerLayout: "INLINE",
  headerBrandHeight: 100,
  headerBrandTop: 0,
  headerBrandMobileTop: 0,
  headerMenuHeight: 48,
  headerRowGap: 8,
  headerMaxWidth: 1540,
  headerMobileHeight: 62,
};

const EMPTY_CONFIG = {
  version: 2,
  settings: DEFAULT_SETTINGS,
  items: [],
};

@Injectable()
export class WebsiteNavigationService {
  constructor(private readonly prisma: PrismaService) {}

  private market(value?: string) {
    return String(value || "VN").trim().toUpperCase() || "VN";
  }

  private text(value: unknown) {
    return String(value ?? "").trim();
  }

  private number(
    value: unknown,
    min: number,
    max: number,
    fallback: number,
  ) {
    const number = Number(value);
    if (!Number.isFinite(number)) return fallback;
    return Math.min(max, Math.max(min, number));
  }

  private normalizeConfig(raw: unknown) {
    const source =
      raw && typeof raw === "object"
        ? (raw as AnyObject)
        : EMPTY_CONFIG;

    const settingsSource =
      source.settings && typeof source.settings === "object"
        ? source.settings
        : {};

    const rawBackground = this.text(settingsSource.siteBackgroundColor);
    const settings = {
      heroPanel: normalizeHeroPanel(settingsSource.heroPanel),
      collectionLayouts: normalizeCollectionLayouts(settingsSource.collectionLayouts),
      siteBackgroundColor: /^#[0-9a-f]{6}$/i.test(rawBackground)
        ? rawBackground.toUpperCase()
        : DEFAULT_SETTINGS.siteBackgroundColor,
      menuFontFamily:
        settingsSource.menuFontFamily === "SANS" ? "SANS" : "SERIF",
      menuFontSize: this.number(
        settingsSource.menuFontSize,
        10,
        18,
        DEFAULT_SETTINGS.menuFontSize,
      ),
      menuGap: this.number(
        settingsSource.menuGap,
        12,
        60,
        DEFAULT_SETTINGS.menuGap,
      ),
      megaMenuHeightVh: this.number(
        settingsSource.megaMenuHeightVh,
        35,
        65,
        DEFAULT_SETTINGS.megaMenuHeightVh,
      ),
      megaOverlayOpacity: this.number(
        settingsSource.megaOverlayOpacity,
        0,
        0.7,
        DEFAULT_SETTINGS.megaOverlayOpacity,
      ),
      headerSticky:
        typeof settingsSource.headerSticky === "boolean"
          ? settingsSource.headerSticky
          : DEFAULT_SETTINGS.headerSticky,
      announcementEnabled:
        typeof settingsSource.announcementEnabled === "boolean"
          ? settingsSource.announcementEnabled
          : DEFAULT_SETTINGS.announcementEnabled,
      announcementTextVi:
        this.text(settingsSource.announcementTextVi) ||
        DEFAULT_SETTINGS.announcementTextVi,
      announcementLink: this.text(
        settingsSource.announcementLink,
      ),
      headerLayout: settingsSource.headerLayout === "STACKED" ? "STACKED" : "INLINE",
      headerBrandTop: this.number(settingsSource.headerBrandTop,0,150,0),
      headerBrandMobileTop: this.number(settingsSource.headerBrandMobileTop,0,100,0),
      headerBrandHeight: this.number(settingsSource.headerBrandHeight ?? DEFAULT_SETTINGS.headerBrandHeight, 64, 200, DEFAULT_SETTINGS.headerBrandHeight),
      headerMenuHeight: this.number(settingsSource.headerMenuHeight ?? DEFAULT_SETTINGS.headerMenuHeight, 32, 100, DEFAULT_SETTINGS.headerMenuHeight),
      headerRowGap: this.number(settingsSource.headerRowGap ?? DEFAULT_SETTINGS.headerRowGap, 0, 48, DEFAULT_SETTINGS.headerRowGap),
      headerMaxWidth: this.number(settingsSource.headerMaxWidth ?? DEFAULT_SETTINGS.headerMaxWidth, 900, 2400, DEFAULT_SETTINGS.headerMaxWidth),
      headerMobileHeight: this.number(settingsSource.headerMobileHeight ?? DEFAULT_SETTINGS.headerMobileHeight, 54, 100, DEFAULT_SETTINGS.headerMobileHeight),
      headerLogoUrl: this.text(settingsSource.headerLogoUrl),
      headerLogoWidth: this.number(
        settingsSource.headerLogoWidth,
        40,
        420,
        DEFAULT_SETTINGS.headerLogoWidth,
      ),
      headerLogoAlign:
        settingsSource.headerLogoAlign === "CENTER"
          ? "CENTER"
          : settingsSource.headerLogoAlign === "RIGHT"
            ? "RIGHT"
            : "LEFT",
    };

    const items = Array.isArray(source.items)
      ? source.items.map((item: AnyObject, itemIndex: number) => {
          const rawPromos = Array.isArray(item?.promos)
            ? item.promos
            : item?.promo
              ? [item.promo]
              : [];

          return {
            id: this.text(item?.id) || `menu-${itemIndex}`,
            enabled: item?.enabled !== false,
            type: item?.type === "MEGA" ? "MEGA" : "LINK",
            labelVi: this.text(item?.labelVi),
            labelEn: this.text(item?.labelEn),
            link: this.text(item?.link) || "/",
            columns: Array.isArray(item?.columns)
              ? item.columns.map(
                  (column: AnyObject, columnIndex: number) => ({
                    id:
                      this.text(column?.id) ||
                      `column-${itemIndex}-${columnIndex}`,
                    titleVi: this.text(column?.titleVi),
                    titleEn: this.text(column?.titleEn),
                    links: Array.isArray(column?.links)
                      ? column.links.map(
                          (
                            link: AnyObject,
                            linkIndex: number,
                          ) => ({
                            id:
                              this.text(link?.id) ||
                              `link-${itemIndex}-${columnIndex}-${linkIndex}`,
                            labelVi: this.text(link?.labelVi),
                            labelEn: this.text(link?.labelEn),
                            link:
                              this.text(link?.link) || "/",
                            enabled:
                              link?.enabled !== false,
                          }),
                        )
                      : [],
                  }),
                )
              : [],
            promos: rawPromos
              .map(
                (
                  promo: AnyObject,
                  promoIndex: number,
                ) => ({
                  id:
                    this.text(promo?.id) ||
                    `promo-${itemIndex}-${promoIndex}`,
                  enabled: promo?.enabled !== false,
                  ...normalizePromoFields(promo),
                  imageUrl: promoMedia(promo?.imageUrl),
                  titleVi: this.text(promo?.titleVi),
                  titleEn: this.text(promo?.titleEn),
                  link:
                    promoLink(promo?.link) ||
                    promoLink(item?.link) ||
                    "/",
                }),
              ),
          };
        })
      : [];

    return {
      version: Math.max(2, Number(source.version || 2)),
      settings,
      items,
    };
  }

  private json(value: unknown) {
    return this.normalizeConfig(value) as Prisma.InputJsonValue;
  }

  async saveScope(market:string|undefined,scope:string,config:unknown,publish=false){
    if(!["menu","collections","settings"].includes(scope))throw new BadRequestException("Phạm vi cấu hình không hợp lệ.");
    if(!config||typeof config!=="object"||Array.isArray(config))throw new BadRequestException("Cấu hình không hợp lệ.");
    const row=await this.getAdmin(market);
    const incoming=config as AnyObject;
    const merge=(raw:unknown)=>{
      const base=this.normalizeConfig(raw) as AnyObject;
      if(scope==="menu"){if(!Array.isArray(incoming.items))throw new BadRequestException("Danh sách menu không hợp lệ.");return {...base,items:incoming.items};}
      if(scope==="collections")return {...base,settings:{...base.settings,collectionLayouts:{...base.settings.collectionLayouts,...normalizeCollectionLayouts(incoming.settings?.collectionLayouts)}}};
      const {collectionLayouts:_,...settings}=incoming.settings||{};
      return {...base,settings:{...base.settings,...settings}};
    };
    const draft=this.json(merge(row.draftConfig));
    const live=publish?this.json(merge(row.publishedConfig||EMPTY_CONFIG)):undefined;
    const result=await this.prisma.websiteNavigation.updateMany({where:{market:row.market,updatedAt:row.updatedAt},data:{draftConfig:draft,...(live?{publishedConfig:live,publishedAt:new Date()}: {})}});
    if(!result.count)throw new ConflictException("Cấu hình vừa thay đổi. Tải lại trước khi lưu.");return this.getAdmin(row.market);
  }
  async getAdmin(market?: string) {
    const key = this.market(market);

    return this.prisma.websiteNavigation.upsert({
      where: { market: key },
      create: {
        market: key,
        draftConfig: this.json(EMPTY_CONFIG),
      },
      update: {},
    });
  }

  async saveDraft(market: string | undefined, config: unknown) {
    const key = this.market(market);
    const normalized = this.json(config);

    return this.prisma.websiteNavigation.upsert({
      where: { market: key },
      create: {
        market: key,
        draftConfig: normalized,
      },
      update: {
        draftConfig: normalized,
      },
    });
  }

  async publish(market?: string) {
    const key = this.market(market);
    const row = await this.getAdmin(key);
    const normalized = this.json(row.draftConfig);

    return this.prisma.websiteNavigation.update({
      where: { market: key },
      data: {
        draftConfig: normalized,
        publishedConfig: normalized,
        publishedAt: new Date(),
      },
    });
  }

  async publicConfig(market?: string) {
    const key = this.market(market);

    const row = await this.prisma.websiteNavigation.findUnique({
      where: { market: key },
    });

    const config = this.normalizeConfig(row?.publishedConfig || row?.draftConfig || EMPTY_CONFIG);
    if (!row?.publishedConfig) config.settings.collectionLayouts = {};
    return config;
  }
}
