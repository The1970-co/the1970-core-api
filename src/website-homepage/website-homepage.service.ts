import { Injectable, BadRequestException, NotFoundException, ConflictException } from "@nestjs/common";
import type { Prisma } from "@prisma/client";
import { PrismaService } from "../prisma/prisma.service";

type AnyObject = Record<string, any>;

const ALLOWED_BLOCK_TYPES = new Set([
  "FULL_BLEED_HERO",
  "HERO_SPLIT",
  "CARD_ROW",
  "STORY_WIDE",
  "STORY_SPLIT",
  "PRODUCT_GRID",
]);

const EMPTY_CONFIG = {
  version: 2,
  blocks: [],
};

@Injectable()
export class WebsiteHomepageService {
  constructor(private readonly prisma: PrismaService) {}

  private market(value?: string) {
    const key = String(value || "VN").trim().toUpperCase() || "VN";
    if (key.startsWith("LANDING:")) throw new BadRequestException("Dùng API Landing Page.");
    return key;
  }

  private text(value: unknown) {
    return String(value ?? "").trim();
  }

  private number(value: unknown, min: number, max: number, fallback: number) {
    const number = Number(value);
    if (!Number.isFinite(number)) return fallback;
    return Math.min(max, Math.max(min, number));
  }

  private normalizeImage(raw: unknown, index: number) {
    const image =
      raw && typeof raw === "object"
        ? (raw as AnyObject)
        : {};

    return {
      ...image,
      id: this.text(image.id) || `image-${index}`,
      url: this.text(image.url),
      altVi: this.text(image.altVi),
      altEn: this.text(image.altEn),
      link: this.text(image.link),
    };
  }

  private normalizeItem(raw: unknown, blockIndex: number, itemIndex: number) {
    const item =
      raw && typeof raw === "object"
        ? (raw as AnyObject)
        : {};

    const images = Array.isArray(item.images)
      ? item.images
          .map((image: unknown, imageIndex: number) =>
            this.normalizeImage(image, imageIndex),
          )
          .filter((image: AnyObject) => Boolean(image.url))
      : [];

    return {
      ...item,
      id:
        this.text(item.id) ||
        `item-${blockIndex}-${itemIndex}`,
      titleVi: this.text(item.titleVi),
      titleEn: this.text(item.titleEn),
      subtitleVi: this.text(item.subtitleVi),
      subtitleEn: this.text(item.subtitleEn),
      bodyVi: this.text(item.bodyVi),
      bodyEn: this.text(item.bodyEn),
      ctaVi: this.text(item.ctaVi),
      ctaEn: this.text(item.ctaEn),
      link: this.text(item.link),
      mediaMode:
        item.mediaMode === "slider" ? "slider" : "single",
      autoplayMs: this.number(
        item.autoplayMs,
        1500,
        60000,
        5000,
      ),
      mediaType:
        item.mediaType === "video" ? "video" : "image",
      videoUrl: this.text(item.videoUrl),
      images,
    };
  }

  private normalizeBlock(raw: unknown, blockIndex: number) {
    const block =
      raw && typeof raw === "object"
        ? (raw as AnyObject)
        : {};

    const rawType = this.text(block.type);
    const type = ALLOWED_BLOCK_TYPES.has(rawType)
      ? rawType
      : "STORY_WIDE";

    const settingsSource =
      block.settings && typeof block.settings === "object"
        ? { ...(block.settings as AnyObject) }
        : {};

    const settings =
      type === "FULL_BLEED_HERO"
        ? {
            ...settingsSource,
            heightVh: this.number(
              settingsSource.heightVh,
              45,
              100,
              82,
            ),
            contentAlign:
              settingsSource.contentAlign === "CENTER"
                ? "CENTER"
                : settingsSource.contentAlign === "RIGHT"
                  ? "RIGHT"
                  : "LEFT",
            overlayOpacity: this.number(
              settingsSource.overlayOpacity,
              0,
              0.7,
              0.24,
            ),
          }
        : type === "PRODUCT_GRID"
          ? {
              ...settingsSource,
              limit: this.number(
                settingsSource.limit,
                1,
                48,
                8,
              ),
              onlyFeatured:
                settingsSource.onlyFeatured === true,
            }
          : settingsSource;

    const items = Array.isArray(block.items)
      ? block.items.map(
          (item: unknown, itemIndex: number) =>
            this.normalizeItem(
              item,
              blockIndex,
              itemIndex,
            ),
        )
      : [];

    return {
      ...block,
      id:
        this.text(block.id) ||
        `block-${blockIndex}`,
      type,
      enabled: block.enabled !== false,
      titleVi: this.text(block.titleVi),
      titleEn: this.text(block.titleEn),
      layout:
        this.text(block.layout) ||
        type.toLowerCase(),
      settings,
      items,
    };
  }

  private normalizeConfig(raw: unknown) {
    const source =
      raw && typeof raw === "object"
        ? (raw as AnyObject)
        : EMPTY_CONFIG;

    const blocks = Array.isArray(source.blocks)
      ? source.blocks.map(
          (block: unknown, blockIndex: number) =>
            this.normalizeBlock(block, blockIndex),
        )
      : [];

    return {
      ...source,
      version: Math.max(
        2,
        Number(source.version || 2),
      ),
      blocks,
    };
  }

  private json(value: unknown) {
    return this.normalizeConfig(
      value,
    ) as Prisma.InputJsonValue;
  }

  private landingKey(slug: string) {
    if (!/^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(slug) || slug.length > 80) throw new BadRequestException("Slug không hợp lệ.");
    return `LANDING:${slug}`;
  }
  async listLanding() {
    const rows = await this.prisma.websiteHomepage.findMany({where:{market:{startsWith:"LANDING:"}},orderBy:{updatedAt:"desc"}});
    return rows.map(row=>{const cfg=(row.draftConfig||row.publishedConfig||{}) as AnyObject;const blocks=(Array.isArray(cfg.blocks)?cfg.blocks:[]).filter((b:AnyObject)=>b.enabled!==false);const items=blocks.flatMap((b:AnyObject)=>Array.isArray(b.items)?b.items:[]).filter((i:AnyObject)=>i.enabled!==false);const image=items.flatMap((i:AnyObject)=>Array.isArray(i.images)?i.images:[]).find((i:AnyObject)=>i.url)?.url;const video=items.find((i:AnyObject)=>i.videoUrl||i.videoUrls?.some(Boolean));const campaign=cfg.campaign||{};const coverUrl=campaign.backgroundUrl||image||video?.videoUrl||video?.videoUrls?.find(Boolean)||"";const coverType=campaign.backgroundUrl?campaign.backgroundUrlType==="video"?"video":"image":image?"image":"video";return {slug:row.market.slice(8),title:String(cfg.pageTitle||row.market.slice(8)),publishedAt:row.publishedAt,updatedAt:row.updatedAt,coverUrl,coverType,backgroundColor:campaign.backgroundColor||"",blockCount:blocks.length,previewImages:items.flatMap((i:AnyObject)=>Array.isArray(i.images)?i.images:[]).map((i:AnyObject)=>i.url).filter(Boolean).slice(0,3)};});
  }
  async createLanding(slug:string,title:string) {
    const key=this.landingKey(slug);
    try {return await this.prisma.websiteHomepage.create({data:{market:key,draftConfig:this.json({version:3,blocks:[],pageTitle:String(title||slug).slice(0,200)})}});}
    catch(e){if((e as {code?:string}).code==="P2002")throw new ConflictException("Đường dẫn đã tồn tại.");throw e;}
  }
  async getLanding(slug:string) {
    const row=await this.prisma.websiteHomepage.findUnique({where:{market:this.landingKey(slug)}});
    if(!row)throw new NotFoundException("Không tìm thấy trang.");return row;
  }
  async saveLanding(slug:string,config:unknown) {
    const row=await this.getLanding(slug);
    const next=this.normalizeConfig(config) as AnyObject;delete next.productDetailConfig;
    return this.prisma.websiteHomepage.update({where:{market:row.market},data:{draftConfig:this.json(next)}});
  }
  async publishLanding(slug:string) {
    const row=await this.getLanding(slug);
    return this.prisma.websiteHomepage.update({where:{market:row.market},data:{publishedConfig:this.json(row.draftConfig),publishedAt:new Date()}});
  }
  async publicLanding(slug:string) {
    const row=await this.getLanding(slug);if(!row.publishedConfig||!row.publishedAt)throw new NotFoundException("Trang chưa xuất bản.");
    return this.normalizeConfig(row.publishedConfig);
  }
  // Update only the PDP field, without publishing pending homepage edits.
  async saveDetail(market:string|undefined,detail:unknown,publish=false) {
    if(!detail||typeof detail!=="object"||Array.isArray(detail))throw new BadRequestException("Cấu hình không hợp lệ.");
    const row=await this.getAdmin(market);
    const draft={...(row.draftConfig as AnyObject),productDetailConfig:detail};
    const live={...((row.publishedConfig||EMPTY_CONFIG) as AnyObject),productDetailConfig:detail};
    const changed=await this.prisma.websiteHomepage.updateMany({where:{market:row.market,updatedAt:row.updatedAt},data:{draftConfig:this.json(draft),...(publish?{publishedConfig:this.json(live),publishedAt:new Date()}: {})}});
    if(!changed.count)throw new ConflictException("Cấu hình vừa thay đổi. Tải lại trước khi lưu.");return {success:true};
  }
  async getAdmin(market?: string) {
    const key = this.market(market);

    return this.prisma.websiteHomepage.upsert({
      where: { market: key },
      create: {
        market: key,
        draftConfig: this.json(EMPTY_CONFIG),
      },
      update: {},
    });
  }

  async saveDraft(
    market: string | undefined,
    config: unknown,
  ) {
    const key = this.market(market);
    const row=await this.getAdmin(key);
    const next=this.normalizeConfig(config) as AnyObject;
    const detail=(row.draftConfig as AnyObject)?.productDetailConfig;
    if(detail!==undefined)next.productDetailConfig=detail;else delete next.productDetailConfig;
    const normalized=this.json(next);
    const changed=await this.prisma.websiteHomepage.updateMany({where:{market:key,updatedAt:row.updatedAt},data:{draftConfig:normalized}});
    if(!changed.count)throw new ConflictException("Cấu hình vừa thay đổi. Tải lại trước khi lưu.");
    return this.getAdmin(key);
  }

  async publish(market?: string) {
    const key = this.market(market);
    const row = await this.getAdmin(key);

    const next=this.normalizeConfig(row.draftConfig) as AnyObject;
    const detail=(row.publishedConfig as AnyObject|null)?.productDetailConfig;
    if(detail!==undefined)next.productDetailConfig=detail;else delete next.productDetailConfig;
    const normalized=this.json(next);

    const result=await this.prisma.websiteHomepage.updateMany({where:{market:key,updatedAt:row.updatedAt},data:{publishedConfig:normalized,publishedAt:new Date()}});
    if(!result.count)throw new ConflictException("Cấu hình vừa thay đổi. Tải lại trước khi xuất bản.");
    return this.getAdmin(key);
  }

  async publicConfig(market?: string) {
    const key = this.market(market);

    const row =
      await this.prisma.websiteHomepage.findUnique({
        where: { market: key },
      });

    return this.normalizeConfig(
      row?.publishedConfig ||
        row?.draftConfig ||
        EMPTY_CONFIG,
    );
  }
}
