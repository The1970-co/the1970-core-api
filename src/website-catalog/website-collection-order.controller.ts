import { BadRequestException, Body, Controller, Get, Patch, Query, UseGuards } from "@nestjs/common";
import { JwtGuard } from "../auth/jwt.guard";
import { PermissionGuard } from "../auth/guards/permission.guard";
import { RequirePermissions } from "../auth/decorators/require-permissions.decorator";
import { PrismaService } from "../prisma/prisma.service";
import { WebsiteCatalogService } from "./website-catalog.service";
import { COLLECTION_ORDER_MODES, collectionOrderMode, parseLaunchDate, type CollectionOrderMode } from "./collection-order";
import { collectionGroups, includedCollectionSlugs } from "./website-collection-tree";

const PREFIX = "WEBSITE_COLLECTION_ORDER:";
const keyFor = (slug: string, market = "VN") => `${PREFIX}${market}:${slug}`;
function slugValue(value: unknown) {
  if (typeof value !== "string" || value.length > 160 || !/^[\p{L}\p{N}]+(?:[-_][\p{L}\p{N}]+)*$/u.test(value)) throw new BadRequestException("Danh mục không hợp lệ.");
  return value.toLowerCase();
}
function readMode(value: unknown): CollectionOrderMode {
  return collectionOrderMode(value && typeof value === "object" ? (value as {mode?:unknown}).mode : undefined);
}

@UseGuards(JwtGuard, PermissionGuard)
@Controller("website/collection-order")
export class WebsiteCollectionOrderAdminController {
  constructor(private readonly prisma: PrismaService, private readonly catalog: WebsiteCatalogService) {}
  private async navigation() {
    const row = await this.prisma.websiteNavigation.findUnique({where:{market:"VN"}});
    return row?.publishedConfig || row?.draftConfig || {items:[]};
  }

  @Get()
  @RequirePermissions("website.view")
  async list() {
    const [navigation, products, settings] = await Promise.all([
      this.navigation(), this.catalog.publicList("VN"),
      this.prisma.systemSetting.findMany({where:{key:{startsWith:`${PREFIX}VN:`}},select:{key:true,value:true}}),
    ]);
    const groups = collectionGroups(navigation);
    const menuSlugs = new Set(["all", ...groups.flatMap(g => [...(g.parent ? [g.parent.slug] : []), ...g.children.map(c=>c.slug)])]);
    return {
      groups,
      modes: Object.fromEntries(settings.filter(s=>menuSlugs.has(s.key.slice(`${PREFIX}VN:`.length))).map(s=>[s.key.slice(`${PREFIX}VN:`.length), readMode(s.value)])),
      products: products.map(p=>({id:p.id,name:p.name,imageUrl:p.imageUrl,websiteCategorySlugs:p.websiteCategorySlugs,launchAt:p.launchAt,publishedAt:p.publishedAt,sortOrder:p.sortOrder,variants:p.variants.map(v=>({stock:v.stock}))})),
    };
  }

  @Patch()
  @RequirePermissions("website.publish")
  async save(@Body() body: unknown) {
    const input = body as {slug?:unknown;mode?:unknown;dates?:unknown} | null;
    const slug = slugValue(input?.slug);
    if (!COLLECTION_ORDER_MODES.some(mode => mode === input?.mode)) throw new BadRequestException("Cách sắp xếp không hợp lệ.");
    const mode = collectionOrderMode(input?.mode);
    const navigation = await this.navigation();
    const groups = collectionGroups(navigation);
    if (slug !== "all" && !groups.some(g=>g.parent?.slug===slug || g.children.some(c=>c.slug===slug))) throw new BadRequestException("Danh mục không có trong menu website đã xuất bản.");
    const rawDates = input?.dates ?? [];
    if (!Array.isArray(rawDates) || rawDates.length > 500) throw new BadRequestException("Mỗi lần lưu tối đa 500 ngày ra mắt.");
    const dates = new Map<string,Date|null>();
    for (const row of rawDates) {
      if (!row || typeof row.id !== "string" || !row.id || row.id.length>128 || row.launchDate===undefined || dates.has(row.id)) throw new BadRequestException("Dữ liệu sản phẩm không hợp lệ hoặc trùng lặp.");
      try { dates.set(row.id,parseLaunchDate(row.launchDate)); } catch { throw new BadRequestException("Ngày ra mắt không hợp lệ."); }
    }
    const accepted = [...includedCollectionSlugs(slug,navigation)];
    // Persist sort rule and explicitly edited dates atomically. Never rewrite publish/schedule status.
    await this.prisma.$transaction(async tx=>{
      if (dates.size) {
        const rows = await tx.websiteProduct.findMany({where:{id:{in:[...dates.keys()]},status:"PUBLISHED",marketVn:true,product:{status:"ACTIVE"},...(slug==="all"?{}:{websiteCategorySlugs:{hasSome:accepted}})},select:{id:true}});
        if(rows.length!==dates.size) throw new BadRequestException("Một số sản phẩm không còn thuộc danh mục hoặc không còn xuất bản. Tải lại timeline.");
        for (const [id,launchAt] of [...dates.entries()].sort(([a],[b])=>a.localeCompare(b))) {
          const result=await tx.websiteProduct.updateMany({where:{id,status:"PUBLISHED",marketVn:true,...(slug==="all"?{}:{websiteCategorySlugs:{hasSome:accepted}})},data:{launchAt}});
          if(result.count!==1) throw new BadRequestException("Sản phẩm đã thay đổi. Tải lại timeline.");
        }
      }
      await tx.systemSetting.upsert({where:{key:keyFor(slug)},create:{key:keyFor(slug),value:{mode},note:"Website collection sort rule"},update:{value:{mode}}});
    }, {timeout:30_000});
    return {slug,mode,updated:dates.size};
  }
}

@Controller("storefront/collection-order")
export class WebsiteCollectionOrderPublicController {
  constructor(private readonly prisma: PrismaService) {}
  @Get()
  async get(@Query("slug") value: string, @Query("market") marketValue?: string) {
    const slug=slugValue(value);
    const market=marketValue==="INTL" || marketValue==="INTERNATIONAL" ? "INTERNATIONAL" : "VN";
    const row=await this.prisma.systemSetting.findUnique({where:{key:keyFor(slug,market)},select:{value:true}});
    return {mode:readMode(row?.value)};
  }
}
