import {
  BadRequestException,
  Injectable,
  NotFoundException,
  Logger,
  type OnModuleInit,
  type OnModuleDestroy,
} from "@nestjs/common";
import { ProductStatus, VariantStatus, WebsitePublishStatus } from "@prisma/client";
import type { Prisma } from "@prisma/client";
import { PrismaService } from "../prisma/prisma.service";
import { parseLaunchDate } from "./collection-order";
import { cleanProductDetailInfo } from "./size-guide";

@Injectable()
export class WebsiteCatalogService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(WebsiteCatalogService.name);
  private publishTimer?: ReturnType<typeof setInterval>;
  private publishJob?: Promise<void>;
  private lastPublishCheck=0;
  onModuleInit() {
    const tick=()=>{void this.publishDue().catch(error=>this.logger.error("Scheduled website publication failed", error instanceof Error?error.stack:String(error)));};
    tick(); this.publishTimer=setInterval(tick,30_000); this.publishTimer.unref?.();
  }
  onModuleDestroy(){if(this.publishTimer)clearInterval(this.publishTimer);}
  private publishDue():Promise<void>{
    if(this.publishJob)return this.publishJob;
    if(Date.now()-this.lastPublishCheck<2000)return Promise.resolve();
    const now=new Date();
    // A single conditional UPDATE prevents double publishing with multiple API replicas.
    this.publishJob=this.prisma.websiteProduct.updateMany({where:{status:WebsitePublishStatus.SCHEDULED,scheduledAt:{lte:now}},data:{status:WebsitePublishStatus.PUBLISHED,publishedAt:now,scheduledAt:null}}).then(()=>{this.lastPublishCheck=Date.now();}).finally(()=>{this.publishJob=undefined;});
    return this.publishJob;
  }
  private scheduleDate(status:WebsitePublishStatus,value:unknown){
    if(status!==WebsitePublishStatus.SCHEDULED)return null;
    const parsed=value instanceof Date?value:typeof value==="string"&&/(Z|[+-]\d{2}:\d{2})$/i.test(value)?new Date(value):null;
    if(!parsed||!Number.isFinite(parsed.getTime())||parsed.getTime()<=Date.now())throw new BadRequestException("Thời gian lên lịch phải ở tương lai, có múi giờ hợp lệ.");
    return parsed;
  }

  constructor(private readonly prisma: PrismaService) {}

  private productDetailInfo(value: unknown): Prisma.InputJsonValue {
    try { return cleanProductDetailInfo(value) as unknown as Prisma.InputJsonValue; }
    catch(error) { throw new BadRequestException(error instanceof Error ? error.message : "Thông tin sản phẩm không hợp lệ."); }
  }

  private launchDate(value: unknown): Date | null {
    try { return parseLaunchDate(value ?? null); }
    catch { throw new BadRequestException("Ngày ra mắt không hợp lệ."); }
  }

  private text(value: unknown) {
    return String(value ?? "").trim();
  }

  private nullable(value: unknown) {
    const text = this.text(value);
    return text || null;
  }

  private slugify(value: unknown) {
    return this.text(value)
      .normalize("NFD")
      .replace(/[\u0300-\u036f]/g, "")
      .replace(/đ/g, "d")
      .replace(/Đ/g, "D")
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, "-")
      .replace(/^-+|-+$/g, "");
  }

  private colorKey(color: unknown) {
    return `color:${this.text(color).normalize("NFC").toLowerCase()}`;
  }

  private async resolveColor(productId: string, requested: unknown) {
    const variants = await this.prisma.productVariant.findMany({
      where: { productId, status: VariantStatus.ACTIVE },
      select: { color: true },
    });
    const colors = new Map(variants.map(v => [this.colorKey(v.color), this.text(v.color)]));
    const key = typeof requested === "string" && requested.startsWith("color:")
      ? this.colorKey(requested.slice(6)) : "";
    if (!key && colors.size === 1 && (requested === undefined || requested === "")) {
      const only = [...colors.entries()][0];
      return { key: only[0], label: only[1] };
    }
    if (!key || !colors.has(key)) {
      throw new BadRequestException("Chọn một màu có biến thể đang hoạt động của sản phẩm nội bộ.");
    }
    return { key, label: colors.get(key) || "" };
  }

  private automaticSlug(title: string, label: string, fallback: string) {
    const base = this.slugify(title) || this.slugify(fallback) || "san-pham";
    const color = this.slugify(label);
    return color && base !== color && !base.endsWith(`-${color}`) ? `${base}-${color}` : base;
  }

  // The unique indexes are the final authority, including concurrent requests.
  private async withUniqueSlug<T>(base: string, productId: string, colorKey: string,
    currentId: string | undefined, write: (slug: string) => Promise<T>, locked = false): Promise<T> {
    for (let n = 1; n <= 100; n++) {
      const candidate = n === 1 ? base : `${base}-${n}`;
      try {
        return await write(candidate);
      } catch (error) {
        if ((error as { code?: string })?.code !== "P2002") throw error;
        const sameColor = await this.prisma.websiteProduct.findUnique({
          where: { productId_colorKey: { productId, colorKey } }, select: { id: true },
        });
        if (sameColor && sameColor.id !== currentId) {
          throw new BadRequestException("Màu này đã có bài đăng website. Hãy sửa bài hiện có hoặc chọn màu khác.");
        }
        const sameSlug = await this.prisma.websiteProduct.findUnique({
          where: { slug: candidate }, select: { id: true },
        });
        if (!sameSlug || sameSlug.id === currentId) {
          // A concurrent delete may have removed the conflicting row. Do not hide unknown constraints.
          throw error;
        }
        if (locked) throw new BadRequestException("Đường dẫn đã xuất bản không thể thay đổi.");
      }
    }
    throw new BadRequestException("Không tạo được đường dẫn duy nhất. Hãy thử tên đường dẫn khác.");
  }

  private status(value: unknown): WebsitePublishStatus {
    const status = this.text(value).toUpperCase();
    if (status === "SCHEDULED") return WebsitePublishStatus.SCHEDULED;
    if (status === "PUBLISHED") return WebsitePublishStatus.PUBLISHED;
    if (status === "ARCHIVED") return WebsitePublishStatus.ARCHIVED;
    return WebsitePublishStatus.DRAFT;
  }

  private normalizeCategorySlugs(value: unknown) {
    if (!Array.isArray(value)) return [];

    return Array.from(
      new Set(
        value
          .map((item) => this.text(item).normalize("NFD")
            .replace(/[\u0300-\u036f]/g, "").replace(/[đĐ]/g, "d")
            .toLowerCase().replace(/[^a-z0-9\s-]/g, "").trim()
            .replace(/\s+/g, "-").replace(/-+/g, "-"))
          .filter(Boolean),
      ),
    );
  }

  private normalizeSpin360(value: unknown): Prisma.InputJsonObject {
    if (value == null) return {};
    if (typeof value !== "object" || Array.isArray(value)) throw new BadRequestException("Cấu hình 360° không hợp lệ.");
    const data = value as Record<string, unknown>;
    const urls = data.frameUrls;
    if (urls === undefined && Object.keys(data).length === 0) return {};
    if (!Array.isArray(urls) || urls.length > 72) throw new BadRequestException("Tối đa 72 góc quay.");
    if (!urls.length) return {};
    const frameUrls = urls.map((url: unknown) => {
      if (typeof url !== "string" || url.length > 2048) throw new BadRequestException("URL ảnh 360° không hợp lệ.");
      try {
        const parsed = new URL(url);
        if (parsed.protocol !== "https:" || parsed.hostname !== "res.cloudinary.com" || parsed.username || parsed.password || !parsed.pathname.includes("/image/upload/")) throw new Error();
        return parsed.href;
      } catch { throw new BadRequestException("Ảnh 360° phải được upload lên Cloudinary."); }
    });
    if (new Set(frameUrls).size !== frameUrls.length) throw new BadRequestException("Ảnh 360° bị trùng URL.");
    if (frameUrls.length < 2) throw new BadRequestException("Cần ít nhất 2 góc quay.");
    const duration = Number(data.durationMs ?? 8000);
    return { frameUrls, enabled: data.enabled !== false, autoplay: data.autoplay !== false,
      manual: data.manual !== false, autoZoom: data.autoZoom === true,
      durationMs: Number.isFinite(duration) ? Math.max(3000, Math.min(20000, Math.round(duration))) : 8000 };
  }

  private normalizeImages(value: unknown) {
    if (!Array.isArray(value)) return [];
    return value
      .map((item: any, index) => ({
        url: this.text(item?.url || item?.imageUrl),
        altVi: this.nullable(item?.altVi),
        altEn: this.nullable(item?.altEn),
        sortOrder: Number.isFinite(Number(item?.sortOrder))
          ? Number(item.sortOrder)
          : index,
      }))
      .filter((item) => item.url);
  }

  private include(): Prisma.WebsiteProductInclude {
    return {
      product: {
        include: {
          categoryRel: true,
          variants: {
            orderBy: { createdAt: "asc" },
            include: { inventoryItems: true },
          },
        },
      },
      images: {
        orderBy: [{ sortOrder: "asc" }, { createdAt: "asc" }],
      },
    };
  }

  // Presentation preference is per internal product, not per SKU/listing.
  private async colorDisplayModes(ids: string[]) {
    const prefix = "website.color-display:";
    const keys = [...new Set(ids)].map(id => prefix + id);
    const modes = new Map<string, "GROUPED" | "SEPARATE">();
    if (!keys.length) return modes;
    const settings = await this.prisma.systemSetting.findMany({where:{key:{in:keys}},select:{key:true,value:true}});
    for (const row of settings) modes.set(row.key.slice(prefix.length),row.value === "SEPARATE" ? "SEPARATE" : "GROUPED");
    return modes;
  }

  async list(params: { q?: string; status?: string }) {
    await this.publishDue();
    const q = this.text(params.q);
    const status = this.text(params.status).toUpperCase();
    const rows = await this.prisma.websiteProduct.findMany({
      where: {
        ...(status && ["DRAFT", "PUBLISHED", "ARCHIVED", "SCHEDULED"].includes(status)
          ? { status: status as WebsitePublishStatus }
          : {}),
        ...(q
          ? {
              OR: [
                { titleVi: { contains: q, mode: "insensitive" } },
                { titleEn: { contains: q, mode: "insensitive" } },
                { slug: { contains: q, mode: "insensitive" } },
                { product: { name: { contains: q, mode: "insensitive" } } },
                { product: { variants: { some: { sku: { contains: q, mode: "insensitive" } } } } },
              ],
            }
          : {}),
      },
      orderBy: [{ sortOrder: "asc" }, { updatedAt: "desc" }],
      include: this.include(),
    });
    const modes = await this.colorDisplayModes(rows.map(row=>row.productId));
    return rows.map(row=>({...row,colorDisplayMode:modes.get(row.productId) ?? "GROUPED"}));
  }

  async get(id: string) {
    await this.publishDue();
    const row = await this.prisma.websiteProduct.findUnique({
      where: { id },
      include: this.include(),
    });
    if (!row) throw new NotFoundException("Không tìm thấy sản phẩm website.");
    return row;
  }

  async create(body: any) {
    const productId = this.text(body?.productId);
    if (!productId) throw new BadRequestException("Chưa chọn sản phẩm trong hệ thống.");

    const product = await this.prisma.product.findUnique({
      where: { id: productId },
      select: { id: true, name: true, slug: true, imageUrl: true },
    });
    if (!product) throw new BadRequestException("Sản phẩm master không tồn tại.");

    const color = await this.resolveColor(productId, body?.colorKey);
    const colorKey = color.key;
    const titleVi = this.text(body?.titleVi) || product.name;
    const baseSlug = this.slugify(body?.slug) || this.automaticSlug(titleVi, color.label, product.slug);

    const nextStatus = this.status(body?.status);
    const scheduledAt=this.scheduleDate(nextStatus,body?.scheduledAt);
    const images = this.normalizeImages(body?.images);

    return this.withUniqueSlug(baseSlug, productId, colorKey, undefined, slug => this.prisma.websiteProduct.create({
      data: {
        productId,
        colorKey,
        slug,
        status: nextStatus,
        scheduledAt,
        launchAt: this.launchDate(body?.launchDate),
        marketVn: body?.marketVn !== false,
        marketInternational: body?.marketInternational === true,
        featured: body?.featured === true,
        sortOrder: Number(body?.sortOrder || 0),
        websiteCategorySlugs: this.normalizeCategorySlugs(
          body?.websiteCategorySlugs,
        ),
        titleVi,
        titleEn: this.nullable(body?.titleEn),
        shortDescriptionVi: this.nullable(body?.shortDescriptionVi),
        shortDescriptionEn: this.nullable(body?.shortDescriptionEn),
        descriptionVi: this.nullable(body?.descriptionVi),
        descriptionEn: this.nullable(body?.descriptionEn),
        spin360: this.normalizeSpin360(body?.spin360),
        detailInfo: this.productDetailInfo(body?.detailInfo ?? {}),
        coverImageUrl: this.nullable(body?.coverImageUrl) || images[0]?.url || null,
        seoTitleVi: this.nullable(body?.seoTitleVi),
        seoTitleEn: this.nullable(body?.seoTitleEn),
        seoDescriptionVi: this.nullable(body?.seoDescriptionVi),
        seoDescriptionEn: this.nullable(body?.seoDescriptionEn),
        publishedAt: nextStatus === WebsitePublishStatus.PUBLISHED ? new Date() : null,
        images: images.length ? { create: images } : undefined,
      },
      include: this.include(),
    }));
  }

  async update(id: string, body: any) {
    const current = await this.prisma.websiteProduct.findUnique({ where: { id } });
    if (!current) throw new NotFoundException("Không tìm thấy sản phẩm website.");

    // A dedicated PATCH changes presentation only; never rewrites stock, media, or publication.
    if (body?.colorDisplayMode !== undefined) {
      if (Object.keys(body).length !== 1 || !["GROUPED","SEPARATE"].includes(body.colorDisplayMode)) throw new BadRequestException("Chế độ màu không hợp lệ.");
      const key = "website.color-display:" + current.productId;
      const value = String(body.colorDisplayMode);
      await this.prisma.systemSetting.upsert({where:{key},create:{key,value},update:{value}});
      return this.get(id);
    }
    const nextStatus = this.status(body?.status ?? current.status);
    const scheduledAt=this.scheduleDate(nextStatus,body?.scheduledAt === undefined ? current.scheduledAt : body.scheduledAt);
    const images = this.normalizeImages(body?.images);
    const replaceImages = Array.isArray(body?.images);
    const titleVi = this.text(body?.titleVi) || current.titleVi;
    if (body?.productId !== undefined && this.text(body.productId) !== current.productId) {
      throw new BadRequestException("Không thể đổi sản phẩm nội bộ của bài đăng đã tạo.");
    }
    // Existing listings without a color remain all-color until explicitly assigned.
    // Do not allow converting a color-specific listing back to all colors.
    const requestedColor = body?.colorKey;
    const color = requestedColor === undefined || requestedColor === current.colorKey
      ? { key: current.colorKey, label: current.colorKey.startsWith("color:") ? current.colorKey.slice(6) : "" }
      : await this.resolveColor(current.productId, requestedColor);
    const colorKey = color.key;
    const locked = !!current.publishedAt || current.status === WebsitePublishStatus.PUBLISHED;
    const baseSlug = locked && current.slug ? current.slug : this.slugify(body?.slug ?? current.slug) || this.automaticSlug(titleVi, color.label, current.slug);

    return this.withUniqueSlug(baseSlug, current.productId, colorKey, id, slug => this.prisma.$transaction(async (tx) => {
      if (replaceImages) {
        await tx.websiteProductImage.deleteMany({ where: { websiteProductId: id } });
      }

      await tx.websiteProduct.update({
        where: { id },
        data: {
          slug,
          colorKey,
          status: nextStatus,
          scheduledAt,
          ...(body?.launchDate === undefined ? {} : { launchAt: this.launchDate(body.launchDate) }),
          marketVn: body?.marketVn === undefined ? current.marketVn : body.marketVn === true,
          marketInternational:
            body?.marketInternational === undefined
              ? current.marketInternational
              : body.marketInternational === true,
          featured: body?.featured === undefined ? current.featured : body.featured === true,
          sortOrder:
            body?.sortOrder === undefined
              ? current.sortOrder
              : Number(body.sortOrder || 0),
          websiteCategorySlugs:
            body?.websiteCategorySlugs === undefined
              ? current.websiteCategorySlugs
              : this.normalizeCategorySlugs(body.websiteCategorySlugs),
          titleVi,
          titleEn: body?.titleEn === undefined ? current.titleEn : this.nullable(body.titleEn),
          shortDescriptionVi:
            body?.shortDescriptionVi === undefined
              ? current.shortDescriptionVi
              : this.nullable(body.shortDescriptionVi),
          shortDescriptionEn:
            body?.shortDescriptionEn === undefined
              ? current.shortDescriptionEn
              : this.nullable(body.shortDescriptionEn),
          descriptionVi:
            body?.descriptionVi === undefined
              ? current.descriptionVi
              : this.nullable(body.descriptionVi),
          descriptionEn:
            body?.descriptionEn === undefined
              ? current.descriptionEn
              : this.nullable(body.descriptionEn),
          ...(body?.detailInfo !== undefined ? {detailInfo:this.productDetailInfo(body.detailInfo)} : {}),
          ...(body?.spin360 !== undefined ? { spin360: this.normalizeSpin360(body.spin360) } : colorKey !== current.colorKey ? { spin360: {} } : {}),
          coverImageUrl:
            body?.coverImageUrl === undefined
              ? current.coverImageUrl
              : this.nullable(body.coverImageUrl),
          seoTitleVi:
            body?.seoTitleVi === undefined ? current.seoTitleVi : this.nullable(body.seoTitleVi),
          seoTitleEn:
            body?.seoTitleEn === undefined ? current.seoTitleEn : this.nullable(body.seoTitleEn),
          seoDescriptionVi:
            body?.seoDescriptionVi === undefined
              ? current.seoDescriptionVi
              : this.nullable(body.seoDescriptionVi),
          seoDescriptionEn:
            body?.seoDescriptionEn === undefined
              ? current.seoDescriptionEn
              : this.nullable(body.seoDescriptionEn),
          publishedAt:
            nextStatus === WebsitePublishStatus.PUBLISHED
              ? current.publishedAt || new Date()
              : current.publishedAt,
          ...(replaceImages && images.length
            ? { images: { create: images } }
            : {}),
        },
      });

      return tx.websiteProduct.findUnique({
        where: { id },
        include: this.include(),
      });
    }), locked && !!current.slug);
  }

  async remove(id: string) {
    await this.prisma.websiteProduct.delete({ where: { id } }).catch(() => null);
    return { success: true };
  }

  async publicList(market: "VN" | "INTERNATIONAL" = "VN") {
    await this.publishDue();
    const usConfig = await this.prisma.usMarketConfig.findUnique({where:{id:"US"}});
    const branchId = market === "INTERNATIONAL" ? usConfig?.branchId || "__NO_US_STOCK__" : this.text(process.env.STOREFRONT_VN_BRANCH_ID);
    const rows = await this.prisma.websiteProduct.findMany({
      where: {
        status: WebsitePublishStatus.PUBLISHED,
        ...(market === "INTERNATIONAL"
          ? { marketInternational: true }
          : { marketVn: true }),
        product: { status: ProductStatus.ACTIVE },
      },
      orderBy: [{ sortOrder: "asc" }, { publishedAt: "desc" }],
      include: {
        images: { orderBy: { sortOrder: "asc" } },
        product: {
          include: {
            categoryRel: true,
            variants: {
              where: { status: VariantStatus.ACTIVE },
              orderBy: { createdAt: "asc" },
              include: {
                inventoryItems: {
                  where: branchId ? { branchId } : usConfig?.branchId ? {branchId:{not:usConfig.branchId}} : undefined,
                },
              },
            },
          },
        },
      },
    });

    const usPrices = market === "INTERNATIONAL" ? new Map((await this.prisma.usProductPrice.findMany({where:{productId:{in:rows.map(r=>r.productId)}}})).map(p=>[p.productId,p.cents])) : new Map<string,number>();
    const modes = await this.colorDisplayModes(rows.map(row=>row.productId));
    return rows.filter(row=>market!=="INTERNATIONAL"||usPrices.has(row.productId)).map((row) => {
      const variants = row.product.variants.filter(v => !row.colorKey || this.colorKey(v.color) === row.colorKey);
      const displayColor = this.text(variants[0]?.color);
      return {
        id: row.id,
        productId: row.productId,
        colorKey: row.colorKey,
        colorDisplayMode: modes.get(row.productId) ?? "GROUPED",
        slug: row.slug,
        name: market === "INTERNATIONAL" ? row.titleEn || row.titleVi : row.titleVi,
        titleVi: row.titleVi,
        titleEn: row.titleEn,
        description:
          market === "INTERNATIONAL"
            ? row.descriptionEn || row.descriptionVi
            : row.descriptionVi,
        shortDescription:
          market === "INTERNATIONAL"
            ? row.shortDescriptionEn || row.shortDescriptionVi
            : row.shortDescriptionVi,
        imageUrl: row.coverImageUrl || row.images[0]?.url || row.product.imageUrl,
        spin360: (row.spin360 as {enabled?: boolean; frameUrls?: string[]} | null)?.enabled === true && ((row.spin360 as {frameUrls?: string[]})?.frameUrls?.length || 0) >= 2 ? row.spin360 : null,
        images: row.images.map((x) => ({ url: x.url, altVi: x.altVi, altEn: x.altEn })),
        category: row.product.categoryRel?.name || row.product.category || null,
        websiteCategorySlugs: Array.isArray(row.websiteCategorySlugs)
          ? row.websiteCategorySlugs
          : [],
        featured: row.featured,
        publishedAt: row.publishedAt,
        launchAt: row.launchAt,
        detailInfo: row.detailInfo,
        sortOrder: row.sortOrder,
        variants: variants.map((v) => ({
          id: v.id,
          sku: v.sku,
          color: row.colorKey ? displayColor : v.color || "",
          size: v.size || "",
          price: market === "INTERNATIONAL" ? (usPrices.get(row.productId)||0)/100 : Number(v.price || 0),
          ...(market === "INTERNATIONAL" ? {priceUsd:(usPrices.get(row.productId)||0)/100} : {}),
          compareAtPrice: market === "INTERNATIONAL" ? 0 : Number(v.compareAtPrice || 0),
          imageUrl: v.imageUrl,
          stock: v.inventoryItems.reduce(
            (sum, x) =>
              sum + Math.max(0, Number(x.availableQty || 0) - Number(x.reservedQty || 0)),
            0,
          ),
        })),
      };
    });
  }

  async publicGet(slug: string, market: "VN" | "INTERNATIONAL" = "VN") {
    const rows = await this.publicList(market);
    return rows.find((x) => x.slug.toLowerCase() === this.text(slug).toLowerCase()) || null;
  }
}
