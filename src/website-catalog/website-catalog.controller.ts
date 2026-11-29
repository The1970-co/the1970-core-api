import {
  BadRequestException,
  Body,
  Controller,
  Delete,
  Get,
  Param,
  Patch,
  Post,
  Query,
  UseGuards,
  UseInterceptors,
  UploadedFile,
  ServiceUnavailableException,
} from "@nestjs/common";
import { FileInterceptor } from "@nestjs/platform-express";
import sharp = require("sharp");
import cloudinary from "../utils/cloudinary";
import { JwtGuard } from "../auth/jwt.guard";
import { PermissionGuard } from "../auth/guards/permission.guard";
import { RequirePermissions } from "../auth/decorators/require-permissions.decorator";
import { WebsiteCatalogService } from "./website-catalog.service";

@UseGuards(JwtGuard, PermissionGuard)
@Controller("website/products")
export class WebsiteCatalogController {
  constructor(private readonly service: WebsiteCatalogService) {}

  // Single upload per worker limits peak GIF decode memory on Railway.
  private spinUploadBusy = false;

  @Post("upload-360")
  @RequirePermissions("website.image.upload")
  @UseInterceptors(FileInterceptor("file", { limits: { fileSize: 12 * 1024 * 1024, files: 1 } }))
  async upload360(@UploadedFile() file: Express.Multer.File) {
    if (!file?.buffer?.length) throw new BadRequestException("Thiếu ảnh 360°.");
    if (this.spinUploadBusy) throw new ServiceUnavailableException("Đang xử lý bộ ảnh khác, vui lòng thử lại.");
    this.spinUploadBusy = true;
    const uploaded: string[] = [];
    try {
      const input = sharp(file.buffer, { animated: true, limitInputPixels: 36_000_000, failOn: "error" });
      const meta = await input.metadata();
      if (!["gif", "webp", "jpeg", "png"].includes(meta.format || "")) throw new BadRequestException("Chỉ hỗ trợ GIF, WebP, JPG và PNG.");
      const count = meta.pages || 1;
      const width = meta.width || 0;
      const height = meta.pageHeight || meta.height || 0;
      if (count > 72 || !width || !height || width * height * count > 36_000_000) throw new BadRequestException("Ảnh quá lớn: tối đa 72 góc và 36 triệu pixel tổng cộng mỗi file. Bộ ảnh HD nên tải từng ảnh riêng.");
      // libvips coalesces animated frames; decode once, then slice full RGBA pages.
      const decoded = await (count === 1 ? input.autoOrient() : input).toColourspace("srgb").ensureAlpha().raw().toBuffer({ resolveWithObject: true });
      const frameWidth = decoded.info.width;
      const frameHeight = decoded.info.height / count;
      const stride = frameWidth * frameHeight * 4;
      if (decoded.info.channels !== 4 || !Number.isInteger(frameHeight) || (count > 1 && (frameWidth !== width || frameHeight !== height)) || decoded.data.length !== stride * count) throw new BadRequestException("Không đọc được các khung hình ảnh động.");
      const frameUrls: string[] = [];
      const upload = async (index: number) => {
        const buffer = await sharp(decoded.data.subarray(index * stride, (index + 1) * stride), {raw: {width:frameWidth, height:frameHeight, channels: 4}})
          .flatten({background: "#ffffff"}).resize({width: 1600, height: 1600, fit: "inside", withoutEnlargement: true})
          .webp({quality: 88}).toBuffer();
        return new Promise<string>((resolve, reject) => {
          const stream = cloudinary.uploader.upload_stream({folder: "the1970/website-spin360", resource_type: "image", format: "webp"}, (error, result) => {
            if (error || !result?.secure_url) reject(error || new Error("Cloudinary không trả URL"));
            else { uploaded.push(result.public_id); resolve(result.secure_url); }
          });
          stream.on("error", reject);
          stream.end(buffer);
        });
      };
      for (let i = 0; i < count; i += 3) {
        const results = await Promise.allSettled(Array.from({length: Math.min(3, count - i)}, (_, j) => upload(i + j)));
        for (const result of results) {
          if (result.status === "rejected") throw result.reason;
          frameUrls.push(result.value);
        }
      }
      return { frameUrls, width: frameWidth, height: frameHeight };
    } catch (error) {
      // Failed batch must not leave its successful partial uploads behind.
      await Promise.allSettled(uploaded.map(id => cloudinary.uploader.destroy(id, {resource_type: "image"})));
      if (error instanceof BadRequestException) throw error;
      throw new BadRequestException("Không xử lý được ảnh 360°. Kiểm tra định dạng, kích thước hoặc kết nối Cloudinary.");
    } finally { this.spinUploadBusy = false; }
  }

  @Get()
  @RequirePermissions("website.view")
  list(@Query("q") q?: string, @Query("status") status?: string) {
    return this.service.list({ q, status });
  }

  @Get(":id")
  @RequirePermissions("website.view")
  get(@Param("id") id: string) {
    return this.service.get(id);
  }

  @Post()
  @RequirePermissions("website.edit")
  create(@Body() body: any) {
    return this.service.create(body);
  }

  @Patch(":id")
  @RequirePermissions("website.edit")
  update(@Param("id") id: string, @Body() body: any) {
    return this.service.update(id, body);
  }

  @Delete(":id")
  @RequirePermissions("website.delete")
  remove(@Param("id") id: string) {
    return this.service.remove(id);
  }
}
