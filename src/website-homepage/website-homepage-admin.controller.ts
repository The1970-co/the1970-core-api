import {
  Body,
  BadRequestException,
  BadGatewayException,
  UploadedFile,
  UseInterceptors,
  Controller,
  Get,
  Patch,
  Param,
  Post,
  Query,
  UseGuards,
} from "@nestjs/common";
import { FileInterceptor } from "@nestjs/platform-express";
import cloudinary from "../utils/cloudinary";
import { JwtGuard } from "../auth/jwt.guard";
import { PermissionGuard } from "../auth/guards/permission.guard";
import { RequirePermissions } from "../auth/decorators/require-permissions.decorator";
import { WebsiteHomepageService } from "./website-homepage.service";

@UseGuards(JwtGuard, PermissionGuard)
@Controller("website/homepage")
export class WebsiteHomepageAdminController {
  constructor(private readonly service: WebsiteHomepageService) {}

  @Post("upload-video")
  @RequirePermissions("website.edit", "website.image.upload")
  @UseInterceptors(FileInterceptor("file", { limits: { fileSize: 50 * 1024 * 1024, files: 1 } }))
  async uploadVideo(@UploadedFile() file: Express.Multer.File) {
    if (!file?.buffer?.length || !["video/mp4", "video/webm", "image/gif"].includes(file.mimetype)) {
      throw new BadRequestException("Chỉ hỗ trợ MP4, WebM hoặc GIF (tối đa 50 MB).");
    }
    // Check container signatures before sending to the existing media provider.
    const b = file.buffer;
    const mp4 = b.length >= 12 && b.subarray(4, 8).toString("ascii") === "ftyp";
    const webm = b.length >= 4 && b.subarray(0, 4).equals(Buffer.from([0x1a, 0x45, 0xdf, 0xa3]));
    const gif = file.mimetype === "image/gif";
    const gifSignature = ["GIF87a", "GIF89a"].includes(b.subarray(0, 6).toString("ascii"));
    if (!(gif ? gifSignature : file.mimetype === "video/mp4" ? mp4 : webm)) {
      throw new BadRequestException("File media không hợp lệ.");
    }
    try {
      const result = await new Promise<{ secure_url: string }>((resolve, reject) => {
        const stream = cloudinary.uploader.upload_stream({ folder: "the1970/homepage", resource_type: gif ? "image" : "video", allowed_formats: gif ? ["gif"] : ["mp4", "webm"], timeout: 120000 }, (error, result) => {
          if (error || !result?.secure_url) reject(error || new Error("Missing video URL"));
          else resolve(result);
        });
        stream.on("error", reject);
        stream.end(b);
      });
      return { success: true, url: result.secure_url };
    } catch {
      throw new BadGatewayException("Không tải được media lên Cloudinary. Kiểm tra dung lượng và cấu hình lưu trữ.");
    }
  }

  @Get("landing")
  @RequirePermissions("website.view")
  listLanding(){return this.service.listLanding();}
  @Post("landing")
  @RequirePermissions("website.edit")
  createLanding(@Body() body:any){return this.service.createLanding(String(body?.slug||""),String(body?.title||""));}
  @Get("landing/:slug")
  @RequirePermissions("website.view")
  getLanding(@Param("slug") slug:string){return this.service.getLanding(slug);}
  @Patch("landing/:slug")
  @RequirePermissions("website.edit")
  saveLanding(@Param("slug") slug:string,@Body() body:any){return this.service.saveLanding(slug,body?.config);}
  @Post("landing/:slug/publish")
  @RequirePermissions("website.publish", "website.edit")
  publishLanding(@Param("slug") slug:string){return this.service.publishLanding(slug);}
  @Patch("detail")
  @RequirePermissions("website.edit")
  saveDetail(@Query("market") market:string|undefined,@Body() body:any){return this.service.saveDetail(market,body?.config);}
  @Post("detail/publish")
  @RequirePermissions("website.publish", "website.edit")
  publishDetail(@Query("market") market:string|undefined,@Body() body:any){return this.service.saveDetail(market,body?.config,true);}
  @Get()
  @RequirePermissions("website.view")
  get(@Query("market") market?: string) {
    return this.service.getAdmin(market);
  }

  @Patch()
  @RequirePermissions("website.edit")
  save(@Query("market") market: string | undefined, @Body() body: any) {
    return this.service.saveDraft(market, body?.config ?? body);
  }

  @Post("publish")
  @RequirePermissions("website.publish")
  publish(@Query("market") market?: string) {
    return this.service.publish(market);
  }
}
