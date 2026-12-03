import { BadRequestException, Body, Controller, Get, Post, UseGuards } from "@nestjs/common";
import { randomUUID } from "node:crypto";
import type { Prisma } from "@prisma/client";
import { JwtGuard } from "../auth/jwt.guard";
import { PermissionGuard } from "../auth/guards/permission.guard";
import { RequirePermissions } from "../auth/decorators/require-permissions.decorator";
import { PrismaService } from "../prisma/prisma.service";
import { cleanSizeGuide, type SizeTemplate } from "./size-guide";

const PREFIX = "WEBSITE_SIZE_TEMPLATE:";
@UseGuards(JwtGuard, PermissionGuard)
@Controller("website/size-templates")
export class WebsiteSizeTemplatesController {
  constructor(private readonly prisma: PrismaService) {}
  @Get()
  @RequirePermissions("website.view")
  async list(): Promise<SizeTemplate[]> {
    const rows = await this.prisma.systemSetting.findMany({where:{key:{startsWith:PREFIX}},orderBy:{createdAt:"desc"},take:500,select:{key:true,value:true}});
    return rows.flatMap(row=>{
      try { const v=row.value as {name?:unknown;guide?:unknown};if(typeof v?.name!=="string")return [];return [{id:row.key.slice(PREFIX.length),name:v.name,guide:cleanSizeGuide(v.guide)}]; } catch { return []; }
    });
  }
  @Post()
  @RequirePermissions("website.edit")
  async create(@Body() body: unknown): Promise<SizeTemplate> {
    const input=body as {name?:unknown;guide?:unknown}|null;
    const name=typeof input?.name==="string"?input.name.trim():"";
    if(!name||name.length>120) throw new BadRequestException("Nhập tên bảng mẫu (tối đa 120 ký tự).");
    let guide: ReturnType<typeof cleanSizeGuide>;
    try { guide=cleanSizeGuide(input?.guide); } catch(error) { throw new BadRequestException(error instanceof Error?error.message:"Bảng size không hợp lệ."); }
    const id=randomUUID();
    await this.prisma.systemSetting.create({data:{key:PREFIX+id,value:{name,guide} as unknown as Prisma.InputJsonValue,note:"Reusable website size guide"}});
    return {id,name,guide};
  }
}
