import {
  Body,
  Controller,
  Get,
  Patch,
  Post,
  Query,
  Param,
  Req,
  UploadedFile,
  UploadedFiles,
  UseGuards,
  UseInterceptors,
  BadRequestException,
} from "@nestjs/common";
import {
  FileInterceptor,
  FileFieldsInterceptor,
} from "@nestjs/platform-express";
import { Request } from "express";
import { JwtGuard } from "../auth/jwt.guard";
import { PermissionGuard } from "../auth/guards/permission.guard";
import { RequirePermissions } from "../auth/decorators/require-permissions.decorator";
import { InventoryService } from "./inventory.service";

@UseGuards(JwtGuard, PermissionGuard)
@Controller("inventory")
export class InventoryController {
  constructor(private readonly inventoryService: InventoryService) {}

  @Get("summary")
  @RequirePermissions("inventory.view")
  async getInventorySummary(
    @Req() req: Request & { user?: any },
    @Query("branchId") branchId?: string,
  ) {
    return this.inventoryService.getInventorySummary(req.user, branchId);
  }

  @Post("import-stock-report")
  @RequirePermissions("inventory.excel.import")
  @UseInterceptors(FileInterceptor("file"))
  async importStockReport(
    @UploadedFile() file: Express.Multer.File,
    @Req() req: Request & { user?: any },
  ) {
    return this.inventoryService.importStockReport(file, req.user);
  }

  @Post("audit-sapo-file")
  @RequirePermissions("inventory.excel.audit")
  @UseInterceptors(FileInterceptor("file"))
  async auditSapoFile(
    @UploadedFile() file: Express.Multer.File,
    @Req() req: Request & { user?: any },
  ) {
    return this.inventoryService.auditSapoFile(file, req.user);
  }

  @Get()
  @RequirePermissions("inventory.view")
  async getInventory(
    @Req() req: Request & { user?: any },
    @Query("branchId") branchId?: string,
    @Query("productId") productId?: string,
  ) {
    return this.inventoryService.getInventory(req.user, branchId, productId);
  }

  @Get("product-storage-tags")
  @RequirePermissions("inventory.view")
  getProductStorageTags(
    @Query("branchId") branchId: string,
    @Req() req: Request & { user?: any },
  ) {
    return this.inventoryService.getProductStorageTags(branchId, req.user);
  }

  @Patch("product-storage-tags/:productId")
  @RequirePermissions("inventory.adjust")
  updateProductStorageTags(
    @Param("productId") productId: string,
    @Body() body: { branchId?: string; tags?: unknown; previousTags?: unknown },
    @Req() req: Request & { user?: any },
  ) {
    return this.inventoryService.updateProductStorageTags(productId, body, req.user);
  }

  @Post("adjust")
  @RequirePermissions("inventory.adjust")
  async adjustInventory(
    @Body()
    body: {
      variantId: string;
      qty: number;
      type: "IN" | "OUT" | "SET";
      note?: string;
      branchId?: string;
    },
    @Req() req: Request & { user?: any },
  ) {
    return this.inventoryService.adjustInventory(body, req.user);
  }

  @Patch("transfer")
  @RequirePermissions("inventory.transfer")
  async transferInventory(
    @Body()
    body: {
      variantId: string;
      qty: number;
      fromBranchId: string;
      toBranchId: string;
      note?: string;
    },
    @Req() req: Request & { user?: any },
  ) {
    return this.inventoryService.transferInventory(body, req.user);
  }

  @Get("movements/history")
  @RequirePermissions("inventory.logs.view")
  async getInventoryMovements(
    @Query("limit") limit?: string,
    @Query("q") q?: string,
    @Query("keyword") keyword?: string,
    @Query("branchId") branchId?: string,
    @Query("type") type?: string,
    @Query("source") source?: string,
    @Query("status") status?: string,
    @Query("dateFrom") dateFrom?: string,
    @Query("dateTo") dateTo?: string,
    @Req() req?: Request & { user?: any },
  ) {
    const parsedLimit = Number(limit || 100);
    return this.inventoryService.getInventoryMovements(parsedLimit, req?.user, {
      q: q || keyword || "",
      branchId,
      type,
      source,
      status,
      dateFrom,
      dateTo,
    });
  }


  @Get("movements/product/:productId")
  @RequirePermissions("inventory.logs.view")
  async getInventoryMovementsByProduct(
    @Param("productId") productId: string,
    @Query("limit") limit?: string,
    @Req() req?: Request & { user?: any },
  ) {
    const parsedLimit = Number(limit || 120);
    return this.inventoryService.getInventoryMovementsByProduct(
      productId,
      parsedLimit,
      req?.user,
    );
  }

  @Get("movements/actors")
  @RequirePermissions("inventory.logs.view")
  async getInventoryMovementActors(@Req() req?: Request & { user?: any }) {
    return this.inventoryService.getInventoryMovementActors(req?.user);
  }

  @Post("audit-two-sapo-files")
  @RequirePermissions("inventory.excel.audit")
  @UseInterceptors(
    FileFieldsInterceptor([
      { name: "stockReportFile", maxCount: 1 },
      { name: "productFile", maxCount: 1 },
    ]),
  )
  async auditTwoSapoFiles(
    @UploadedFiles()
    files: {
      stockReportFile?: Express.Multer.File[];
      productFile?: Express.Multer.File[];
    },
    @Req() req: any,
  ) {
    const stockReportFile = files?.stockReportFile?.[0];
    const productFile = files?.productFile?.[0];

    if (!stockReportFile || !productFile) {
      throw new BadRequestException("Thiếu file tồn kho hoặc file sản phẩm.");
    }

    return this.inventoryService.auditTwoSapoFiles(
      stockReportFile,
      productFile,
      req.user,
    );
  }
}
