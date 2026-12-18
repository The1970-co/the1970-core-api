import {
  Body, BadRequestException, ConflictException,
  Controller,
  Delete,
  ForbiddenException,
  Get,
  Header,
  Param,
  Patch,
  Post,
  Query,
  Req,
  UseGuards,
} from "@nestjs/common";
import { Request } from "express";
import { OrderStatus, PaymentStatus } from "@prisma/client";
import { JwtGuard } from "../auth/jwt.guard";
import { PermissionGuard } from "../auth/guards/permission.guard";
import { RequirePermissions } from "../auth/decorators/require-permissions.decorator";
import { PrismaService } from "../prisma/prisma.service";
import { posPayosBankBin } from "./pos-payos.service";
import { OrderService } from "./order.service";
import { UpdateOrderStatusDto } from "./dto/update-order-status.dto";

@UseGuards(JwtGuard, PermissionGuard)
@Controller("orders")
export class OrderController {
  constructor(private readonly orderService: OrderService, private readonly appearanceDb: PrismaService) {}

  private getPermissionKeys(user?: any) {
    const keys = new Set<string>();

    const addKeys = (items?: any[]) => {
      if (!Array.isArray(items)) return;
      items.forEach((item) => {
        const key = String(item || "").trim();
        if (key) keys.add(key);
      });
    };

    addKeys(user?.permissions);
    addKeys(user?.permissionKeys);

    if (Array.isArray(user?.branchPermissions)) {
      user.branchPermissions.forEach((row: any) => addKeys(row?.permissionKeys));
    }

    return keys;
  }

  private hasPermission(user: any, permission: string) {
    const role = String(user?.role || "").toLowerCase();
    const roles = Array.isArray(user?.roles)
      ? user.roles.map((item: any) => String(item || "").toLowerCase())
      : [];

    if (role === "owner" || role === "admin" || roles.includes("owner") || roles.includes("admin")) {
      return true;
    }

    const keys = this.getPermissionKeys(user);
    return keys.has("*") || keys.has(permission);
  }

  private assertPermission(user: any, permission: string) {
    if (!this.hasPermission(user, permission)) {
      throw new ForbiddenException("Bạn không có quyền thực hiện thao tác này");
    }
  }

  private permissionForOrderStatus(status?: OrderStatus | string | null) {
    const next = String(status || "").trim().toUpperCase();

    if (next === "CANCELLED") return "orders.cancel";
    if (next === "APPROVED") return "orders.approve";
    if (next === "PACKING" || next === "SHIPPED" || next === "COMPLETED") {
      return "orders.pack_ship";
    }

    return "orders.edit";
  }

  @Post()
  @RequirePermissions("orders.create")
  async createOrder(
    @Body() body: any,
    @Req() req: Request & { user?: any }
  ) {
    // Không dùng CreateOrderDto tại đây vì ValidationPipe whitelist
    // đang loại các field shippingSnapshot mở rộng như:
    // shippingProvince, shippingDistrict, shippingWard,
    // shippingGhnDistrictId, shippingGhnWardCode...
    // OrderService vẫn chịu trách nhiệm validate nghiệp vụ.
    await this.checkPosQr(req.user,body);
    return this.orderService.createOrder(body, req.user);
  }

  @Get()
  async getOrders(
    @Req() req: Request & { user?: any },
    @Query("page") page?: string,
    @Query("pageSize") pageSize?: string,
    @Query("q") q?: string,
    @Query("branchId") branchId?: string,
    @Query("orderStatus") orderStatus?: string,
    @Query("paymentStatus") paymentStatus?: string,
    @Query("dateFrom") dateFrom?: string,
    @Query("dateTo") dateTo?: string,
    @Query("datePreset") datePreset?: string,
    @Query("codReconciliationStatus") codReconciliationStatus?: string,
    @Query("codReconciliation") codReconciliation?: string,
    @Query("codReconciliationFilter") codReconciliationFilter?: string,
    @Query("createdByStaffIds") createdByStaffIds?: string,
    @Query("createdByStaffNames") createdByStaffNames?: string,
    @Query("quickStatus") quickStatus?: string,
    @Query("branchIds") branchIds?: string,
    @Query("orderStatuses") orderStatuses?: string,
    @Query("paymentStatuses") paymentStatuses?: string,
    @Query("paymentSourceIds") paymentSourceIds?: string,
    @Query("fulfillmentStatuses") fulfillmentStatuses?: string,
    @Query("deliveryStatuses") deliveryStatuses?: string,
    @Query("salesChannels") salesChannels?: string,
    @Query("shippingModes") shippingModes?: string,
    @Query("shippingPartners") shippingPartners?: string,
    @Query("trackingStatuses") trackingStatuses?: string,
    @Query("codStatuses") codStatuses?: string,
    @Query("amountDueStatuses") amountDueStatuses?: string,
    @Query("exchangeReturnStatus") exchangeReturnStatus?: string,
    @Query("itemCountStatuses") itemCountStatuses?: string,
    @Query("productSkus") productSkus?: string,
    @Query("assignedStaffNames") assignedStaffNames?: string,
    @Query("exportMode") exportMode?: string
  ) {
    return this.orderService.getOrders(
      {
        page: Number(page || 1),
        pageSize: Number(pageSize || 50),
        q: q || "",
        branchId: branchId || "",
        orderStatus: orderStatus || "",
        paymentStatus: paymentStatus || "",
        dateFrom: dateFrom || "",
        dateTo: dateTo || "",
        datePreset: datePreset || "",
        codReconciliationStatus:
          codReconciliationStatus ||
          codReconciliation ||
          codReconciliationFilter ||
          "",
        createdByStaffIds: createdByStaffIds || "",
        createdByStaffNames: createdByStaffNames || "",
        quickStatus: quickStatus || "",
        branchIds: branchIds || "",
        orderStatuses: orderStatuses || "",
        paymentStatuses: paymentStatuses || "",
        paymentSourceIds: paymentSourceIds || "",
        fulfillmentStatuses: fulfillmentStatuses || "",
        deliveryStatuses: deliveryStatuses || "",
        salesChannels: salesChannels || "",
        shippingModes: shippingModes || "",
        shippingPartners: shippingPartners || "",
        trackingStatuses: trackingStatuses || "",
        codStatuses: codStatuses || "",
        amountDueStatuses: amountDueStatuses || "",
        exchangeReturnStatus: exchangeReturnStatus || "",
        itemCountStatuses: itemCountStatuses || "",
        productSkus: productSkus || "",
        assignedStaffNames: assignedStaffNames || "",
        exportMode: ["1", "true", "yes"].includes(String(exportMode || "").toLowerCase()),
      },
      req.user
    );
  }

  @Get("filter-options")
  async getOrderFilterOptions(@Req() req: Request & { user?: any }) {
    return this.orderService.getOrderFilterOptions(req.user);
  }

  @Get("quick-status-counts")
  async getQuickStatusCounts(
    @Req() req: Request & { user?: any },
    @Query("branchId") branchId?: string,
    @Query("dateFrom") dateFrom?: string,
    @Query("dateTo") dateTo?: string
  ) {
    return this.orderService.getQuickStatusCounts(
      {
        branchId: branchId || "",
        dateFrom: dateFrom || "",
        dateTo: dateTo || "",
      },
      req.user
    );
  }


  @Get("assignable-staff")
  async getAssignableStaffForOrders(@Req() req: Request & { user?: any }) {
    return this.orderService.getAssignableStaffForOrders(req.user);
  }

  @Get("pos-bank-accounts")
  @Header("Cache-Control","no-store, private")
  async getPosBankAccounts(@Req() req:Request & {user?:any}) {
    if(this.canSeeAllQr(req.user)) return this.orderService.getPosBankAccounts();
    const assigned=await this.staffQr(req.user);
    return assigned?.accounts || [];
  }

  @Patch("pos-bank-accounts")
  async savePosBankAccounts(
    @Body() body: any,
    @Req() req: Request & { user?: any },
  ) {
    this.assertPayosAdmin(req.user);
    this.assertPermission(req.user, "settings.edit");
    const items=Array.isArray(body)?body:body?.items;
    if(!Array.isArray(items)) throw new BadRequestException("Danh sách tài khoản không hợp lệ.");
    const keys=items.map(a=>this.qrKey(a));
    if(new Set(keys).size!==keys.length) throw new BadRequestException("Trùng ngân hàng và số tài khoản.");
    const existing=(await this.orderService.getPosBankAccounts()).map(a=>this.qrKey(a));
    const assigned=await this.posDefaults();
    if(assigned.some(r=>r.allowed.some(k=>existing.includes(k)&&!keys.includes(k))))
      throw new BadRequestException("Bỏ gán tài khoản ở các chi nhánh trước khi xóa hoặc đổi số tài khoản.");
    return this.orderService.savePosBankAccounts(body);
  }

  private canSeeAllQr(user:any) {
    return [user?.role,...(Array.isArray(user?.roles)?user.roles:[])].some(role=>
      ["admin","owner"].includes(String(role||"").trim().toLowerCase()));
  }

  private qrKey(a:any) {
    return posPayosBankBin(a)+":"+String(a.accountNumber||"").replace(/\s/g,"");
  }

  private async staffQr(user:any) {
    const branchId=user?.branchId;
    if(!branchId) return null;
    const all=await this.orderService.getPosBankAccounts();
    const assigned=(await this.posDefaults(all)).find(r=>r.branchId===branchId);
    if(!assigned) return null;
    const accounts=all.filter(a=>
      a.isActive===true && assigned.allowed.includes(this.qrKey(a)));
    return {assigned,accounts};
  }

  private async checkPosQr(user:any,order:any,requested?:string) {
    if(this.canSeeAllQr(user)) return;
    const rows=(Array.isArray(order?.payments)?order.payments:[]).filter((p:any)=>
      p?.qrAccountId || p?.qrBankBin || p?.qrAccountNumber);
    if(requested===undefined && !rows.length) return;
    const link=await this.staffQr(user);
    if(!link || (order?.branchId && order.branchId!==user.branchId) ||
       (requested!==undefined && !link.accounts.some(a=>String(a.id)===requested)) ||
       rows.some((p:any)=>!link.accounts.some(a=>String(a.id)===p.qrAccountId &&
         posPayosBankBin(a)===p.qrBankBin &&
         String(a.accountNumber).replace(/\s/g,"")===String(p.qrAccountNumber||"").replace(/\s/g,""))))
      throw new ForbiddenException("Tài khoản QR không thuộc chi nhánh. Hãy tải lại POS.");
  }

  private assertPayosAdmin(user:any) {
    const roles=[user?.role,...(Array.isArray(user?.roles)?user.roles:[])].map(r=>String(r||"").toLowerCase());
    if(!roles.some(r=>r==="owner"||r==="admin"))throw new ForbiddenException("Chỉ Owner/Admin được cấu hình kênh payOS.");
  }

  @Get("pos-payos/channels")
  @Header("Cache-Control", "no-store, private")
  @RequirePermissions("settings.edit")
  posPayosChannels(@Req() req: Request & {user?:any}) { this.assertPayosAdmin(req.user);return this.orderService.posPayosChannels(); }

  @Post("pos-payos/channels")
  @Header("Cache-Control", "no-store, private")
  @RequirePermissions("settings.edit")
  posPayosAddChannel(@Body() body:any,@Req() req: Request & {user?:any}) { this.assertPayosAdmin(req.user);return this.orderService.posPayosAddChannel(body); }

  private posDefaultsReady?: Promise<void>;

  private ensurePosDefaults() {
    return this.posDefaultsReady ??= this.appearanceDb.$executeRawUnsafe(
      `CREATE TABLE IF NOT EXISTS "PosPayosBranchDefault" (
         "branchId" TEXT PRIMARY KEY, "accountId" TEXT NOT NULL,
         "bin" TEXT NOT NULL, "accountNumber" TEXT NOT NULL,
         "revision" INTEGER NOT NULL DEFAULT 1
       )`
    ).then(async()=>{
      await this.appearanceDb.$executeRawUnsafe(
        `ALTER TABLE "PosPayosBranchDefault" ADD COLUMN IF NOT EXISTS "allowed" TEXT[]`);
    }).catch(error=>{this.posDefaultsReady=undefined;throw error;});
  }

  private async posDefaults(knownAccounts?:any[]) {
    await this.ensurePosDefaults();
    const rows=await this.appearanceDb.$queryRaw<Array<{branchId:string;accountId:string;bin:string;accountNumber:string;revision:number;allowed:string[]|null}>>`
      SELECT "branchId","accountId","bin","accountNumber","revision","allowed" FROM "PosPayosBranchDefault"`;
    const accounts=knownAccounts??await this.orderService.getPosBankAccounts();
    return rows.map(row=>{
      const key=row.bin+":"+row.accountNumber;
      const allowed=row.allowed??(row.accountId?[key]:[]);
      const account=accounts.find(a=>a.isActive===true && this.qrKey(a)===key);
      return {...row,allowed,accountId:account && allowed.includes(key)?String(account.id):""};
    });
  }

  @Get("pos-payos/access")
  @Header("Cache-Control","no-store, private")
  @RequirePermissions("settings.edit")
  async qrAccess(@Req() req:Request & {user?:any}) {
    this.assertPayosAdmin(req.user);
    const accounts=await this.orderService.getPosBankAccounts();
    return {defaults:await this.posDefaults(accounts),accounts:accounts.filter(a=>a.isActive===true).map(a=>({
      ...a,bin:posPayosBankBin(a),key:this.qrKey(a)
    }))};
  }

  @Post("pos-payos/access")
  @Header("Cache-Control","no-store, private")
  @RequirePermissions("settings.edit")
  async saveQrAccess(@Body() body:any,@Req() req:Request & {user?:any}) {
    this.assertPayosAdmin(req.user);
    const {branchId,allowed,primary,revision}=body||{};
    if(typeof branchId!=="string" || !branchId || typeof primary!=="string" ||
       !Number.isSafeInteger(revision) || revision<0 || !Array.isArray(allowed) ||
       allowed.some(k=>typeof k!=="string") || new Set(allowed).size!==allowed.length ||
       (allowed.length ? !allowed.includes(primary) : primary!==""))
      throw new BadRequestException("Hãy chọn một tài khoản mặc định trong danh sách được phép.");
    const branch=await this.appearanceDb.branch.findUnique({where:{id:branchId}});
    if(!branch?.isActive) throw new BadRequestException("Chi nhánh không hoạt động.");
    await this.ensurePosDefaults();
    await this.orderService.getPosBankAccounts();
    return this.appearanceDb.$transaction(async tx=>{
      await tx.$executeRawUnsafe('LOCK TABLE "PosBankAccount" IN SHARE MODE');
      const accounts=(await this.orderService.getPosBankAccounts(tx)).filter(a=>a.isActive===true);
      if(allowed.some(k=>!/^\d{6}:.+$/.test(k) || accounts.filter(a=>this.qrKey(a)===k).length!==1))
        throw new BadRequestException("Tài khoản thiếu mã BIN, trùng hoặc đã thay đổi. Kiểm tra lại danh sách.");
      const account=accounts.find(a=>this.qrKey(a)===primary);
      const id=String(account?.id||""),bin=account?posPayosBankBin(account):"";
      const number=String(account?.accountNumber||"").replace(/\s/g,"");
      const keys=JSON.stringify(allowed);
      const changed=revision===0
        ? await tx.$executeRaw`
          INSERT INTO "PosPayosBranchDefault" ("branchId","accountId","bin","accountNumber","allowed")
          VALUES (${branchId},${id},${bin},${number},ARRAY(SELECT jsonb_array_elements_text(${keys}::jsonb)))
          ON CONFLICT ("branchId") DO NOTHING`
        : await tx.$executeRaw`
          UPDATE "PosPayosBranchDefault" SET "accountId"=${id},"bin"=${bin},"accountNumber"=${number},
            "allowed"=ARRAY(SELECT jsonb_array_elements_text(${keys}::jsonb)),"revision"="revision"+1
          WHERE "branchId"=${branchId} AND "revision"=${revision}`;
      if(!changed) throw new ConflictException("Cấu hình đã đổi trên máy khác. Hãy tải lại.");
      return {branchId,accountId:id,bin,accountNumber:number,allowed,revision:revision+1};
    });
  }

  @Get("pos-payos/active")
  @Header("Cache-Control", "no-store, private")
  @RequirePermissions("orders.create")
  async posPayosActive(@Req() req: Request & {user?:any}) {
    const config=await this.orderService.posPayosActive(req.user);
    if(this.canSeeAllQr(req.user)) return {...config,branchDefaults:await this.posDefaults(),allQr:true};
    const link=await this.staffQr(req.user);
    const accounts=link?.accounts||[];
    const qrAccounts=config.qrAccounts.filter(a=>accounts.some(b=>String(b.id)===a.id &&
      this.qrKey(b)===a.bin+":"+a.accountNumber));
    const assigned=link?.assigned;
    return {...config,allQr:false,qrAccounts,
      branchDefaults:assigned?[{...assigned,allowed:accounts.map(a=>this.qrKey(a))}]:[],staffAccounts:accounts};
  }

  @Post("pos-payos/start")
  @RequirePermissions("orders.create")
  async posPayosStart(@Body() body:any,@Req() req: Request & {user?:any}) {
    await this.checkPosQr(req.user,body?.order,String(body?.qrAccountId||""));
    const current=(await this.posDefaults()).find(r=>r.branchId===body?.order?.branchId);
    if((body?.branchRevision??0)!==(current?.revision??0))
      throw new ConflictException("Tài khoản chi nhánh đã thay đổi. Kiểm tra lại QR trước khi tiếp tục.");
    return this.orderService.posPayosStart(body,req.user);
  }

  @Get("pos-payos/:code/status")
  @Header("Cache-Control", "no-store, private")
  @RequirePermissions("orders.create")
  posPayosStatus(@Param("code") code:string,@Req() req: Request & { user?: any }) { return this.orderService.posPayosStatus(Number(code),req.user); }

  @Post("pos-payos/:code/retry")
  @RequirePermissions("orders.create")
  posPayosRetry(@Param("code") code:string,@Req() req: Request & { user?: any }) { return this.orderService.posPayosStatus(Number(code),req.user,true); }

  @Post("pos-payos/:code/cancel")
  @RequirePermissions("orders.create")
  posPayosCancel(@Param("code") code:string,@Req() req: Request & { user?: any }) { return this.orderService.posPayosCancel(Number(code),req.user); }

  @Post("pos-payos/:code/finalize")
  @RequirePermissions("orders.create")
  posPayosFinalize(@Param("code") code:string,@Req() req: Request & { user?: any }) { return this.orderService.posPayosFinalize(Number(code),req.user); }

  @Post("pos-payos/:code/ack")
  @RequirePermissions("orders.create")
  posPayosAck(@Param("code") code:string,@Req() req: Request & { user?: any }) { return this.orderService.posPayosAcknowledge(Number(code),req.user); }

  private appearanceReady?: Promise<void>;

  private initAppearance() {
    return this.appearanceReady ??= (async () => {
      await this.appearanceDb.$executeRawUnsafe(
        `CREATE TABLE IF NOT EXISTS "AdminAppearance" (
          id INTEGER PRIMARY KEY, config JSONB NOT NULL, version INTEGER NOT NULL
        )`
      );
      await this.appearanceDb.$executeRawUnsafe(
        `INSERT INTO "AdminAppearance" VALUES (1,'{}',0) ON CONFLICT (id) DO NOTHING`
      );
    })().catch(error=>{this.appearanceReady=undefined;throw error;});
  }

  @Get("admin/appearance")
  @Header("Cache-Control","no-store, private")
  async getAppearance() {
    await this.initAppearance();
    const rows=await this.appearanceDb.$queryRaw<Array<{version:number;config:unknown}>>`
      SELECT version,config FROM "AdminAppearance" WHERE id=1`;
    return rows[0];
  }

  @Post("admin/appearance")
  async saveAppearance(@Req() req: Request & {user?:any}, @Body() body:any) {
    const u=req.user;
    const roles=[u?.role,...(Array.isArray(u?.roles)?u.roles:[])];
    if(!roles.some(role=>typeof role==="string" && role.toLowerCase()==="admin"))
      throw new ForbiddenException("Chỉ Admin được chỉnh màu.");
    const config=body?.config;
    const invalid=()=>new BadRequestException("Cấu hình màu không hợp lệ.");
    if(!Number.isSafeInteger(body?.version) || !config || typeof config!=="object" || Array.isArray(config)) throw invalid();
    const json=JSON.stringify(config);
    if(json.length>80000) throw invalid();
    for(const path of Object.keys(config)){
      const palette=config[path];
      if((path!=="*" && !path.startsWith("/")) || !palette || typeof palette!=="object" || Array.isArray(palette)) throw invalid();
      for(const [name,value] of Object.entries(palette)){
        if(!["top","page","panel","nav","accent","pos"].includes(name) ||
           typeof value!=="string" || !/^#[0-9a-f]{6}$/i.test(value)) throw invalid();
      }
    }
    await this.initAppearance();
    const changed=await this.appearanceDb.$executeRaw`
      UPDATE "AdminAppearance" SET config=${json}::jsonb, version=version+1
      WHERE id=1 AND version=${body.version}`;
    if(!changed) throw new ConflictException("Cấu hình đã thay đổi.");
    return {version:body.version+1};
  }

  @Get(":id")
  async getOrderById(
    @Param("id") id: string,
    @Req() req: Request & { user?: any }
  ) {
    return this.orderService.getOrderById(id, req.user);
  }


  @Patch(":id/assign-staff")
  @RequirePermissions("orders.edit")
  async assignStaffToOrder(
    @Param("id") id: string,
    @Body() body: { assignedStaffId?: string | null },
    @Req() req: Request & { user?: any }
  ) {
    return this.orderService.assignStaffToOrder(
      id,
      body.assignedStaffId || null,
      req.user
    );
  }

  @Patch(":id")
  @RequirePermissions("orders.edit")
  async updateOrder(
    @Param("id") id: string,
    @Body() body: any,
    @Req() req: Request & { user?: any }
  ) {
    return this.orderService.updateOrder(id, body, req.user);
  }



  @Delete(":id")
  @RequirePermissions("orders.delete")
  async deleteOrder(
    @Param("id") id: string,
    @Req() req: Request & { user?: any }
  ) {
    return this.orderService.deleteOrder(id, req.user);
  }

  @Patch(":id/status")
  async updateOrderStatus(
    @Param("id") id: string,
    @Body() body: UpdateOrderStatusDto,
    @Req() req: Request & { user?: any }
  ) {
    this.assertPermission(req.user, this.permissionForOrderStatus(body.status));
    return this.orderService.updateOrderStatus(id, body.status, req.user);
  }

  @Patch(":id/payment-status")
  @RequirePermissions("orders.pay")
  async updatePaymentStatus(
    @Param("id") id: string,
    @Body() body: { paymentStatus: PaymentStatus },
    @Req() req: Request & { user?: any }
  ) {
    return this.orderService.updatePaymentStatus(
      id,
      body.paymentStatus,
      req.user
    );
  }

  @Post(":id/ship")
  @RequirePermissions("orders.pack_ship")
  async shipOrder(
    @Param("id") id: string,
    @Body() body: { weight: number; shippingFee?: number; note?: string },
    @Req() req: Request & { user?: any }
  ) {
    return this.orderService.shipOrder(id, body, req.user);
  }

  @Get("inventory-movements/history")
  @RequirePermissions("inventory.logs.view")
  async getInventoryMovements(
    @Query("limit") limit?: string,
    @Req() req?: Request & { user?: any }
  ) {
    const parsedLimit = Number(limit || 100);
    return this.orderService.getInventoryMovements(parsedLimit, req?.user);
  }
}
