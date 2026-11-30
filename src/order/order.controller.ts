import {
  Body,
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
import { OrderService } from "./order.service";
import { UpdateOrderStatusDto } from "./dto/update-order-status.dto";

@UseGuards(JwtGuard, PermissionGuard)
@Controller("orders")
export class OrderController {
  constructor(private readonly orderService: OrderService) {}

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
  async getPosBankAccounts() {
    return this.orderService.getPosBankAccounts();
  }

  @Patch("pos-bank-accounts")
  async savePosBankAccounts(
    @Body() body: any,
    @Req() req: Request & { user?: any },
  ) {
    this.assertPermission(req.user, "settings.edit");
    return this.orderService.savePosBankAccounts(body);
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

  @Get("pos-payos/active")
  @Header("Cache-Control", "no-store, private")
  @RequirePermissions("orders.create")
  posPayosActive(@Req() req: Request & { user?: any }) { return this.orderService.posPayosActive(req.user); }

  @Post("pos-payos/start")
  @RequirePermissions("orders.create")
  posPayosStart(@Body() body:any,@Req() req: Request & { user?: any }) { return this.orderService.posPayosStart(body,req.user); }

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
