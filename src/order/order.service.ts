import {
  BadRequestException,
  ForbiddenException,
  Injectable,
  NotFoundException,
  OnModuleInit,
} from "@nestjs/common";
import {
  FulfillmentStatus,
  InventoryMovementType,
  OrderStatus,
  PaymentStatus,
  Prisma,
  PrismaClient,
  SalesChannel,
} from "@prisma/client";
import { PrismaService } from "../prisma/prisma.service";
import { ShipmentService } from "../shipment/shipment.service";
import { PromotionsService } from "../promotions/promotions.service";
import { PromotionEngineService } from "../promotions/promotion-engine.service";
import { MobilePushService } from "../mobile-push/mobile-push.service";
import { PosPayosService, PosPayosRecord, posPayosEnabled, posPayosSourceAllowed, posPayosBankBin, posPayosAccountAllowed } from "./pos-payos.service";

type TxClient = Omit<
  PrismaClient,
  "$connect" | "$disconnect" | "$on" | "$transaction" | "$use" | "$extends"
>;

type CreateOrderMode = "draft" | "approve" | "ship";

type GetOrdersParams = {
  page?: number;
  pageSize?: number;
  q?: string;
  branchId?: string;
  orderStatus?: string;
  paymentStatus?: string;
  dateFrom?: string;
  dateTo?: string;
  datePreset?: "today" | "yesterday" | "7d" | "30d" | string;
  /**
   * Bộ lọc đối soát COD dùng cho danh sách đơn hàng.
   * Hỗ trợ: RECONCILED, NOT_RECONCILED, MISMATCH, NOT_FOUND, SAVED.
   * Có thể truyền nhiều giá trị dạng comma-separated.
   */
  codReconciliationStatus?: string;
  /** Danh sách ID/tên nhân viên tạo đơn, phân tách bằng dấu | hoặc dấu phẩy. */
  createdByStaffIds?: string;
  createdByStaffNames?: string;
  quickStatus?: string;
  branchIds?: string;
  orderStatuses?: string;
  paymentStatuses?: string;
  paymentSourceIds?: string;
  fulfillmentStatuses?: string;
  deliveryStatuses?: string;
  salesChannels?: string;
  shippingModes?: string;
  shippingPartners?: string;
  trackingStatuses?: string;
  codStatuses?: string;
  amountDueStatuses?: string;
  exchangeReturnStatus?: string;
  itemCountStatuses?: string;
  productSkus?: string;
  assignedStaffNames?: string;
  exportMode?: boolean;
};

@Injectable()
export class OrderService implements OnModuleInit {
  private orderListIndexesReady = false;

  constructor(
    private readonly prisma: PrismaService,
    private readonly shipmentService: ShipmentService,
    private readonly promotionsService: PromotionsService,
    private readonly promotionEngine: PromotionEngineService,
    private readonly mobilePushService: MobilePushService
  ) { }

  onModuleInit() {
    void this.ensureOrderListPerformanceIndexes();
  }

  private async ensureOrderListPerformanceIndexes() {
    if (this.orderListIndexesReady) return;
    this.orderListIndexesReady = true;

    const statements = [
      `CREATE EXTENSION IF NOT EXISTS pg_trgm`,
      `CREATE INDEX IF NOT EXISTS "Order_createdAt_desc_idx" ON "Order" ("createdAt" DESC)`,
      `CREATE INDEX IF NOT EXISTS "Order_branchId_createdAt_desc_idx" ON "Order" ("branchId", "createdAt" DESC)`,
      `CREATE INDEX IF NOT EXISTS "Order_status_createdAt_desc_idx" ON "Order" ("status", "createdAt" DESC)`,
      `CREATE INDEX IF NOT EXISTS "Order_paymentStatus_createdAt_desc_idx" ON "Order" ("paymentStatus", "createdAt" DESC)`,
      `CREATE INDEX IF NOT EXISTS "Order_orderCode_idx" ON "Order" ("orderCode")`,
      `CREATE INDEX IF NOT EXISTS "Order_customerPhone_idx" ON "Order" ("customerPhone")`,
      `CREATE INDEX IF NOT EXISTS "Order_shippingPhone_idx" ON "Order" ("shippingPhone")`,
      `CREATE INDEX IF NOT EXISTS "Order_createdByStaffName_trgm_idx" ON "Order" USING GIN ("createdByStaffName" gin_trgm_ops)`,
      `CREATE INDEX IF NOT EXISTS "Order_customerName_trgm_idx" ON "Order" USING GIN ("customerName" gin_trgm_ops)`,
      `CREATE INDEX IF NOT EXISTS "Order_shippingAddressLine1_trgm_idx" ON "Order" USING GIN ("shippingAddressLine1" gin_trgm_ops)`,
      `CREATE INDEX IF NOT EXISTS "Shipment_trackingCode_idx" ON "Shipment" ("trackingCode")`,
      `CREATE INDEX IF NOT EXISTS "Shipment_trackingCode_trgm_idx" ON "Shipment" USING GIN ("trackingCode" gin_trgm_ops)`,
      `CREATE INDEX IF NOT EXISTS "Shipment_carrier_idx" ON "Shipment" ("carrier")`,
      `CREATE INDEX IF NOT EXISTS "OrderItem_orderId_idx" ON "OrderItem" ("orderId")`,
      `CREATE INDEX IF NOT EXISTS "OrderItem_sku_idx" ON "OrderItem" ("sku")`,
      `CREATE INDEX IF NOT EXISTS "OrderItem_sku_trgm_idx" ON "OrderItem" USING GIN ("sku" gin_trgm_ops)`,
      `CREATE INDEX IF NOT EXISTS "OrderItem_productName_trgm_idx" ON "OrderItem" USING GIN ("productName" gin_trgm_ops)`,
      `CREATE INDEX IF NOT EXISTS "Payment_orderId_idx" ON "Payment" ("orderId")`,
    ];

    for (const sql of statements) {
      try {
        await this.prisma.$executeRawUnsafe(sql);
      } catch (error) {
        // Không được làm chết app vì index phụ. Build/deploy vẫn phải an toàn.
        console.warn("[ORDERS_LIST_INDEX_SKIP]", sql, error instanceof Error ? error.message : error);
      }
    }
  }


  private async ensurePosBankAccountTable() {
    await this.prisma.$executeRawUnsafe(`
      CREATE TABLE IF NOT EXISTS "PosBankAccount" (
        "id" TEXT PRIMARY KEY,
        "slot" INTEGER NOT NULL UNIQUE,
        "label" TEXT NOT NULL,
        "bankCode" TEXT NOT NULL,
        "bankName" TEXT,
        "accountNumber" TEXT NOT NULL,
        "accountName" TEXT NOT NULL,
        "isActive" BOOLEAN NOT NULL DEFAULT TRUE,
        "sortOrder" INTEGER NOT NULL DEFAULT 0,
        "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
        "updatedAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP
      )
    `);
  }

  async getPosBankAccounts(db: Prisma.TransactionClient = this.prisma) {
    if(db === this.prisma) await this.ensurePosBankAccountTable();

    const rows = await db.$queryRawUnsafe<any[]>(`
      SELECT
        "id", "slot", "label", "bankCode", "bankName",
        "accountNumber", "accountName", "isActive", "sortOrder"
      FROM "PosBankAccount"
      ORDER BY "sortOrder" ASC, "slot" ASC
    `);

    return Array.isArray(rows) ? rows : [];
  }

  async savePosBankAccounts(input: any) {
    await this.ensurePosBankAccountTable();

    const rawItems = Array.isArray(input) ? input : input?.items;
    if (!Array.isArray(rawItems)) {
      throw new BadRequestException("Danh sách tài khoản QR không hợp lệ");
    }

    const items = rawItems.map((item: any, index: number) => {
      const slot = index + 1;
      const label = String(item?.label || `Tài khoản ${slot}`).trim();
      const bankCode = String(item?.bankCode || "").trim().toUpperCase();
      const bankName = String(item?.bankName || "").trim();
      const accountNumber = String(item?.accountNumber || "").replace(/\s+/g, "").trim();
      const accountName = String(item?.accountName || "").trim().toUpperCase();
      const isActive = true;
      const sortOrder = Number.isFinite(Number(item?.sortOrder))
        ? Number(item.sortOrder)
        : slot * 10;

      if (!bankCode || !accountNumber || !accountName) {
        throw new BadRequestException(
          `Tài khoản QR số ${slot} đang bật nhưng thiếu ngân hàng, số tài khoản hoặc tên tài khoản`,
        );
      }

      return {
        id: `pos-bank-${slot}`,
        slot,
        label,
        bankCode,
        bankName: bankName || null,
        accountNumber,
        accountName,
        isActive,
        sortOrder,
      };
    });

    await this.prisma.$transaction(async (tx: any) => {
      await tx.$executeRawUnsafe(`DELETE FROM "PosBankAccount"`);

      for (const item of items) {
        await tx.$executeRawUnsafe(
          `
            INSERT INTO "PosBankAccount" (
              "id", "slot", "label", "bankCode", "bankName",
              "accountNumber", "accountName", "isActive", "sortOrder",
              "createdAt", "updatedAt"
            )
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,NOW(),NOW())
          `,
          item.id,
          item.slot,
          item.label,
          item.bankCode,
          item.bankName,
          item.accountNumber,
          item.accountName,
          item.isActive,
          item.sortOrder,
        );
      }
    });

    return this.getPosBankAccounts();
  }

  private toNumber(value: unknown) {
    if (typeof value === "number") return value;
    return Number(value || 0);
  }

  private getCarrierShippingFee(order: any) {
    const shipment = order?.shipment || {};
    const candidates = [
      shipment?.shippingFee,
      shipment?.metadata?.shippingFee,
      shipment?.metadata?.fee,
      shipment?.metadata?.total_fee,
      shipment?.metadata?.totalFee,
      shipment?.metadata?.total_pay,
      shipment?.metadata?.totalPay,
      shipment?.ahamoveRaw?.fee,
      shipment?.ahamoveRaw?.total_fee,
      shipment?.ahamoveRaw?.totalFee,
      shipment?.ahamoveRaw?.total_pay,
      shipment?.ahamoveRaw?.totalPay,
    ];

    for (const value of candidates) {
      const amount = this.toNumber(value);
      if (Number.isFinite(amount) && amount > 0) return amount;
    }

    return 0;
  }

  // Nếu GHN đã giao một phần, tiền shop thu phải dựa vào COD ĐÃ CHỈNH,
  // KHÔNG dựa vào tổng giá trị đơn ban đầu. Không sửa số COD/đối soát đã lưu.
  // Fallback an toàn cho dữ liệu lịch sử có COD đã giảm nhưng cờ PDL không lên ở API list.
  // Chỉ dùng khi Payment COD_GHN trạng thái PAID khớp COD của vận đơn và không có
  // khoản thanh toán nguồn khác. Không suy luận từ codAmount đơn thuần.
  private getVerifiedCollectedCod(order: any): number | null {
    const rawCod = order?.shipment?.codAmount;
    if (rawCod === null || rawCod === undefined || !Number.isFinite(Number(rawCod))) return null;
    const cod = Number(rawCod);
    const finalAmount = this.toNumber(order?.finalAmount);
    if (cod <= 0 || cod >= finalAmount) return null;
    const paid = (Array.isArray(order?.payments) ? order.payments : [])
      .filter((p: any) => ["PAID", "PARTIAL"].includes(String(p.status || "").toUpperCase()));
    const isCodPayment = (p: any) => {
      const label = [p.method, p.paymentSource?.code, p.paymentSource?.name, p.sourceCode, p.sourceName]
        .map((v: any) => String(v || "").toUpperCase()).join(" ");
      return label.includes("COD_GHN") || (label.includes("COD") && label.includes("GHN"));
    };
    const codPaid = paid.filter(isCodPayment).reduce((sum: number, p: any) => sum + this.toNumber(p.amount), 0);
    const otherPaid = paid.filter((p: any) => !isCodPayment(p)).reduce((sum: number, p: any) => sum + this.toNumber(p.amount), 0);
    return Math.abs(codPaid - cod) < 1 && otherPaid === 0 ? cod : null;
  }

  private getEffectiveCustomerCollection(order: any) {
    const originalTotal = Math.max(0, this.toNumber(order?.finalAmount));
    // Danh sách đơn chỉ select một số trường và cờ isPartialDelivery có thể chưa được ghi.
    // Ưu tiên COD phiếu giao một phần đã lưu, không phụ thuộc cờ trên Order.
    if (order?.effectivePartialDeliveryCod !== null &&
        order?.effectivePartialDeliveryCod !== undefined &&
        Number.isFinite(Number(order.effectivePartialDeliveryCod))) {
      return Math.max(0, Number(order.effectivePartialDeliveryCod));
    }
    const partialRecords = Array.isArray(order?.partialDeliveries) ? order.partialDeliveries : [];
    const latestPartial = [...partialRecords]
      .filter((r: any) => r?.adjustedCod !== null && r?.adjustedCod !== undefined)
      .sort((a: any, b: any) => new Date(b.handledAt || b.createdAt || 0).getTime() - new Date(a.handledAt || a.createdAt || 0).getTime())[0];
    if (latestPartial && Number.isFinite(Number(latestPartial.adjustedCod))) {
      return Math.max(0, this.toNumber(latestPartial.adjustedCod));
    }
    const shippingCod = this.toNumber(order?.shipment?.codAmount);
    if (order?.isPartialDelivery === true && order?.shipment?.codAmount != null && shippingCod >= 0) {
      return Math.max(0, shippingCod);
    }
    const verifiedCod = this.getVerifiedCollectedCod(order);
    if (verifiedCod !== null) return verifiedCod;
    return originalTotal;
  }

  private getShopActualReceived(order: any) {
    const customerCollection = this.getEffectiveCustomerCollection(order);
    const carrierShippingFee = this.getCarrierShippingFee(order);
    return Math.max(0, Math.round(customerCollection - carrierShippingFee));
  }

  private normalizePhone(phone?: string | null) {
    if (!phone) return null;
    const cleaned = String(phone).replace(/\D/g, "").trim();
    return cleaned || null;
  }


  private partialDeliveryCode() {
    const stamp = new Date()
      .toISOString()
      .replace(/[-:TZ.]/g, "")
      .slice(0, 14);
    const rand = Math.random().toString(36).slice(2, 6).toUpperCase();
    return `PDL-${stamp}-${rand}`;
  }

  private mapPartialReturnStatus(status?: string | null) {
    const s = String(status || "").toUpperCase();
    if (!s) return "PENDING_RETURN";
    if (s.includes("DELIVERED") || s.includes("RETURNED") || s.includes("COMPLETED") || s.includes("SUCCESS")) return "RETURNED";
    if (s.includes("CANCEL")) return "CANCELLED";
    if (s.includes("FAIL") || s.includes("LOST") || s.includes("DAMAGE")) return "RETURN_FAILED";
    if (s.includes("RETURN") || s.includes("TRANSIT") || s.includes("DELIVER") || s.includes("PICK")) return "RETURNING";
    return s;
  }

  private normalizePartialReturnExchangeItem(item: any) {
    const qty = Number(item?.qty || item?.quantity || 0);
    const unitPrice = this.toNumber(item?.unitPrice ?? item?.refundPrice ?? 0);
    return {
      id: item?.id,
      orderItemId: item?.orderItemId || null,
      variantId: item?.variantId || null,
      productName: item?.productName || item?.sku || "Sản phẩm",
      sku: item?.sku || "",
      color: item?.color || null,
      size: item?.size || null,
      qty,
      returnedQty: qty,
      deliveredQty: 0,
      unitPrice,
      lineTotal: this.toNumber(item?.lineTotal || unitPrice * qty),
      actionType: String(item?.itemType || "RETURN").toUpperCase() === "EXCHANGE" ? "EXCHANGE" : "RETURNED",
      sourceType: "RETURN_EXCHANGE",
    };
  }

  private getPartialReturnExchange(record: any) {
    return record?._returnExchange || record?.returnExchange || record?.returnTicket || null;
  }

  private mapPartialDeliveryRecord(record: any) {
    if (!record) return null;

    const items = Array.isArray(record.items) ? record.items : [];
    const sourceOrderItems = Array.isArray(record.order?.items) ? record.order.items : [];
    const returnShipment = record.returnOrder?.shipment || null;
    const returnExchange = this.getPartialReturnExchange(record);
    const returnExchangeItems = Array.isArray(returnExchange?.items) ? returnExchange.items : [];
    const returnTicketStatus = String(returnExchange?.status || "").toUpperCase();

    const returnStatus = this.mapPartialReturnStatus(
      returnTicketStatus === "COMPLETED"
        ? "RETURNED"
        : record.returnTracking?.shippingStatus ||
        record.returnTracking?.partnerStatus ||
        returnShipment?.shippingStatus ||
        record.returnStatus,
    );

    const normalizedItems = items.map((item: any) => ({
      ...item,
      orderedQty: Number(item.orderedQty || 0),
      deliveredQty: Number(item.deliveredQty || 0),
      returnedQty: Number(item.returnedQty ?? Math.max(0, Number(item.orderedQty || 0) - Number(item.deliveredQty || 0))),
      unitPrice: this.toNumber(item.unitPrice),
      lineTotal: this.toNumber(item.lineTotal),
    }));

    const returnTicketReturnedItems = returnExchangeItems
      .filter((item: any) => String(item?.itemType || "RETURN").toUpperCase() !== "EXCHANGE")
      .map((item: any) => this.normalizePartialReturnExchangeItem(item));

    const exchangeItems = returnExchangeItems
      .filter((item: any) => String(item?.itemType || "").toUpperCase() === "EXCHANGE")
      .map((item: any) => this.normalizePartialReturnExchangeItem(item));

    // Dữ liệu giao/hoàn đã lưu trong PDL là nguồn chính xác nhất.
    // Không cho một phiếu RTN khác (đặc biệt phiếu mới hơn) ghi đè.
    const recordedReturnedItems = normalizedItems
      .filter((item: any) => String(item.actionType || "").toUpperCase() === "RETURNED" || Number(item.returnedQty || 0) > 0)
      .map((item: any) => ({
        ...item,
        qty: Number(item.returnedQty || 0),
        unitPrice: this.toNumber(item.unitPrice),
        lineTotal: this.toNumber(item.unitPrice) * Number(item.returnedQty || 0),
        sourceType: "PARTIAL_DELIVERY_RECORD",
      }));

    const returnedItems = normalizedItems.length
      ? recordedReturnedItems
      : returnTicketReturnedItems;

    const keptFromRecord = normalizedItems
      .filter((item: any) => String(item.actionType || "").toUpperCase() === "KEPT" && Number(item.deliveredQty || item.qty || 0) > 0)
      .map((item: any) => ({
        ...item,
        qty: Number(item.deliveredQty || item.qty || 0),
        unitPrice: this.toNumber(item.unitPrice),
        lineTotal: this.toNumber(item.unitPrice) * Number(item.deliveredQty || item.qty || 0),
        sourceType: "PARTIAL_DELIVERY_RECORD",
      }));

    // Phiếu PDL cũ đôi khi không lưu dòng hàng: chỉ khôi phục hàng khách giữ
    // khi một phiếu RTN đã được đối chiếu đáng tin cậy và đủ dữ liệu đơn gốc.
    const keptItems = normalizedItems.length || !returnExchange || !returnTicketReturnedItems.length
      ? keptFromRecord
      : sourceOrderItems.flatMap((item: any) => {
          const matching = returnTicketReturnedItems.filter((returned: any) =>
            (returned.orderItemId && String(returned.orderItemId) === String(item.id)) ||
            (returned.sku && item.sku && String(returned.sku) === String(item.sku))
          );
          const returnedQty = matching.reduce((sum: number, row: any) => sum + Number(row.qty || 0), 0);
          const keptQty = Math.max(0, Number(item.qty || 0) - returnedQty);
          if (!keptQty) return [];
          return [{
            orderItemId: item.id,
            variantId: item.variantId || null,
            productName: item.productName,
            sku: item.sku,
            color: item.color || null,
            size: item.size || null,
            qty: keptQty,
            deliveredQty: keptQty,
            unitPrice: this.toNumber(item.unitPrice),
            lineTotal: this.toNumber(item.unitPrice) * keptQty,
            sourceType: "ORDER_ITEMS_DERIVED",
          }];
        });

    return {
      ...record,
      originalCod: this.toNumber(record.originalCod),
      adjustedCod: this.toNumber(record.adjustedCod),
      shippingFee: this.toNumber(record.shippingFee),
      handledAt: record.handledAt || record.createdAt || null,
      returnStatus,
      returnOrderCode: record.returnTrackingCode || record.returnOrderCode || record.returnOrder?.orderCode || null,
      returnTrackingCode: record.returnTrackingCode || record.returnOrderCode || record.returnTracking?.trackingCode || null,
      returnTicket: returnExchange
        ? {
          id: returnExchange.id,
          code: returnExchange.code,
          status: returnExchange.status,
          type: returnExchange.type,
          returnAmount: this.toNumber(returnExchange.returnAmount),
          exchangeAmount: this.toNumber(returnExchange.exchangeAmount),
          differenceAmount: this.toNumber(returnExchange.differenceAmount),
          refundAmount: this.toNumber(returnExchange.refundAmount),
          extraChargeAmount: this.toNumber(returnExchange.extraChargeAmount),
          createdAt: returnExchange.createdAt,
          updatedAt: returnExchange.updatedAt,
        }
        : null,
      returnOrder: record.returnOrder
        ? {
          id: record.returnOrder.id,
          orderCode: record.returnOrder.orderCode,
          status: record.returnOrder.status,
          fulfillmentStatus: record.returnOrder.fulfillmentStatus,
          paymentStatus: record.returnOrder.paymentStatus,
          createdAt: record.returnOrder.createdAt,
          shipment: returnShipment
            ? {
              ...returnShipment,
              codAmount: this.toNumber(returnShipment.codAmount),
              shippingFee: this.toNumber(returnShipment.shippingFee),
            }
            : null,
        }
        : null,
      returnTracking: record.returnTracking || null,
      returnTimeline: record.returnTimeline || [],
      items: normalizedItems,
      keptItems,
      returnedItems,
      exchangeItems,
    };
  }

  private extractPartialReturnTrackingCode(sourceOrder?: any) {
    const shipment = sourceOrder?.shipment || null;
    const metadata = shipment?.metadata || {};

    const explicit = String(
      metadata?.data?.partial_return_code ||
      metadata?.partial_return_code ||
      metadata?.partialReturnCode ||
      metadata?.return_order_code ||
      metadata?.returnOrderCode ||
      ""
    ).trim();

    if (explicit) return explicit;

    const baseTrackingCode = String(
      shipment?.trackingCode ||
      sourceOrder?.trackingCode ||
      ""
    ).trim();

    if (!baseTrackingCode) return "";
    return baseTrackingCode.endsWith("_PR") ? baseTrackingCode : `${baseTrackingCode}_PR`;
  }

  private buildPartialReturnTrackingCode(record: any, sourceOrder?: any) {
    const explicit = String(record?.returnTrackingCode || record?.returnOrderCode || "").trim();
    if (explicit) return explicit;

    const fromShipmentMetadata = this.extractPartialReturnTrackingCode(sourceOrder);
    if (fromShipmentMetadata) return fromShipmentMetadata;

    const baseTrackingCode = String(
      record?.ghnTrackingCode ||
      sourceOrder?.shipment?.trackingCode ||
      sourceOrder?.trackingCode ||
      ""
    ).trim();

    if (!baseTrackingCode) return "";
    return baseTrackingCode.endsWith("_PR") ? baseTrackingCode : `${baseTrackingCode}_PR`;
  }

  private async attachPartialReturnTracking(record: any, sourceOrder?: any) {
    if (!record) return record;

    const returnTrackingCode = this.buildPartialReturnTrackingCode(record, sourceOrder);
    if (!returnTrackingCode) return record;

    try {
      const live = await (this.shipmentService as any).getGhnTrackingByCode(returnTrackingCode);
      const tracking = live?.tracking || null;
      const returnStatus = this.mapPartialReturnStatus(
        tracking?.shippingStatus || tracking?.partnerStatus || record.returnStatus,
      );

      await this.prisma.partialDeliveryRecord.update({
        where: { id: record.id },
        data: {
          returnTrackingCode,
          returnOrderCode: record.returnOrderCode || returnTrackingCode,
          returnStatus,
          returnReceivedAt:
            returnStatus === "RETURNED"
              ? record.returnReceivedAt || new Date()
              : record.returnReceivedAt || null,
        },
      }).catch(() => null);

      return {
        ...record,
        returnTrackingCode,
        returnOrderCode: record.returnOrderCode || returnTrackingCode,
        returnStatus,
        returnReceivedAt:
          returnStatus === "RETURNED"
            ? record.returnReceivedAt || new Date()
            : record.returnReceivedAt || null,
        returnTracking: tracking
          ? {
            ...tracking,
            trackingCode: returnTrackingCode,
            carrier: tracking.carrier || "GHN",
          }
          : null,
        returnTimeline: live?.timeline || tracking?.timeline || [],
      };
    } catch {
      return {
        ...record,
        returnTrackingCode,
        returnOrderCode: record.returnOrderCode || returnTrackingCode,
      };
    }
  }

  // Chọn phiếu trả đúng lần giao 1 phần theo dữ liệu nghiệp vụ và lịch sử.
  // Không chọn `createdAt: desc`: cùng đơn gốc có thể có nhiều lần trả/đổi.
  private async findMatchingReturnExchange(record: any, sourceOrder?: any) {
    const candidates = Array.from(new Set(
      [record?.orderId, record?.orderCode, sourceOrder?.id, sourceOrder?.orderCode]
        .map((value) => String(value || "").trim()).filter(Boolean),
    ));
    if (!candidates.length) return null;

    const tickets = await (this.prisma as any).returnExchange.findMany({
      where: {
        OR: candidates.map((value) => ({ originalOrderId: value })),
        status: { not: "CANCELLED" },
      },
      include: { items: true },
      orderBy: { createdAt: "asc" },
    });
    if (!tickets.length) return null;

    const recordedReturns = (Array.isArray(record?.items) ? record.items : [])
      .filter((item: any) => String(item.actionType || "").toUpperCase() === "RETURNED" || Number(item.returnedQty || 0) > 0);
    const expectedAmount = Math.max(0, this.toNumber(record?.originalCod) - this.toNumber(record?.adjustedCod));
    const eventDate = record?.handledAt || record?.createdAt || null;
    const eventTime = eventDate ? new Date(eventDate).getTime() : NaN;

    const results = tickets.map((ticket: any) => {
      const returned = (ticket.items || []).filter((item: any) => String(item.itemType || "RETURN").toUpperCase() === "RETURN");
      const amount = this.toNumber(ticket.returnAmount);
      const matchesRecorded = recordedReturns.length > 0 && recordedReturns.every((line: any) =>
        returned.some((item: any) =>
          (line.orderItemId && item.orderItemId && String(line.orderItemId) === String(item.orderItemId)) ||
          (line.sku && item.sku && String(line.sku) === String(item.sku))
        )
      );
      const exactAmount = expectedAmount > 0 && Math.abs(amount - expectedAmount) < 1;
      const ticketTime = ticket.createdAt ? new Date(ticket.createdAt).getTime() : NaN;
      const timeDistance = Number.isFinite(eventTime) && Number.isFinite(ticketTime)
        ? Math.abs(eventTime - ticketTime) : Number.POSITIVE_INFINITY;
      return { ticket, matchesRecorded, exactAmount, timeDistance };
    });

    // Có PDL lưu sản phẩm: chỉ ghép RTN khi SKU/mã dòng hàng khớp.
    if (recordedReturns.length) {
      const matching = results.filter((row: any) => row.matchesRecorded);
      if (!matching.length) return null;
      matching.sort((a: any, b: any) => Number(b.exactAmount) - Number(a.exactAmount) || a.timeDistance - b.timeDistance);
      return matching[0].ticket;
    }

    // PDL lịch sử rỗng: COD giảm đúng bằng số tiền hàng trả là bằng chứng
    // tốt hơn ngày tạo phiếu, do PDL có thể được lập sau ngày nhận trả hàng.
    const exact = results.filter((row: any) => row.exactAmount);
    if (!exact.length) return null; // Không đoán phiếu nếu không đủ căn cứ.
    exact.sort((a: any, b: any) => a.timeDistance - b.timeDistance);
    return exact[0].ticket;
  }

  private async attachPartialReturnExchange(record: any, sourceOrder?: any) {
    if (!record) return record;
    try {
      // Projection đã ghép đúng RTN tại bước dựng dữ liệu.
      const returnExchange = record._returnExchange ||
        await this.findMatchingReturnExchange(record, sourceOrder);
      if (!returnExchange) return { ...record, order: record.order || sourceOrder || null };

      const nextStatus = this.mapPartialReturnStatus(
        String(returnExchange.status || "").toUpperCase() === "COMPLETED"
          ? "RETURNED" : record.returnStatus,
      );
      // Chỉ biểu diễn trạng thái trong response; đọc đơn không được âm thầm
      // cập nhật DB hoặc tự đặt ngày nhận hoàn bằng thời điểm người dùng mở trang.
      return {
        ...record,
        order: record.order || sourceOrder || null,
        _returnExchange: returnExchange,
        returnStatus: nextStatus,
        returnReceivedAt: nextStatus === "RETURNED"
          ? record.returnReceivedAt || returnExchange.updatedAt || null
          : record.returnReceivedAt || null,
      };
    } catch {
      return { ...record, order: record.order || sourceOrder || null };
    }
  }

  private async buildPartialDeliveryProjectionFromOrder(sourceOrder?: any) {
    if (!sourceOrder) return null;

    const returnTrackingCode = this.extractPartialReturnTrackingCode(sourceOrder);
    const projectionRecord = {
      orderId: sourceOrder.id,
      orderCode: sourceOrder.orderCode,
      originalCod: this.toNumber(sourceOrder.finalAmount),
      adjustedCod: this.toNumber(sourceOrder?.shipment?.codAmount ?? 0),
      items: [],
    };
    const returnExchange = await this.findMatchingReturnExchange(projectionRecord, sourceOrder);

    // Nếu không có mã hoàn GHN và cũng không có phiếu đổi/trả thì không dựng response.
    // Đây không phải insert DB, chỉ là projection runtime từ dữ liệu thật đang có.
    if (!returnTrackingCode && !returnExchange) return null;

    const returnStatus = this.mapPartialReturnStatus(
      String(returnExchange?.status || "").toUpperCase() === "COMPLETED"
        ? "RETURNED"
        : "PENDING_RETURN",
    );

    return {
      id: `runtime-partial-${sourceOrder.id}`,
      code: `PDL-${sourceOrder.orderCode || sourceOrder.id}`,
      orderId: sourceOrder.id,
      orderCode: sourceOrder.orderCode,
      order: sourceOrder,
      ghnTrackingCode: sourceOrder?.shipment?.trackingCode || null,
      originalCod: this.toNumber(sourceOrder.finalAmount),
      adjustedCod: this.toNumber(sourceOrder?.shipment?.codAmount || 0),
      shippingFee: this.toNumber(sourceOrder.shippingFee),
      reason: sourceOrder.partialReason || "Đơn đã được xử lý theo flow giao hàng 1 phần.",
      note: null,
      approvedBy: null,
      approvedById: null,
      handledAt: returnExchange?.createdAt || sourceOrder?.shipment?.updatedAt || sourceOrder.updatedAt || sourceOrder.createdAt || null,
      createdAt: returnExchange?.createdAt || sourceOrder?.shipment?.updatedAt || sourceOrder.updatedAt || sourceOrder.createdAt || null,
      returnOrderId: null,
      returnOrderCode: returnTrackingCode || null,
      returnTrackingCode: returnTrackingCode || null,
      returnStatus,
      returnReceivedAt: returnStatus === "RETURNED" ? returnExchange?.updatedAt || new Date() : null,
      items: [],
      _returnExchange: returnExchange || null,
      returnOrder: null,
    };
  }

  private async attachPartialReturnContext(records: any[], sourceOrder?: any) {
    let safeRecords = Array.isArray(records) ? records.filter(Boolean) : [];

    if (!safeRecords.length) {
      const projection = await this.buildPartialDeliveryProjectionFromOrder(sourceOrder);
      safeRecords = projection ? [projection] : [];
    }

    if (!safeRecords.length) return [];

    const withTracking = await Promise.all(
      safeRecords.map((record) => this.attachPartialReturnTracking(record, sourceOrder)),
    );

    return Promise.all(
      withTracking.map((record) => this.attachPartialReturnExchange(record, sourceOrder)),
    );
  }

  private isOwner(user?: any) {
    const role = String(user?.role || "").trim().toLowerCase();
    const roles = Array.isArray(user?.roles)
      ? user.roles.map((item: any) => String(item || "").trim().toLowerCase())
      : [];

    return (
      role === "owner" ||
      role === "admin" ||
      roles.includes("owner") ||
      roles.includes("admin")
    );
  }

  private resolveBranchIdFromUser(user?: any) {
    return user?.branchId || null;
  }

  private ensureBranchAccess(user: any, branchId?: string | null) {
    if (this.isOwner(user)) return;

    const userBranch = this.resolveBranchIdFromUser(user);

    if (!userBranch) {
      throw new ForbiddenException("Tài khoản chưa được gán chi nhánh.");
    }

    if (branchId && userBranch !== branchId) {
      throw new ForbiddenException("Bạn không có quyền truy cập chi nhánh này.");
    }
  }

  private getOrderPermissionKeys(user?: any, branchId?: string | null) {
    const keys = new Set<string>();

    const addKeys = (items?: any[]) => {
      if (!Array.isArray(items)) return;
      items.forEach((permission) => {
        if (permission) keys.add(String(permission));
      });
    };

    addKeys(user?.permissions);
    addKeys(user?.permissionKeys);

    const branchRows = Array.isArray(user?.branchPermissions)
      ? user.branchPermissions
      : [];

    const matchedRows = branchId
      ? branchRows.filter((row: any) => String(row?.branchId) === String(branchId))
      : branchRows;

    matchedRows.forEach((row: any) => addKeys(row?.permissionKeys));

    return keys;
  }

  private hasOrderActionPermission(
    user: any,
    permission: string,
    branchId?: string | null,
  ) {
    if (this.isOwner(user)) return true;

    const keys = this.getOrderPermissionKeys(user, branchId);
    if (keys.has("*") || keys.has(permission)) return true;

    // Legacy fallback cho dữ liệu cũ chưa migrate permissionKeys.
    const branchRows = Array.isArray(user?.branchPermissions)
      ? user.branchPermissions
      : [];
    const row = branchRows.find((item: any) => !branchId || String(item?.branchId) === String(branchId));

    if (permission === "orders.create") return Boolean(row?.canCreateOrder);
    if (permission === "orders.approve") return Boolean(row?.canApproveOrder);
    if (permission === "orders.cancel") return Boolean(row?.canCancelOrder);

    return false;
  }

  private assertOrderActionPermission(
    user: any,
    permission: string,
    branchId?: string | null,
  ) {
    if (!this.hasOrderActionPermission(user, permission, branchId)) {
      throw new ForbiddenException("Bạn không có quyền thực hiện thao tác này");
    }
  }

  private permissionForNextOrderStatus(status?: OrderStatus | string | null) {
    const next = String(status || "").trim().toUpperCase();

    if (next === "CANCELLED") return "orders.cancel";
    if (next === "APPROVED") return "orders.approve";
    if (next === "PACKING" || next === "SHIPPED" || next === "COMPLETED") {
      return "orders.pack_ship";
    }

    return "orders.edit";
  }

  private hasOrderPermission(
    user: any,
    permission: "orders.view" | "orders.view_own",
    branchId?: string | null
  ) {
    if (this.isOwner(user)) return true;

    const keys = this.getOrderPermissionKeys(user, branchId);

    // ✅ RBAC mới: nếu có permissionKeys thì chỉ tin key rõ ràng.
    // Action như orders.approve / orders.edit / orders.pay không được mở rộng phạm vi xem.
    if (keys.size > 0) {
      return keys.has(permission);
    }

    // ✅ Fallback cho dữ liệu legacy chưa migrate permissionKeys.
    const branchPermission = Array.isArray(user?.branchPermissions)
      ? user.branchPermissions.find(
        (p: any) => !branchId || String(p?.branchId) === String(branchId)
      )
      : null;

    if (permission === "orders.view") {
      return Boolean(branchPermission?.canViewBranchOrders);
    }

    return Boolean(branchPermission?.canViewOwnOrders);
  }

  private noOrderAccessWhere(extraWhere?: Prisma.OrderWhereInput) {
    return {
      ...(extraWhere || {}),
      id: "__NO_ACCESS__",
    } as Prisma.OrderWhereInput;
  }

  private buildOwnOrderScope(user: any): Prisma.OrderWhereInput {
    const ownConditions: Prisma.OrderWhereInput[] = [];

    if (user?.id) ownConditions.push({ createdByStaffId: String(user.id) });

    const nameValues = [user?.name, user?.code, user?.username, user?.fullName]
      .map((value) => String(value || "").trim())
      .filter(Boolean);

    nameValues.forEach((value) => {
      ownConditions.push({ createdByStaffName: { equals: value, mode: "insensitive" } });
      ownConditions.push({ createdByStaffName: { contains: value, mode: "insensitive" } });
    });

    if (!ownConditions.length) {
      return { id: "__NO_ACCESS__" };
    }

    return { OR: ownConditions };
  }

  private buildOrderWhereByUser(user: any, extraWhere?: Prisma.OrderWhereInput) {
    if (this.isOwner(user)) {
      return extraWhere || {};
    }

    const userBranch = this.resolveBranchIdFromUser(user);

    if (!userBranch) {
      return this.noOrderAccessWhere(extraWhere);
    }

    const requestedBranch = String((extraWhere as any)?.branchId || "").trim();

    if (requestedBranch && requestedBranch !== String(userBranch)) {
      return this.noOrderAccessWhere(extraWhere);
    }

    const baseWhere: Prisma.OrderWhereInput = {
      ...(extraWhere || {}),
      branchId: userBranch,
    };

    // ✅ Chỉ quyền orders.view mới được xem toàn bộ đơn trong chi nhánh.
    // Tuyệt đối không dùng orders.approve / orders.edit / orders.pay để mở data scope.
    const canViewAll = this.hasOrderPermission(user, "orders.view", userBranch);
    const canViewOwn = this.hasOrderPermission(user, "orders.view_own", userBranch);

    if (canViewAll) {
      return baseWhere;
    }

    if (canViewOwn) {
      return {
        AND: [baseWhere, this.buildOwnOrderScope(user)],
      } as Prisma.OrderWhereInput;
    }

    return this.noOrderAccessWhere(extraWhere);
  }

  private resolveMode(body: any): CreateOrderMode {
    const mode = String(body?.mode || "draft");
    if (mode === "approve" || mode === "ship") return mode;
    return "draft";
  }

  private getModeConfig(mode: CreateOrderMode) {
    if (mode === "draft") {
      return {
        status: OrderStatus.NEW,
        fulfillmentStatus: FulfillmentStatus.UNFULFILLED,
        deductStockNow: false,
      };
    }

    if (mode === "approve") {
      return {
        status: OrderStatus.APPROVED,
        fulfillmentStatus: FulfillmentStatus.UNFULFILLED,
        deductStockNow: false,
      };
    }

    return {
      status: OrderStatus.APPROVED,
      fulfillmentStatus: FulfillmentStatus.PROCESSING,
      deductStockNow: true,
    };
  }

  private isPickupLikeOrder(body: any, salesChannel?: SalesChannel | string | null) {
    const snapshot = body?.shippingSnapshot || {};
    const channel = String(salesChannel || body?.salesChannel || "").toUpperCase();

    return (
      body?.isPosSale === true ||
      channel === "POS" ||
      String(body?.deliveryMethod || "").toUpperCase() === "PICKUP" ||
      String(body?.shippingMethod || "").toUpperCase() === "PICKUP" ||
      String(body?.fulfillmentType || "").toUpperCase() === "PICKUP" ||
      String(snapshot?.shippingPartner || "").toLowerCase() === "pickup" ||
      String(snapshot?.shippingMethod || "").toUpperCase() === "PICKUP" ||
      String(snapshot?.fulfillmentType || "").toUpperCase() === "PICKUP"
    );
  }

  private ensureShipModePayload(body: any, branchId?: string | null) {
    const snapshot = body?.shippingSnapshot;

    if (!branchId) {
      throw new BadRequestException("Thiếu chi nhánh xuất kho.");
    }

    if (!snapshot) {
      throw new BadRequestException("Thiếu shippingSnapshot để xuất kho.");
    }

    if (!snapshot.shippingAddressLine1) {
      throw new BadRequestException("Thiếu địa chỉ giao hàng.");
    }

    if (!snapshot.shippingRecipientName) {
      throw new BadRequestException("Thiếu tên người nhận.");
    }

    if (!snapshot.shippingPhone) {
      throw new BadRequestException("Thiếu số điện thoại người nhận.");
    }

    const shippingPartner = String(
      snapshot.shippingPartner || "GHN"
    ).toUpperCase();

    // ✅ Chỉ GHN mới bắt district + ward code
    if (shippingPartner === "GHN") {
      if (!snapshot.ghnDistrictId || !snapshot.ghnWardCode) {
        throw new BadRequestException(
          "Địa chỉ chưa có mã GHN (ghnDistrictId / ghnWardCode)."
        );
      }
    }
  }

  private async logInventoryMovement(
    tx: TxClient,
    input: {
      variantId: string;
      type: InventoryMovementType;
      qty: number;
      note?: string;
      refType?: string;
      refId?: string;
      branchId: string;
      beforeQty?: number;
      afterQty?: number;
    }
  ) {
    const branchId = String(input.branchId || "").trim();

    if (!branchId) {
      throw new BadRequestException("Thiếu branchId khi ghi lịch sử kho.");
    }

    let beforeQty =
      typeof input.beforeQty === "number" ? input.beforeQty : undefined;
    let afterQty = typeof input.afterQty === "number" ? input.afterQty : undefined;

    if (beforeQty === undefined || afterQty === undefined) {
      const inventory = await tx.inventoryItem.findUnique({
        where: {
          variantId_branchId: {
            variantId: input.variantId,
            branchId,
          },
        },
        select: {
          availableQty: true,
        },
      });

      beforeQty = Number(inventory?.availableQty || 0);
      afterQty = beforeQty + Number(input.qty || 0);
    }

    await tx.inventoryMovement.create({
      data: {
        variantId: input.variantId,
        type: input.type,
        qty: input.qty,
        beforeQty,
        afterQty,
        note: input.note || null,
        refType: input.refType || null,
        refId: input.refId || null,
        branchId,
      },
    });
  }

  private async deductStockForItems(
    tx: TxClient,
    items: Array<{ variantId: string; quantity: number }>,
    orderRefId: string,
    branchId?: string | null
  ) {
    if (!branchId) {
      throw new BadRequestException("Thiếu branchId để trừ kho");
    }

    for (const item of items) {
      const variant = await tx.productVariant.findUnique({
        where: { id: item.variantId },
        include: {
          product: true,
          inventoryItems: {
            where: { branchId },
          },
        },
      });

      if (!variant) {
        throw new BadRequestException(`Variant không tồn tại: ${item.variantId}`);
      }

      const inventory = variant.inventoryItems[0] || null;

      const availableQty = Number(inventory?.availableQty || 0);
      const neededQty = Number(item.quantity || 0);

      if (neededQty <= 0) {
        throw new BadRequestException(`Số lượng không hợp lệ cho ${variant.sku}`);
      }

      // ✅ CHO PHÉP XUẤT ÂM
      // chỉ cảnh báo log, không block

      if (availableQty < neededQty) {
        console.warn(
          `[ALLOW_NEGATIVE_STOCK] ${variant.sku} | available=${availableQty} | needed=${neededQty}`
        );
      }

      const beforeQty = availableQty;
      const afterQty = beforeQty - neededQty;

      await tx.inventoryItem.upsert({
        where: {
          variantId_branchId: {
            variantId: item.variantId,
            branchId,
          },
        },
        update: {
          availableQty: afterQty,
        },
        create: {
          variantId: item.variantId,
          branchId,
          availableQty: afterQty,
        },
      });

      await this.logInventoryMovement(tx, {
        variantId: item.variantId,
        type: InventoryMovementType.SALE,
        qty: -neededQty,
        beforeQty,
        afterQty,
        note: "Trừ kho khi xuất đơn",
        refType: "ORDER",
        refId: orderRefId,
        branchId,
      });
    }
  }

  private async restoreStockForOrder(
    tx: TxClient,
    orderId: string,
    branchId?: string | null
  ) {
    if (!branchId) return;

    // Một đơn chỉ được hoàn tồn đúng 1 lần, bất kể hủy nội bộ trước
    // hay hủy vận đơn GHN/AhaMove/ViettelPost/SPX trước.
    const existingRestore = await tx.inventoryMovement.findFirst({
      where: {
        refId: orderId,
        type: InventoryMovementType.CANCEL,
        OR: [
          { refType: "ORDER_CANCEL_RESTORE" },
          { refType: "ORDER" },
          { refType: "GHN_CANCEL_RESTORE" },
          { refType: "AHAMOVE_CANCEL_RESTORE" },
          { refType: "VIETTELPOST_CANCEL_RESTORE" },
          { refType: "SPX_CANCEL_RESTORE" },
        ],
      },
      select: { id: true },
    });

    if (existingRestore) return;

    // Chỉ hoàn đúng số lượng thực tế đã từng xuất kho của đơn.
    const saleMovements = await tx.inventoryMovement.findMany({
      where: {
        refType: "ORDER",
        refId: orderId,
        type: InventoryMovementType.SALE,
      },
      select: { variantId: true, branchId: true, qty: true },
    });

    for (const movement of saleMovements) {
      const variantId = String(movement.variantId || "").trim();
      const movementBranchId = String(movement.branchId || branchId || "").trim();
      const qty = Math.abs(Math.trunc(Number(movement.qty || 0)));
      if (!variantId || !movementBranchId || !qty) continue;

      const inventory = await tx.inventoryItem.findUnique({
        where: {
          variantId_branchId: {
            variantId,
            branchId: movementBranchId,
          },
        },
      });

      const beforeQty = Number(inventory?.availableQty || 0);
      const afterQty = beforeQty + qty;

      await tx.inventoryItem.upsert({
        where: {
          variantId_branchId: {
            variantId,
            branchId: movementBranchId,
          },
        },
        update: { availableQty: afterQty },
        create: {
          variantId,
          branchId: movementBranchId,
          availableQty: afterQty,
        },
      });

      await this.logInventoryMovement(tx, {
        variantId,
        type: InventoryMovementType.CANCEL,
        qty,
        beforeQty,
        afterQty,
        note: "Hoàn kho khi hủy đơn",
        refType: "ORDER_CANCEL_RESTORE",
        refId: orderId,
        branchId: movementBranchId,
      });
    }
  }

  private mapOrderResponse(order: any) {
    return {
      ...order,
      totalAmount: this.toNumber(order.totalAmount),
      discountAmount: this.toNumber(order.discountAmount),
      shippingFee: this.toNumber(order.shippingFee),
      finalAmount: this.toNumber(order.finalAmount),
      shopActualReceived: this.getShopActualReceived(order),
      effectiveCustomerCollection: this.getEffectiveCustomerCollection(order),
      createdAt: new Date(order.createdAt).toLocaleString("vi-VN"),
      updatedAt: new Date(order.updatedAt).toLocaleString("vi-VN"),
      soldAt: order.soldAt ? new Date(order.soldAt).toLocaleString("vi-VN") : null,
      customerName: order.customerName || order.customer?.fullName || "Khách lẻ",
      customerPhone: order.customerPhone || order.customer?.phone || "—",
      itemCount: Array.isArray(order.items)
        ? order.items.reduce(
          (sum: number, item: any) => sum + Number(item.qty || item.quantity || 1),
          0
        )
        : Number(order.itemCount || 0),
      items: Array.isArray(order.items)
        ? order.items.map((item: any) => ({
          ...item,
          unitPrice: this.toNumber(item.unitPrice),
          lineTotal: this.toNumber(item.lineTotal),
        }))
        : [],
      shipment: order.shipment
        ? {
          ...order.shipment,
          shippingFee: this.toNumber(order.shipment.shippingFee),
          codAmount: this.toNumber(order.shipment.codAmount),
          codReconciliationAmount: String(order.shipment.carrier || "").toUpperCase().includes("AHAMOVE")
            ? this.getShopActualReceived(order)
            : this.toNumber(order.shipment.codReconciliationAmount),
        }
        : null,
      partialDeliveries: Array.isArray(order.partialDeliveries)
        ? order.partialDeliveries.map((record: any) => this.mapPartialDeliveryRecord(record))
        : [],
      payments: Array.isArray(order.payments)
        ? order.payments.map((payment: any) => ({
          ...payment,
          amount: this.toNumber(payment.amount),
          sourceName: payment.paymentSource?.name || payment.method || null,
          sourceCode: payment.paymentSource?.code || null,
          sourceType: payment.paymentSource?.type || null,
          paidAt: payment.paidAt
            ? new Date(payment.paidAt).toLocaleString("vi-VN")
            : null,
        }))
        : [],
    };
  }

  private async attachAssignedStaffFields<T extends any>(orders: T[]): Promise<T[]> {
    if (!orders.length) return orders;

    const ids = orders
      .map((order: any) => String(order?.id || "").replace(/'/g, "''"))
      .filter(Boolean);

    if (!ids.length) return orders;

    try {
      const rows = await this.prisma.$queryRawUnsafe<
        Array<{
          id: string;
          assignedStaffId: string | null;
          assignedStaffName: string | null;
        }>
      >(
        `SELECT id, "assignedStaffId", "assignedStaffName" FROM "Order" WHERE id IN (${ids
          .map((id) => `'${id}'`)
          .join(",")})`
      );

      const map = new Map(rows.map((row) => [String(row.id), row]));

      return orders.map((order: any) => ({
        ...order,
        assignedStaffId: map.get(String(order.id))?.assignedStaffId || null,
        assignedStaffName: map.get(String(order.id))?.assignedStaffName || null,
      }));
    } catch {
      return orders;
    }
  }


  private calculatePaidAmountFromPayments(order: any) {
    const payments = Array.isArray(order?.payments) ? order.payments : [];

    return payments.reduce((sum: number, payment: any) => {
      const sourceType = String(
        payment?.paymentSource?.type || payment?.sourceType || ""
      ).toUpperCase();
      const status = String(payment?.status || "").toUpperCase();

      if (sourceType === "COD" || status === "PENDING_COD") {
        return sum;
      }

      if (status !== "PAID" && status !== "PARTIAL") {
        return sum;
      }

      return sum + this.toNumber(payment?.amount);
    }, 0);
  }

  private calculateRemainingCodAmount(order: any) {
    const finalAmount = this.toNumber(order?.finalAmount);
    const paidAmount = this.calculatePaidAmountFromPayments(order);
    return Math.max(0, Math.round(finalAmount - paidAmount));
  }

  private async createShipmentIfNeeded(order: any, body: any) {
    const mode = this.resolveMode(body);
    if (mode !== "ship") return null;

    const snapshot = body?.shippingSnapshot;
    if (!snapshot) return null;

    const items = Array.isArray(order?.items) ? order.items : [];
    const partner = String(snapshot?.shippingPartner || "GHN").toUpperCase();

    // =======================
    // 👉 AHAMOVE
    // =======================
    if (partner === "AHAMOVE") {
      const ahamoveItems = items.map((item: any) => ({
        name: item.productName || item.sku || "Sản phẩm",
        num: Number(item.qty || 1),
        price: this.toNumber(item.unitPrice),
      }));

      const paidAmount = Array.isArray(order?.payments)
        ? order.payments.reduce(
          (sum: number, payment: any) => {
            const sourceType = String(
              payment?.paymentSource?.type || payment?.sourceType || ""
            ).toUpperCase();

            if (sourceType === "COD" || payment?.status === PaymentStatus.PENDING_COD) {
              return sum;
            }

            return sum + this.toNumber(payment?.amount);
          },
          0
        )
        : 0;

      const remainingCodAmount = Math.max(
        0,
        Math.round(this.toNumber(order.finalAmount) - paidAmount)
      );

      return this.shipmentService.createAhamoveShipment(order.id, {
        fromName: process.env.AHAMOVE_FROM_NAME || "The 1970",
        fromPhone: process.env.AHAMOVE_FROM_PHONE || "",
        fromAddress: process.env.AHAMOVE_FROM_ADDRESS || "",

        toName: snapshot.shippingRecipientName,
        toPhone: snapshot.shippingPhone,
        toAddress: snapshot.shippingAddressLine1,

        codAmount: remainingCodAmount,
        serviceId:
          snapshot.ahamoveServiceId ||
          snapshot.serviceId ||
          snapshot.selectedServiceId ||
          snapshot._ahamoveServiceId ||
          undefined,
        payment_method: snapshot.paymentMethod || snapshot.payment_method || undefined,
        paymentMethod: snapshot.paymentMethod || snapshot.payment_method || undefined,
        note: snapshot.shippingNote || snapshot.note || body?.paymentNote || "",
        items: ahamoveItems,
      });
    }

    // =======================
    // 👉 VIETTELPOST
    // =======================
    if (partner === "VIETTELPOST" || partner === "VIETTEL_POST" || partner === "VTP") {
      const paidAmount = Array.isArray(order?.payments)
        ? order.payments.reduce(
          (sum: number, payment: any) => {
            const sourceType = String(
              payment?.paymentSource?.type || payment?.sourceType || ""
            ).toUpperCase();

            if (sourceType === "COD" || payment?.status === PaymentStatus.PENDING_COD) {
              return sum;
            }

            return sum + this.toNumber(payment?.amount);
          },
          0
        )
        : 0;

      const remainingCodAmount = Math.max(
        0,
        Math.round(this.toNumber(order.finalAmount) - paidAmount)
      );

      const viettelItems = items.map((item: any) => ({
        name: item.productName || item.sku || "Sản phẩm",
        quantity: Number(item.qty || 1),
        price: this.toNumber(item.unitPrice),
        weight: Math.max(
          1,
          Math.floor(Number(snapshot.weight || 200) / Math.max(items.length, 1))
        ),
      }));

      const serviceCode = String(
        snapshot.viettelServiceCode ||
        snapshot.serviceCode ||
        snapshot.orderService ||
        snapshot.selectedServiceCode ||
        snapshot._viettelServiceCode ||
        process.env.VIETTELPOST_DEFAULT_SERVICE ||
        "VCN"
      ).toUpperCase();

      return this.shipmentService.createViettelPostShipment(order.id, {
        toName: snapshot.shippingRecipientName,
        toPhone: snapshot.shippingPhone,
        toAddress: snapshot.shippingAddressLine1,
        toProvince: snapshot.shippingProvince,
        toDistrict: snapshot.shippingDistrict,
        toWard: snapshot.shippingWard,
        province: snapshot.shippingProvince,
        district: snapshot.shippingDistrict,
        ward: snapshot.shippingWard,
        receiverProvinceId: snapshot.viettelReceiverProvinceId,
        receiverDistrictId: snapshot.viettelReceiverDistrictId,
        receiverWardId: snapshot.viettelReceiverWardId,
        senderGroupAddressId: snapshot.viettelSenderGroupAddressId,
        codAmount: remainingCodAmount,
        insuranceValue: this.toNumber(order.finalAmount),
        productPrice: this.toNumber(order.finalAmount),
        serviceCode,
        clientOrderCode: order.orderCode,
        orderCode: order.orderCode,
        content: `Đơn hàng ${order.orderCode}`,
        note: snapshot.shippingNote || snapshot.note || body?.paymentNote || "",
        weight: Number(snapshot.weight || 200),
        length: Number(snapshot.length || 10),
        width: Number(snapshot.width || 10),
        height: Number(snapshot.height || 10),
        items: viettelItems,
      });
    }

    // =======================
    // 👉 GHN (GIỮ NGUYÊN)
    // =======================
    const ghnItems = items.map((item: any) => ({
      name: item.productName || item.sku || "Sản phẩm",
      quantity: Number(item.qty || 0),
      price: this.toNumber(item.unitPrice),
      length: 20,
      width: 20,
      height: 5,
      weight: 200,
      category: "Thời trang",
    }));

    return this.shipmentService.createGhnShipment(order.id, {
      clientOrderCode: order.orderCode,
      toName: snapshot.shippingRecipientName,
      toPhone: snapshot.shippingPhone,
      toAddress: snapshot.shippingAddressLine1,
      toWardCode: snapshot.ghnWardCode,
      toDistrictId: Number(snapshot.ghnDistrictId),
      codAmount: this.calculateRemainingCodAmount(order),
      content: `Đơn hàng ${order.orderCode}`,
      note: snapshot.shippingNote || snapshot.note || body?.paymentNote || "",
      requiredNote: snapshot.requiredNote || "KHONGCHOXEMHANG",

      weight: Number(snapshot.weight || 500),
      length: Number(snapshot.length || 20),
      width: Number(snapshot.width || 20),
      height: Number(snapshot.height || 5),
      insuranceValue: this.toNumber(order.finalAmount),
      items: ghnItems,
    });
  }

  private async ensureOrderCashVoucherTable(tx: any) {
    await tx.$executeRawUnsafe(`
      CREATE TABLE IF NOT EXISTS "CashVoucher" (
        "id" TEXT PRIMARY KEY,
        "code" TEXT UNIQUE,
        "voucherCode" TEXT UNIQUE,
        "direction" TEXT,
        "voucherType" TEXT,
        "type" TEXT,
        "status" TEXT DEFAULT 'DRAFT',
        "amount" NUMERIC(18,2) NOT NULL DEFAULT 0,
        "paymentSourceId" TEXT,
        "branchId" TEXT,
        "staffId" TEXT,
        "staffName" TEXT,
        "customerName" TEXT,
        "customerPhone" TEXT,
        "category" TEXT,
        "title" TEXT,
        "partnerName" TEXT,
        "partnerPhone" TEXT,
        "refType" TEXT,
        "refId" TEXT,
        "note" TEXT,
        "createdById" TEXT,
        "createdByName" TEXT,
        "confirmedById" TEXT,
        "confirmedByName" TEXT,
        "cancelledById" TEXT,
        "cancelledByName" TEXT,
        "confirmedAt" TIMESTAMP,
        "cancelledAt" TIMESTAMP,
        "createdAt" TIMESTAMP NOT NULL DEFAULT NOW(),
        "updatedAt" TIMESTAMP NOT NULL DEFAULT NOW()
      );
    `);

    await tx.$executeRawUnsafe(`
      ALTER TABLE "CashVoucher"
      ADD COLUMN IF NOT EXISTS "code" TEXT,
      ADD COLUMN IF NOT EXISTS "voucherCode" TEXT,
      ADD COLUMN IF NOT EXISTS "direction" TEXT,
      ADD COLUMN IF NOT EXISTS "voucherType" TEXT,
      ADD COLUMN IF NOT EXISTS "type" TEXT,
      ADD COLUMN IF NOT EXISTS "status" TEXT DEFAULT 'DRAFT',
      ADD COLUMN IF NOT EXISTS "category" TEXT,
      ADD COLUMN IF NOT EXISTS "title" TEXT,
      ADD COLUMN IF NOT EXISTS "partnerName" TEXT,
      ADD COLUMN IF NOT EXISTS "partnerPhone" TEXT,
      ADD COLUMN IF NOT EXISTS "refType" TEXT,
      ADD COLUMN IF NOT EXISTS "refId" TEXT,
      ADD COLUMN IF NOT EXISTS "orderRefId" TEXT,
      ADD COLUMN IF NOT EXISTS "createdById" TEXT,
      ADD COLUMN IF NOT EXISTS "createdByName" TEXT,
      ADD COLUMN IF NOT EXISTS "confirmedById" TEXT,
      ADD COLUMN IF NOT EXISTS "confirmedByName" TEXT,
      ADD COLUMN IF NOT EXISTS "cancelledById" TEXT,
      ADD COLUMN IF NOT EXISTS "cancelledByName" TEXT,
      ADD COLUMN IF NOT EXISTS "confirmedAt" TIMESTAMP,
      ADD COLUMN IF NOT EXISTS "cancelledAt" TIMESTAMP;
    `);

    await tx.$executeRawUnsafe(`
      CREATE INDEX IF NOT EXISTS "CashVoucher_refType_refId_idx"
      ON "CashVoucher" ("refType", "refId");
    `);

    await tx.$executeRawUnsafe(`
      CREATE INDEX IF NOT EXISTS "CashVoucher_paymentSourceId_createdAt_idx"
      ON "CashVoucher" ("paymentSourceId", "createdAt");
    `);
    await tx.$executeRawUnsafe(`
      CREATE INDEX IF NOT EXISTS "CashVoucher_orderRefId_service_idx"
      ON "CashVoucher" ("orderRefId") WHERE "refType" = 'POS_SERVICE';
    `);
  }

  // Draft-only metadata, deliberately not a Payment or CashVoucher table.
  private async ensureOrderDraftFinancialTable(tx: any) {
    await tx.$executeRawUnsafe(`
      CREATE TABLE IF NOT EXISTS "OrderDraftFinancial" (
        "orderId" TEXT PRIMARY KEY REFERENCES "Order"("id") ON DELETE CASCADE,
        "payload" JSONB NOT NULL,
        "createdAt" TIMESTAMP NOT NULL DEFAULT NOW()
      )
    `);
  }

  private async attachOrderServiceDetails<T extends { id: string; status?: any; finalAmount?: any }>(
    orders: T[], db: any = this.prisma, detail = false,
  ) {
    if (!orders.length) return orders.map(order => ({ ...order, orderServices: [], serviceTotal: 0, confirmedServiceTotal: 0, orderTotalWithServices: this.toNumber(order.finalAmount), hasDraftFinancials: false, draftFinancials: null, draftServiceSources: [] }));
    const ids = orders.map(o => String(o.id));
    const draftIds = orders.filter(o => o.status === OrderStatus.NEW).map(o => String(o.id));
    const schema = await db.$queryRawUnsafe(`
      SELECT to_regclass('"OrderDraftFinancial"') IS NOT NULL AS "hasDraft",
        EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('"CashVoucher"')
          AND attname = 'orderRefId' AND NOT attisdropped) AS "hasVouchers"
    `);
    const pending: any[] = schema?.[0]?.hasDraft && draftIds.length
      ? await db.$queryRaw(Prisma.sql`SELECT "orderId", "payload" FROM "OrderDraftFinancial" WHERE "orderId" IN (${Prisma.join(draftIds)})`)
      : [];
    const vouchers: any[] = schema?.[0]?.hasVouchers
      ? await db.$queryRaw(Prisma.sql`
          SELECT "id", "orderRefId", "paymentSourceId", "amount", "note", "confirmedAt"
          FROM "CashVoucher"
          WHERE "orderRefId" IN (${Prisma.join(ids)})
          AND "refType" = 'POS_SERVICE' AND "status" = 'CONFIRMED'
          AND "direction" = 'IN' AND "amount" > 0
          AND "id" LIKE 'cv_service_%'
          ORDER BY "createdAt", "id"
        `) : [];
    const pendingMap = new Map<string, any>(pending.map(r => [String(r.orderId), r.payload]));
    const voucherMap = new Map<string, any[]>();
    for (const row of vouchers) {
      const key = String(row.orderRefId);
      const entries = voucherMap.get(key) || [];
      entries.push(row);
      voucherMap.set(key, entries);
    }
    const sourceIds = [...new Set([
      ...vouchers.map(r => String(r.paymentSourceId || "")),
      ...pending.flatMap(r => Array.isArray(r.payload?.services) ? r.payload.services.map((p: any) => String(p.sourceId || "")) : []),
    ].filter(Boolean))];
    const branchId = detail ? String((orders[0] as any).branchId || "") : "";
    const sources: any[] = !sourceIds.length && !(detail && pending.length) ? [] :
      await db.paymentSource.findMany({
        where: {
          OR: [
            ...(sourceIds.length ? [{ id: { in: sourceIds } }] : []),
            ...(detail && pending.length && branchId ? [{ isActive: true, OR: [{ branchId: null }, { branchId }] }] : []),
          ],
        },
      });
    const sourceMap = new Map(sources.map(source => [String(source.id), source]));
    const validAmount = (value: any) => { const n = Number(value); return Number.isFinite(n) && n > 0 ? n : 0; };
    return orders.map(order => {
      // An approval may commit between the batched reads. Once the matching
      // service receipts are confirmed, never add the stale draft a second time.
      const draft = (voucherMap.get(String(order.id)) || []).length ? null : pendingMap.get(String(order.id)) || null;
      const draftLines = (Array.isArray(draft?.services) ? draft.services : []).map((p: any, index: number) => ({
        id: `draft-${index}`, index, amount: validAmount(p.amount), note: String(p.note || ""),
        sourceId: String(p.sourceId || ""), sourceName: sourceMap.get(String(p.sourceId || ""))?.name || null,
        status: "DRAFT", confirmedAt: null,
      }));
      const confirmedLines = (voucherMap.get(String(order.id)) || []).map(row => {
        const rawNote = String(row.note || "");
        // Old receipt memos include the order code and a formatted amount. Keep
        // the employee's actual note, not the repeating bookkeeping prefix.
        const marker = rawNote.indexOf(" · ");
        return {
          id: String(row.id), amount: validAmount(row.amount),
          note: marker >= 0 ? rawNote.slice(marker + 3) : rawNote,
          sourceId: String(row.paymentSourceId || ""), sourceName: sourceMap.get(String(row.paymentSourceId || ""))?.name || null,
          status: "CONFIRMED", confirmedAt: row.confirmedAt || null,
        };
      });
      const orderServices = [...draftLines, ...confirmedLines].filter(p => p.amount > 0);
      const serviceTotal = orderServices.reduce((sum, p) => sum + p.amount, 0);
      const confirmedServiceTotal = confirmedLines.reduce((sum, p) => sum + p.amount, 0);
      const draftServiceSources = detail && draft ? sources.filter(source =>
        source.isActive && (!source.branchId || String(source.branchId) === branchId) &&
        String(source.type || "").toUpperCase() !== "COD"
      ).map(source => ({ id: String(source.id), name: String(source.name || source.code || source.id) })) : [];
      return {
        ...order, orderServices, serviceTotal, confirmedServiceTotal,
        orderTotalWithServices: this.toNumber(order.finalAmount) + serviceTotal,
        hasDraftFinancials: !!draft, draftFinancials: detail ? draft : null, draftServiceSources,
      };
    });
  }

  private async getOrderDraftFinancial(tx: any, orderId: string) {
    const table = await tx.$queryRawUnsafe(
      `SELECT to_regclass('"OrderDraftFinancial"') IS NOT NULL AS "exists"`,
    );
    if (!table?.[0]?.exists) return null;
    const rows = await tx.$queryRawUnsafe(
      `SELECT "payload" FROM "OrderDraftFinancial" WHERE "orderId" = $1`, orderId,
    );
    return rows?.[0]?.payload || null;
  }

  private async clearOrderDraftFinancial(tx: any, orderId: string) {
    await tx.$executeRawUnsafe(
      `DELETE FROM "OrderDraftFinancial" WHERE "orderId" = $1`, orderId,
    );
  }

  // Caller locks Order first; posting, state transition and removing the draft
  // all happen in the same transaction. Retries cannot post a second time.
  private async postOrderDraftFinancial(tx: any, order: any, draft: any, user: any) {
    if (!user?.id || !order.branchId ||
        !Array.isArray(draft.payments) || !Array.isArray(draft.services)) {
      throw new BadRequestException("Thông tin thanh toán nháp không hợp lệ.");
    }
    const payments = draft.payments as Array<{ paymentSourceId: string; amount: number; note?: string }>;
    const services = draft.services as Array<{ sourceId: string; amount: number; note: string }>;
    if (services.some(p => !p || !String(p.sourceId || "").trim())) {
      throw new BadRequestException("Chọn nguồn tiền cho từng khoản dịch vụ trong chi tiết đơn nháp trước khi duyệt.");
    }
    if (payments.length > 100 || services.length > 20 ||
        payments.some(p => !p || !p.paymentSourceId || !Number.isSafeInteger(p.amount) || p.amount <= 0) ||
        services.some(p => !p || !p.sourceId || !Number.isSafeInteger(p.amount) || p.amount <= 0 ||
          typeof p.note !== "string" || !p.note.trim() || p.note.length > 200)) {
      throw new BadRequestException("Khoản tiền dự kiến không hợp lệ.");
    }
    const goodsPaid = payments.reduce((sum,p) => sum + p.amount, 0);
    const finalAmount = this.toNumber(order.finalAmount);
    if (!Number.isSafeInteger(goodsPaid) || goodsPaid > finalAmount) {
      throw new BadRequestException("Tiền hàng dự kiến vượt giá trị đơn đã sửa. Kiểm tra lại đơn nháp trước khi duyệt.");
    }
    // Refuse ambiguous out-of-band financial changes instead of double posting.
    if (await tx.payment.count({ where: { orderId: order.id } })) {
      throw new BadRequestException("Đơn nháp đã có giao dịch thanh toán. Cần đối soát trước khi duyệt.");
    }
    const ids = [...new Set([...payments.map(p => p.paymentSourceId), ...services.map(p => p.sourceId)])];
    const sources: any[] = ids.length ? await tx.paymentSource.findMany({ where: { id: { in: ids } } }) : [];
    const sourceMap = new Map(sources.map(source => [String(source.id), source]));
    if (ids.some(id => {
      const source = sourceMap.get(id);
      return !source?.isActive || (source.branchId && source.branchId !== order.branchId) ||
        String(source.type).toUpperCase() === "COD";
    })) throw new BadRequestException("Nguồn tiền dự kiến đã thay đổi. Kiểm tra trước khi duyệt.");
    const now = new Date();
    if (payments.length) await tx.payment.createMany({
      data: payments.map(p => ({
        orderId: order.id, amount: new Prisma.Decimal(p.amount), status: PaymentStatus.PAID,
        method: sourceMap.get(p.paymentSourceId).name, paymentSourceId: p.paymentSourceId,
        note: p.note || null, paidAt: now,
      })),
    });

    for (const [i, extra] of services.entries()) {
      const voucherCode = await this.generateOrderCashVoucherCode(tx, "RECEIPT");
      await tx.$executeRawUnsafe(
        `INSERT INTO "CashVoucher" (
          "id","code","voucherCode","direction","voucherType","type","status",
          "branchId","paymentSourceId","amount","category","title","refType","orderRefId","note",
          "partnerName","partnerPhone","customerName","customerPhone",
          "createdById","createdByName","staffId","staffName","confirmedById","confirmedByName",
          "confirmedAt","createdAt","updatedAt"
        ) VALUES (
          $1,$2,$2,'IN','Dịch vụ POS','RECEIPT','CONFIRMED',
          $3,$4,$5,'Dịch vụ POS',$6,'POS_SERVICE',$7,$8,
          $9,$10,$9,$10,$11,$12,$11,$12,$11,$12,$13,$13,NOW()
        )`,
        `cv_service_${order.id}_${i+1}`, voucherCode, order.branchId, extra.sourceId, extra.amount,
        `Dịch vụ đơn hàng #${i+1} · ${order.orderCode}`, order.id,
        `${order.orderCode} | Dịch vụ đơn hàng +${extra.amount.toLocaleString("vi-VN")}đ · ${extra.note.trim()}`,
        order.customerName || "Khách hàng", order.customerPhone || null, user.id,
        user.name || user.code || null, now,
      );
    }
    await this.clearOrderDraftFinancial(tx, order.id);
    return goodsPaid <= 0 ? PaymentStatus.UNPAID :
      goodsPaid >= finalAmount ? PaymentStatus.PAID : PaymentStatus.PARTIAL;
  }

  private async generateOrderCashVoucherCode(tx: any, type: "RECEIPT" | "PAYMENT") {
    const prefix = type === "RECEIPT" ? "PT" : "PC";
    const now = new Date();

    const ymd = [
      now.getFullYear(),
      String(now.getMonth() + 1).padStart(2, "0"),
      String(now.getDate()).padStart(2, "0"),
    ].join("");

    const time = [
      String(now.getHours()).padStart(2, "0"),
      String(now.getMinutes()).padStart(2, "0"),
      String(now.getSeconds()).padStart(2, "0"),
      String(now.getMilliseconds()).padStart(3, "0"),
    ].join("");

    for (let i = 0; i < 20; i += 1) {
      const rand = Math.random().toString(36).slice(2, 8).toUpperCase();
      const code = `${prefix}${ymd}-${time}-${rand}`;

      const existed = await tx.$queryRawUnsafe(
        `SELECT "id" FROM "CashVoucher" WHERE "code" = $1 OR "voucherCode" = $1 LIMIT 1`,
        code,
      );

      if (!Array.isArray(existed) || existed.length === 0) {
        return code;
      }
    }

    return `${prefix}${ymd}-${Date.now()}-${Math.random().toString(36).slice(2, 10).toUpperCase()}`;
  }

  private async createPosCashVouchers(
    tx: any,
    input: {
      order: any;
      payments: Array<{ paymentSourceId: string | null; amount: number; note?: string | null; paidAt?: Date | null }>;
      paymentSourceMap: Map<string, any>;
      branchId: string;
      user?: any;
      customerName?: string | null;
      customerPhone?: string | null;
    },
    tableReady = false,
  ) {
    const candidatePayments = input.payments
      .map((payment) => {
        const source = input.paymentSourceMap.get(String(payment.paymentSourceId || ""));
        return {
          ...payment,
          source,
          amount: this.toNumber(payment.amount),
        };
      })
      .filter((payment) => {
        if (!payment.paymentSourceId || payment.amount <= 0) return false;
        const sourceType = String(payment.source?.type || "").toUpperCase();
        return sourceType !== "COD";
      });

    // Lớp bảo vệ thứ hai: phiếu thu của một đơn không bao giờ được vượt số tiền
    // khách thực sự phải trả, kể cả nếu Payment đầu vào bị sai do client/cache cũ.
    let remainingVoucherAmount = Math.max(0, this.toNumber(input.order?.finalAmount));
    const payments = candidatePayments
      .map((payment) => {
        const amount = Math.min(
          Math.max(0, this.toNumber(payment.amount)),
          remainingVoucherAmount,
        );
        remainingVoucherAmount = Math.max(0, remainingVoucherAmount - amount);
        return { ...payment, amount };
      })
      .filter((payment) => payment.amount > 0);

    if (!payments.length) return;

    if(!tableReady) await this.ensureOrderCashVoucherTable(tx);

    // Một đơn có thể thu nhiều lần cùng nguồn và cùng số tiền.
    // Đếm theo thứ tự xuất hiện để ghi đủ phiếu thu và vẫn tránh tạo trùng
    // khi đồng bộ lại sau một lần lỗi giữa chừng.
    const processedVoucherOccurrences = new Map<string, number>();
    for (const payment of payments) {
      const key = JSON.stringify([payment.paymentSourceId, Math.round(payment.amount)]);
      const occurrence = (processedVoucherOccurrences.get(key) || 0) + 1;
      processedVoucherOccurrences.set(key, occurrence);
      const existingRows = (await tx.$queryRawUnsafe(
        `
          SELECT COUNT(*)::bigint AS "count"
          FROM "CashVoucher"
          WHERE "refType" = 'ORDER'
            AND COALESCE("orderRefId", "refId") = $1
            AND "paymentSourceId" = $2
            AND ROUND(("amount")::numeric, 0) = ROUND(($3)::numeric, 0)
            AND COALESCE("status", 'DRAFT') != 'CANCELLED'
        `,
        input.order.id,
        payment.paymentSourceId,
        payment.amount,
      )) as Array<{ count: bigint }>;

      if (Number(existingRows[0]?.count || 0) >= occurrence) continue;

      const voucherCode = await this.generateOrderCashVoucherCode(tx, "RECEIPT");
      const id = `cv_pos_${Date.now()}_${Math.random().toString(36).slice(2, 10)}`;
      const createdByName =
        input.user?.name ||
        input.user?.code ||
        input.user?.username ||
        input.user?.email ||
        input.order.createdByStaffName ||
        null;
      const partnerName = input.customerName || input.order.customerName || "Khách POS";
      const partnerPhone = input.customerPhone || input.order.customerPhone || null;
      const sourceName = payment.source?.name || payment.source?.code || "Nguồn tiền";
      const title = `Thu bán lẻ POS ${input.order.orderCode}`;

      await tx.$executeRawUnsafe(
        `
          INSERT INTO "CashVoucher" (
            "id", "code", "voucherCode", "direction", "voucherType", "type", "status",
            "branchId", "paymentSourceId", "amount", "category", "title",
            "partnerName", "partnerPhone", "customerName", "customerPhone",
            "refType", "orderRefId", "note",
            "createdById", "createdByName", "staffId", "staffName",
            "confirmedById", "confirmedByName", "confirmedAt",
            "createdAt", "updatedAt"
          )
          VALUES (
            $1, $2, $2, 'IN', 'Thu bán hàng POS', 'RECEIPT', 'CONFIRMED',
            $3, $4, $5, 'Thu bán hàng POS', $6,
            $7, $8, $7, $8,
            'ORDER', $9, $10,
            $11, $12, $11, $12,
            $11, $12, $13,
            $13, NOW()
          )
        `,
        id,
        voucherCode,
        input.branchId,
        payment.paymentSourceId,
        payment.amount,
        title,
        partnerName,
        partnerPhone,
        input.order.id,
        [`Đơn POS ${input.order.orderCode}`, `Nguồn tiền: ${sourceName}`, payment.note || ""]
          .filter(Boolean)
          .join(" | "),
        input.order.createdByStaffId || input.user?.id || null,
        input.order.createdByStaffName || createdByName,
        payment.paidAt || input.order.createdAt || new Date(),
      );
    }
  }


  private posPayos() { return new PosPayosService(this.prisma); }

  // A missing QR selection is legitimate (manual transfer without printing QR).
  // A selected QR must match the current database account, regardless of source code.
  private posPayosHasQrSelection(payment:any) {
    return Boolean(payment.qrAccountId || payment.qrBankBin || payment.qrAccountNumber);
  }

  private posPayosSelectedAccount(payment:any, accounts:any[]) {
    if(!this.posPayosHasQrSelection(payment)) return null;
    const id=String(payment.qrAccountId||"");
    const account=accounts.find(a=>String(a.id)===id&&a.isActive===true);
    if(!account)throw new BadRequestException("Chọn tài khoản QR cho nguồn chuyển khoản trước khi thanh toán.");
    const bin=posPayosBankBin(account);
    const selectedBin=String(payment.qrBankBin||"");
    const selectedNumber=String(payment.qrAccountNumber||"").replace(/\s/g,"");
    if(!bin||bin!==selectedBin||String(account.accountNumber||"").replace(/\s/g,"")!==selectedNumber)throw new BadRequestException("Tài khoản QR đã thay đổi hoặc chưa xác minh được. Tải lại POS và chọn đúng tài khoản trước khi thanh toán.");
    return account;
  }

  async posPayosChannels() { return this.posPayos().listChannels(); }
  async posPayosAddChannel(input:any) {
    const accounts=await this.getPosBankAccounts();
    const account=accounts.find(a=>String(a.id)===String(input?.qrAccountId||"")&&a.isActive===true);
    if(!account||posPayosBankBin(account)!==String(input?.bin||"")||String(account.accountNumber||"").replace(/\s/g,"")!==String(input?.accountNumber||""))throw new BadRequestException("Tài khoản QR đã thay đổi. Tải lại POS trước khi liên kết.");
    return this.posPayos().addChannel(account,input);
  }

  async posPayosActive(user:any) {
    const service=this.posPayos(), staff=service.staff(user);
    const active=await service.active(staff);
    if(active) { this.ensureBranchAccess(user,active.branchId); this.assertOrderActionPermission(user,"orders.create",active.branchId); }
    const sources=posPayosEnabled()?await this.prisma.paymentSource.findMany({where:{isActive:true}}):[];
    const enabled=posPayosEnabled(), channels=enabled?await service.channels():[];
    const qrAccounts=channels.length?(await this.getPosBankAccounts()).filter(a=>posPayosAccountAllowed(a,channels)).map(a=>({id:String(a.id),bin:posPayosBankBin(a),accountNumber:String(a.accountNumber).replace(/\s/g,"")})):[];
    return {enabled, sourceIds:sources.filter(posPayosSourceAllowed).map(x=>x.id), bankConfigured:channels.length>0, qrAccounts, active:active?service.view(active):null};
  }

  // Re-evaluate configured transfer rules before issuing a new payOS intent or
  // saving a manual POS order. Existing paid/pinned payOS intents are not changed.
  // Legacy rules without a stable account key remain compatible with the old
  // client until the administrator explicitly assigns their QR account.
  private async assertConfiguredPosTransferRule(
    db: Prisma.TransactionClient, branchId: string, phone: string | null,
    goodsDue: number, payments: any[], sources: Map<string, any>
  ) {
    const transfers = payments.filter(payment => posPayosSourceAllowed(sources.get(String(payment.paymentSourceId))));
    if (!transfers.length) return;
    const tables = await db.$queryRawUnsafe<Array<{ exists: boolean }>>(
      `SELECT to_regclass('"PosPaymentRule"') IS NOT NULL AS "exists"`
    );
    if (!tables[0]?.exists) return;
    const rows = await db.$queryRawUnsafe<Array<{
      kind: string; operator: string; threshold: number; paymentSourceId: string; qrAccountId: string;
    }>>(
      `SELECT "kind", "operator", "threshold", "paymentSourceId", "qrAccountId"
       FROM "PosPaymentRule" WHERE "enabled" = TRUE AND "branchId" = $1
       ORDER BY "priority" ASC, "createdAt" ASC`, branchId
    );
    if (!rows.length) return;
    const ruleSources = await db.paymentSource.findMany({
      where: { id: { in: rows.map(row => row.paymentSourceId) }, isActive: true },
    });
    const allowedSources = new Map(ruleSources.filter(source => !source.branchId || source.branchId === branchId).map(source => [String(source.id), source]));
    const rules = rows.filter(row => allowedSources.has(row.paymentSourceId));
    if (!rules.some(row => /^\d{6}:.+$/.test(row.qrAccountId))) return;
    const normalizedPhone = String(phone || "").replace(/\D/g, "");
    let purchases: number | null = null;
    if (normalizedPhone && rules.some(row => row.kind !== "amount")) {
      if (normalizedPhone.length < 9 || normalizedPhone.length > 15)
        throw new BadRequestException("Kiểm tra SĐT để áp dụng quy tắc nguồn tiền.");
      const history = await db.$queryRawUnsafe<Array<{ count: bigint }>>(
        `SELECT COUNT(DISTINCT "id")::bigint AS count FROM "Order"
         WHERE (regexp_replace(COALESCE("customerPhone", ''), '[^0-9]', '', 'g') = $1
         OR regexp_replace(COALESCE("shippingPhone", ''), '[^0-9]', '', 'g') = $1)
         AND "status"::text IN ('APPROVED', 'PACKING', 'SHIPPED', 'COMPLETED')`, normalizedPhone
      );
      purchases = Number(history[0]?.count || 0);
    }
    const rule = rules.find(row => {
      const value = row.kind === "amount" ? goodsDue : purchases;
      if (value === null) return false;
      if (row.kind === "first_purchase") return value === 0;
      if (row.kind === "returning") return value > 0;
      if (row.kind !== "amount" && row.kind !== "purchase_count") return false;
      return row.operator === "gte" ? value >= row.threshold : value <= row.threshold;
    });
    if (!rule || !posPayosSourceAllowed(allowedSources.get(rule.paymentSourceId)) ||
        !/^\d{6}:.+$/.test(rule.qrAccountId)) return;
    const accounts = await this.getPosBankAccounts(db);
    // Validate the actual account in storage, not an ID alone (slots can be reused).
    for (const payment of transfers) {
      const account = this.posPayosSelectedAccount(payment, accounts);
      const key = account ? posPayosBankBin(account) + ":" + String(account.accountNumber || "").replace(/\s/g, "") : "";
      if (String(payment.paymentSourceId) !== rule.paymentSourceId || key !== rule.qrAccountId) {
        throw new BadRequestException("Nguồn tiền/STK không khớp quy tắc POS hiện tại. Tải lại POS và kiểm tra trước khi thanh toán.");
      }
    }
  }

  async posPayosStart(input:any,user:any) {
    const service=this.posPayos(),staff=service.staff(user);
    if(!posPayosEnabled()) throw new BadRequestException("POS payOS chưa bật.");
    const body=input?.order||{};
    const branchId=String(body.branchId||"").trim();
    if(!branchId)throw new BadRequestException("Thiếu chi nhánh.");
    this.ensureBranchAccess(user,branchId);this.assertOrderActionPermission(user,"orders.create",branchId);
    const branch=await this.prisma.branch.findUnique({where:{id:branchId}});if(!branch?.isActive)throw new BadRequestException("Chi nhánh không hoạt động.");
    const customerName=String(body.customerName||"").trim().slice(0,200),customerPhone=String(body.customerPhone||"").trim().slice(0,30);
    if(!customerName&&!customerPhone)throw new BadRequestException("Thiếu khách hàng.");
    const items=(Array.isArray(body.items)?body.items:[]).map((i:any)=>({variantId:String(i.variantId||""),qty:Number(i.qty)}));
    if(!items.length||items.length>200||items.some((i:any)=>!i.variantId||!Number.isSafeInteger(i.qty)||i.qty<=0||i.qty>1000))throw new BadRequestException("Sản phẩm/số lượng không hợp lệ.");
    const payments=(Array.isArray(body.payments)?body.payments:[]).map((x:any)=>({paymentSourceId:String(x.paymentSourceId||""),amount:Number(x.amount),qrAccountId:String(x.qrAccountId||""),qrBankBin:String(x.qrBankBin||""),qrAccountNumber:String(x.qrAccountNumber||"")}));
    const paymentIndex=Number(input.paymentIndex), row=payments[paymentIndex];
    if(!Number.isInteger(paymentIndex)||!row||payments.length>20||payments.some((x:any)=>!x.paymentSourceId||!Number.isSafeInteger(x.amount)||x.amount<=0))throw new BadRequestException("Nguồn tiền không hợp lệ.");
    const sources=await this.prisma.paymentSource.findMany({where:{id:{in:payments.map((x:any)=>x.paymentSourceId)}}});
    const sourceMap=new Map(sources.map(x=>[x.id,x]));
    for(const p of payments){const source=sourceMap.get(p.paymentSourceId);if(!source||!source.isActive||source.branchId&&source.branchId!==branchId||String(source.type).toUpperCase()==="COD")throw new BadRequestException("Nguồn tiền không hợp lệ cho POS payOS.");}
    const source=sourceMap.get(row.paymentSourceId)!;
    if(!posPayosSourceAllowed(source))throw new BadRequestException("Nguồn tiền không hợp lệ cho chuyển khoản payOS.");
    const accounts=await this.getPosBankAccounts(),channels=await service.channels();
    const eligibleIndexes=payments.flatMap((p:any,i:number)=>posPayosSourceAllowed(sourceMap.get(p.paymentSourceId))&&posPayosAccountAllowed(this.posPayosSelectedAccount(p,accounts),channels)?[i]:[]);
    if(eligibleIndexes.length!==1||eligibleIndexes[0]!==paymentIndex)throw new BadRequestException("Chỉ tạo một QR payOS cho tài khoản ngân hàng đã liên kết. Tài khoản khác dùng VietQR thông thường.");
    const account=this.posPayosSelectedAccount(row,accounts);
    if(String(input.qrAccountId||"")!==String(account.id))throw new BadRequestException("Tài khoản QR không khớp lựa chọn thanh toán.");
    const bankBin=posPayosBankBin(account);
    // Recalculate using the same promotion engine as createOrder, before showing a payment QR.
    const variants=await this.prisma.productVariant.findMany({where:{id:{in:items.map((i:any)=>i.variantId)}},include:{product:{select:{id:true,name:true}}}});
    const variantMap=new Map(variants.map(v=>[v.id,v]));
    const promoItems=items.map((i:any)=>{const v=variantMap.get(i.variantId);if(!v)throw new BadRequestException("Sản phẩm không tồn tại.");return {productId:v.product?.id||null,variantId:v.id,quantity:i.qty,unitPrice:this.toNumber(v.price)};});
    const promotions=await this.promotionsService.getActivePromotions({branchId,salesChannel:SalesChannel.POS});
    const result=this.promotionEngine.apply({items:promoItems,promotions});
    const discountAmount=Number(body.discountAmount||0);
    if(!Number.isSafeInteger(discountAmount)||discountAmount<0)throw new BadRequestException("Giảm giá không hợp lệ.");
    const total=Math.max(0,Number(result.subtotal)-Number(result.totalDiscountAmount||0)-discountAmount);
    if(!Number.isSafeInteger(total)||total<=0||payments.reduce((n:number,x:any)=>n+x.amount,0)!==total)throw new BadRequestException("Giá/khuyến mại đã thay đổi hoặc số tiền chưa khớp. Kiểm tra lại POS trước khi tạo QR.");
    await this.assertConfiguredPosTransferRule(this.prisma, branchId, customerPhone, total, payments, sourceMap);
    const payload={salesChannel:"POS",isPosSale:true,branchId,customerName:customerName||"Khách POS",customerPhone,note:String(body.note||"").slice(0,2000),mode:"approve",discountAmount,payments,paidAmount:total,paymentNote:"Thanh toán POS",items};
    return service.prepare({staffId:staff,branchId,amount:row.amount,total,sourceId:source.id,sourceName:source.name,paymentIndex,bankBin,accountNumber:String(account.accountNumber).replace(/\s/g,""),accountName:String(account.accountName),payload,receipt:{
      createdAt:new Date().toISOString(),branchName:String(branch.name||branchId),customerPhone,note:String(body.note||""),
      subtotal:Number(result.subtotal),discount:Number(result.subtotal)-total,
      items:items.map((i:any)=>{const v=variantMap.get(i.variantId)!;return {sku:String(v.sku||""),productName:String(v.product?.name||"Sản phẩm"),color:String(v.color||""),size:String(v.size||""),qty:i.qty,price:this.toNumber(v.price)};}),
      payments:payments.map((p:any)=>({sourceName:String(sourceMap.get(p.paymentSourceId)?.name||"Nguồn tiền"),amount:p.amount})),
    }});
  }

  private async checkedPosPayos(code:number,user:any){const service=this.posPayos(),staff=service.staff(user),r=await service.own(code,staff);this.ensureBranchAccess(user,r.branchId);this.assertOrderActionPermission(user,"orders.create",r.branchId);return {service,staff,r};}
  async posPayosStatus(code:number,user:any,retry=false){const {service,staff}=await this.checkedPosPayos(code,user);return service.status(code,staff,retry);}
  async posPayosCancel(code:number,user:any){const {service,staff}=await this.checkedPosPayos(code,user);return service.cancel(code,staff);}
  async posPayosAcknowledge(code:number,user:any){const {service,staff}=await this.checkedPosPayos(code,user);return service.acknowledge(code,staff);}
  async posPayosFinalize(code:number,user:any){const {r}=await this.checkedPosPayos(code,user);return this.createOrder(r.payload,user,code);}

  async createOrder(body: any, user?: any, posPayosCode?: number) {
    let resumedPosOrder = false;
    const mode = this.resolveMode(body);
    const modeConfig = this.getModeConfig(mode);
    const negativeStockWarnings: string[] = [];
    const negativeStockWarningKeys = new Set<string>();

    const addNegativeStockWarning = (input: {
      variantId: string;
      sku?: string | null;
      availableQty: number;
      neededQty: number;
    }) => {
      const key = String(input.variantId || input.sku || "");
      if (!key || negativeStockWarningKeys.has(key)) return;

      negativeStockWarningKeys.add(key);
      negativeStockWarnings.push(
        `${input.sku || input.variantId} đang xuất âm kho. Tồn hiện tại ${input.availableQty}, bán ${input.neededQty}.`
      );
    };

    const items = Array.isArray(body.items) ? body.items : [];

    if (!items.length) {
      throw new BadRequestException("Đơn hàng phải có ít nhất 1 sản phẩm");
    }

    const normalizedItems = items.map((item) => ({
      variantId: String(item.variantId),
      quantity: Number(item.quantity ?? item.qty ?? 0),
    }));

    const invalidItem = normalizedItems.find(
      (item) => !item.variantId || item.quantity <= 0
    );

    if (invalidItem) {
      throw new BadRequestException("Sản phẩm hoặc số lượng không hợp lệ.");
    }

    const requestedBranchId = body.branchId
      ? String(body.branchId).trim()
      : this.resolveBranchIdFromUser(user);
    this.assertOrderActionPermission(user, "orders.create", requestedBranchId);

    // Accept the original single service payload during rollout.
    const services: Array<{amount:number; note:string; index:number; sourceId:string}> =
      body.posService == null ? [] : Array.isArray(body.posService) ? body.posService : [body.posService];
    if (services.length) {
      if (body.salesChannel !== "POS" || mode !== "approve" || posPayosCode !== undefined ||
          services.some(extra => !extra || !Number.isSafeInteger(extra.amount) || extra.amount <= 0 || extra.amount > 999999999999 ||
          typeof extra.note !== "string" || !extra.note.trim() || extra.note.length > 200 ||
          !Number.isInteger(extra.index) || typeof extra.sourceId !== "string")) {
        throw new BadRequestException("Khoản dịch vụ POS không hợp lệ.");
      }
      await this.ensureOrderCashVoucherTable(this.prisma);
    }

    // Manual draft data is separate from accounting. The new client sends it
    // only in draftFinancials, never as actual paid payments or service receipts.
    const draftInput = body.draftFinancials;
    if (draftInput != null && (mode !== "draft" || !user?.id || posPayosCode !== undefined ||
        body.isPosSale === true || typeof draftInput !== "object" ||
        !Array.isArray(draftInput.payments) || !Array.isArray(draftInput.services) ||
        draftInput.payments.length > 100 || draftInput.payments.some((p: any) =>
          !p || !Number.isSafeInteger(p.amount) || p.amount <= 0 ||
          typeof p.paymentSourceId !== "string" || !p.paymentSourceId.trim()))) {
      throw new BadRequestException("Thông tin thanh toán dự kiến không hợp lệ.");
    }
    const orderServices: Array<{ amount: number; note: string; sourceId: string }> =
      draftInput != null ? draftInput.services : body.orderServices == null ? [] : body.orderServices;
    if (!Array.isArray(orderServices) || orderServices.length > 20 ||
        orderServices.some(extra => !extra || !Number.isSafeInteger(extra.amount) ||
          extra.amount <= 0 || extra.amount > 999999999999 ||
          typeof extra.note !== "string" || !extra.note.trim() || extra.note.length > 200 ||
          typeof extra.sourceId !== "string" || (mode !== "draft" && !extra.sourceId.trim()))) {
      throw new BadRequestException("Khoản dịch vụ đơn hàng không hợp lệ.");
    }
    if (orderServices.length) {
      if (!user?.id || services.length || body.isPosSale === true || posPayosCode !== undefined) {
        throw new BadRequestException("Dịch vụ đơn hàng không hợp lệ.");
      }
      await this.ensureOrderCashVoucherTable(this.prisma);
    }
    // Also support the immediately preceding Create Order client on draft requests.
    const deferDraftFinance = mode === "draft" && (draftInput != null || orderServices.length > 0);
    if (deferDraftFinance) {
      if (services.length) throw new BadRequestException("Không kết hợp dịch vụ nháp và POS.");
      await this.ensureOrderDraftFinancialTable(this.prisma);
    }

    const createdOrder = await this.prisma.$transaction(
      async (tx) => {
        const customerPhone = this.normalizePhone(body.customerPhone);
        const customerName = String(body.customerName || "").trim();
        const salesChannel = String(
          body.salesChannel || "SHOWROOM"
        ) as SalesChannel;
        const isPosSale =
          salesChannel === SalesChannel.POS || body?.isPosSale === true;
        const isPickupOrder = this.isPickupLikeOrder(body, salesChannel);
        const isInstantCounterSale = isPosSale || isPickupOrder;
        let posPayosRecord: PosPayosRecord | null = null;
        if (isPosSale && user?.id) {
          const service=this.posPayos(), staff=service.staff(user);
          if (posPayosCode !== undefined) {
            posPayosRecord=await service.lockForFinalization(tx,posPayosCode,staff);
            if(posPayosRecord.orderId){
              const prior=await tx.order.findUnique({where:{id:posPayosRecord.orderId},include:{items:true,shipment:true,payments:{include:{paymentSource:true}},customer:true}});
              if(!prior)throw new BadRequestException("Đơn POS đã ghi nhận nhưng không còn tồn tại. Cần đối soát.");
              resumedPosOrder=true;return prior;
            }
          } else {
            const active=await service.lockActive(tx,staff);
            if(active)throw new BadRequestException("Đang có phiên payOS chưa kết thúc. Mở phiên hiện tại trước khi thanh toán.");
          }
        }

        const shippingSnapshot = body?.shippingSnapshot || {};
        const normalizedShippingGhnDistrictId =
          Number(
            shippingSnapshot.shippingGhnDistrictId ??
              shippingSnapshot.ghnDistrictId ??
              0,
          ) || null;
        const normalizedShippingGhnWardCode =
          String(
            shippingSnapshot.shippingGhnWardCode ??
              shippingSnapshot.ghnWardCode ??
              "",
          ).trim() || null;

        let branchId = body.branchId ? String(body.branchId).trim() : null;

        if (!this.isOwner(user)) {
          branchId = this.resolveBranchIdFromUser(user);
        }

        this.ensureBranchAccess(user, branchId);

        if (!branchId) {
          throw new BadRequestException("Thiếu chi nhánh bán hàng.");
        }

        if (mode === "ship" && !isInstantCounterSale) {
          this.ensureShipModePayload(body, branchId);
        }

        let customerId: string | null =
          body.customerId ? String(body.customerId) : null;

        if (!customerId && customerPhone && customerName) {
          let customer = await tx.customer.findFirst({
            where: { phone: customerPhone },
          });

          if (customer) {
            customer = await tx.customer.update({
              where: { id: customer.id },
              data: {
                fullName: customerName || customer.fullName,
                source: salesChannel,
              },
            });
          } else {
            customer = await tx.customer.create({
              data: {
                fullName: customerName,
                phone: customerPhone,
                source: salesChannel,
              },
            });
          }

          customerId = customer.id;
        }

        const variantIds: string[] = Array.from(
          new Set(normalizedItems.map((item) => String(item.variantId)))
        );

        const variants = await tx.productVariant.findMany({
          where: {
            id: { in: variantIds },
          },
          include: {
            product: {
              select: {
                id: true,
                name: true,
              },
            },
            inventoryItems: {
              where: { branchId },
              select: {
                variantId: true,
                branchId: true,
                availableQty: true,
              },
            },
          },
        }) as any[];

        const variantMap = new Map<string, any>(
          variants.map((variant) => [String(variant.id), variant])
        );

        const qtyByVariantId = normalizedItems.reduce((acc, item) => {
          const key = String(item.variantId);
          acc[key] = (acc[key] || 0) + Number(item.quantity || 0);
          return acc;
        }, {} as Record<string, number>);

        for (const item of normalizedItems) {
          const variant = variantMap.get(String(item.variantId));

          if (!variant) {
            throw new BadRequestException(`Variant không tồn tại: ${item.variantId}`);
          }

          const inventory = Array.isArray(variant.inventoryItems)
            ? variant.inventoryItems[0]
            : null;

          const availableQty = Number(inventory?.availableQty || 0);
          const neededQty = Number(qtyByVariantId[String(item.variantId)] || 0);

          // ✅ Cho phép tạo đơn / bán âm kho.
          // Nếu chi nhánh chưa có dòng tồn kho thì coi như tồn = 0,
          // đến bước trừ kho sẽ tự tạo inventoryItem và ghi âm.
          if (availableQty < neededQty) {
            addNegativeStockWarning({
              variantId: String(item.variantId),
              sku: variant.sku,
              availableQty,
              neededQty,
            });

            console.warn(
              `[ALLOW_NEGATIVE_ORDER] ${variant.sku} | branch=${branchId} | available=${availableQty} | needed=${neededQty}`
            );
          }
        }

        const rawPreparedItems = normalizedItems.map((item) => {
          const variant = variantMap.get(String(item.variantId));
          const qty = Number(item.quantity || 0);
          const unitPriceNumber = this.toNumber(variant.price);
          const lineTotalNumber = qty * unitPriceNumber;

          return {
            variantId: String(variant.id),
            productId: variant.product?.id ? String(variant.product.id) : null,
            sku: String(variant.sku || ""),
            productName: variant.product?.name || "Unknown Product",
            color: variant.color || null,
            size: variant.size || null,
            qty,
            unitPriceNumber,
            lineTotalNumber,
          };
        });

        const activePromotions = await this.promotionsService.getActivePromotions({
          branchId,
          salesChannel,
        });

        const promotionResult = this.promotionEngine.apply({
          items: rawPreparedItems.map((item) => ({
            productId: item.productId,
            variantId: item.variantId,
            quantity: item.qty,
            unitPrice: item.unitPriceNumber,
          })),
          promotions: activePromotions,
        });

        const totalAmount = promotionResult.subtotal;

        const preparedItems = rawPreparedItems.map((item) => ({
          variantId: item.variantId,
          sku: item.sku,
          productName: item.productName,
          color: item.color,
          size: item.size,
          qty: item.qty,
          unitPrice: new Prisma.Decimal(item.unitPriceNumber),
          lineTotal: new Prisma.Decimal(item.lineTotalNumber),
        }));

        const manualDiscountAmountNumber = this.toNumber(body.discountAmount || 0);
        const autoDiscountAmountNumber = this.toNumber(
          promotionResult.totalDiscountAmount || 0
        );
        const autoPromotionNote = Array.isArray(promotionResult.appliedPromotions)
          ? promotionResult.appliedPromotions
            .map((promotion: any) => `${promotion.name}: ${Number(promotion.discountAmount || 0).toLocaleString("vi-VN")}đ`)
            .join(", ")
          : "";
        const discountAmountNumber = manualDiscountAmountNumber + autoDiscountAmountNumber;
        const requestedShippingFeeNumber = this.toNumber(
          body.shippingFee ??
          body.shipFee ??
          body.deliveryFee ??
          body.shippingSnapshot?.shippingFee ??
          body.shippingSnapshot?.shipFee ??
          body.shippingSnapshot?.fee ??
          body.shippingSnapshot?.serviceFee ??
          0
        );

        const shippingFeeNumber = requestedShippingFeeNumber;

        const finalAmountNumber = Math.max(
          0,
          totalAmount - discountAmountNumber + shippingFeeNumber
        );

        if (posPayosRecord && (branchId !== posPayosRecord.branchId || salesChannel !== SalesChannel.POS || mode !== "approve" || finalAmountNumber !== posPayosRecord.total)) {
          throw new BadRequestException("Giá/khuyến mại hoặc chi nhánh đã thay đổi sau khi khách chuyển tiền. Giữ phiên payOS để đối soát; không tạo đơn sai số tiền.");
        }
        if (posPayosRecord?.receipt) {
          const snapshot=posPayosRecord.receipt;
          if (snapshot.subtotal!==totalAmount || snapshot.discount!==discountAmountNumber || snapshot.items.length!==rawPreparedItems.length || snapshot.items.some((line,index)=>{
            const current=rawPreparedItems[index];
            return line.sku!==current.sku || line.qty!==current.qty || line.price!==current.unitPriceNumber;
          })) throw new BadRequestException("Chi tiết giá trên bill đã thay đổi. Giữ phiên payOS để quản lý đối soát; không tạo đơn khác với bill đã in.");
        }
        const discountAmount = new Prisma.Decimal(discountAmountNumber);
        const shippingFee = new Prisma.Decimal(shippingFeeNumber);
        const finalAmount = new Prisma.Decimal(finalAmountNumber);

        const requestedPaidAmountNumber = this.toNumber(body.paidAmount || 0);

        const rawPayments = draftInput != null ? draftInput.payments : Array.isArray(body.payments)
          ? body.payments
          : body.paymentSourceId || requestedPaidAmountNumber > 0
            ? [
              {
                paymentSourceId: body.paymentSourceId
                  ? String(body.paymentSourceId)
                  : null,
                amount: requestedPaidAmountNumber,
                note: body.paymentNote || null,
              },
            ]
            : [];

        const cleanedPayments = rawPayments
          .map((paymentInput: any) => ({
            paymentSourceId:
              paymentInput?.paymentSourceId ||
                paymentInput?.sourceId ||
                paymentInput?.id
                ? String(
                  paymentInput?.paymentSourceId ||
                  paymentInput?.sourceId ||
                  paymentInput?.id
                )
                : null,
            amount: Number(
              paymentInput?.amount ??
              paymentInput?.value ??
              paymentInput?.paidAmount ??
              0
            ),
            note: paymentInput?.note || body.paymentNote || null,
            qrAccountId: String(paymentInput?.qrAccountId || ""),
            qrBankBin: String(paymentInput?.qrBankBin || ""),
            qrAccountNumber: String(paymentInput?.qrAccountNumber || ""),
          }))
          .filter((payment: any) => payment.amount > 0);

        const missingPaymentSource = cleanedPayments.find(
          (payment: any) => !payment.paymentSourceId
        );

        if (missingPaymentSource) {
          throw new BadRequestException(
            "Đã nhập tiền khách đã trả nhưng chưa chọn nguồn tiền."
          );
        }

        const paymentSourceIds: string[] = Array.from(
          new Set([...cleanedPayments.map((payment: any) => String(payment.paymentSourceId)), ...orderServices.map(extra => extra.sourceId).filter(Boolean)])
        );

        const paymentSources = paymentSourceIds.length
          ? await tx.paymentSource.findMany({
            where: { id: { in: paymentSourceIds } },
          })
          : [];

        const paymentSourceMap = new Map<string, any>(
          paymentSources.map((source: any) => [String(source.id), source])
        );

        for (const payment of cleanedPayments) {
          if (!paymentSourceMap.has(String(payment.paymentSourceId!))) {
            throw new BadRequestException(
              `Nguồn tiền không tồn tại: ${payment.paymentSourceId}`
            );
          }
        }

        if (body.isPosSale === true && !posPayosRecord && mode !== "draft" && branchId) {
          await this.assertConfiguredPosTransferRule(tx, branchId, customerPhone,
            finalAmountNumber, cleanedPayments, paymentSourceMap);
        }

        // Keep legacy POS for other banks even when the ledger source is the same.
        // Verify the account selection on the server; a linked account must use
        // a verified payOS intent. No changes to Website/COD or other sources.
        if (isPosSale && posPayosEnabled() && !posPayosRecord) {
          const candidates=cleanedPayments.filter((p:any)=>posPayosSourceAllowed(paymentSourceMap.get(String(p.paymentSourceId)))&&this.posPayosHasQrSelection(p));
          if(candidates.length){
            const accounts=await this.getPosBankAccounts(tx),channels=await this.posPayos().channels(tx);
            for(const payment of candidates){
              const account=this.posPayosSelectedAccount(payment,accounts);
              if(posPayosAccountAllowed(account,channels))throw new BadRequestException("Tài khoản QR này dùng payOS. Hãy in bill payOS và chờ xác nhận nhận tiền trước khi hoàn tất đơn.");
            }
          }
        }

        // Split the actual tender before applying the existing order payment cap.
        const serviceMemos: string[] = [];
        if (services.length) {
          const sum = cleanedPayments.reduce((n: number, p: any) => n + p.amount, 0);
          const serviceTotal = services.reduce((n, item) => n + item.amount, 0);
          if (!branchId || !Number.isSafeInteger(sum) || finalAmountNumber <= 0 ||
              sum !== finalAmountNumber + serviceTotal ||
              cleanedPayments.some((p: any) => {
                const source = paymentSourceMap.get(String(p.paymentSourceId));
                return !Number.isSafeInteger(p.amount) || !source?.isActive ||
                  (source.branchId && source.branchId !== branchId) || String(source.type).toUpperCase() === "COD";
              })) {
            throw new BadRequestException("Kiểm tra số tiền, chi nhánh và nguồn nhận dịch vụ.");
          }
          for (const item of services) {
            const row = cleanedPayments[item.index];
            if (!row || row.paymentSourceId !== item.sourceId || row.amount < item.amount) {
              throw new BadRequestException("Tổng dịch vụ vượt số tiền của nguồn đã chọn hoặc nguồn đã thay đổi.");
            }
            row.amount -= item.amount;
            serviceMemos.push(`Dịch vụ POS +${item.amount.toLocaleString("vi-VN")}đ · ${item.note.trim()}`);
          }
        }
        if (orderServices.length || deferDraftFinance) {
          const validSource = (id: string) => {
            const source = paymentSourceMap.get(id);
            return source?.isActive && (!source.branchId || source.branchId === branchId) &&
              String(source.type).toUpperCase() !== "COD";
          };
          const goodsPaid = cleanedPayments.reduce((sum: number, payment: any) => sum + payment.amount, 0);
          if (!branchId || !Number.isSafeInteger(goodsPaid) || goodsPaid > finalAmountNumber ||
              cleanedPayments.some((payment: any) => !Number.isSafeInteger(payment.amount) || !validSource(String(payment.paymentSourceId))) ||
              orderServices.some(extra => (mode !== "draft" || !!extra.sourceId.trim()) && !validSource(extra.sourceId))) {
            throw new BadRequestException("Kiểm tra tiền hàng và nguồn tiền thực thu của dịch vụ.");
          }
          for (const extra of orderServices) {
            serviceMemos.push(`${deferDraftFinance ? "Dịch vụ dự kiến" : "Dịch vụ đơn hàng"} +${extra.amount.toLocaleString("vi-VN")}đ · ${extra.note.trim()}`);
          }
        }
        const serviceMemo = serviceMemos.join(" | ");

        // Backend là nguồn sự thật cuối cùng cho số tiền phải thu.
        // Frontend có thể đang giữ promotion cũ/chưa kịp tải promotion mới, nên
        // tuyệt đối không lưu Payment/CashVoucher vượt quá finalAmount của đơn.
        // Ưu tiên các khoản đã thu thực tế (cash/bank/...) trước, COD chỉ nhận phần còn lại.
        let remainingPaymentAmount = Math.max(0, finalAmountNumber);
        const normalizedPaymentAmounts = new Map<number, number>();

        const allocatePayment = (index: number) => {
          const payment = cleanedPayments[index];
          const requestedAmount = Math.max(0, this.toNumber(payment?.amount));
          const amount = Math.min(requestedAmount, remainingPaymentAmount);

          normalizedPaymentAmounts.set(index, amount);
          remainingPaymentAmount = Math.max(0, remainingPaymentAmount - amount);
        };

        cleanedPayments.forEach((payment: any, index: number) => {
          const source = paymentSourceMap.get(String(payment.paymentSourceId!))!;
          if (String(source?.type || "").toUpperCase() !== "COD") {
            allocatePayment(index);
          }
        });

        cleanedPayments.forEach((payment: any, index: number) => {
          const source = paymentSourceMap.get(String(payment.paymentSourceId!))!;
          if (String(source?.type || "").toUpperCase() === "COD") {
            allocatePayment(index);
          }
        });

        const normalizedPayments = cleanedPayments
          .map((payment: any, index: number) => ({
            ...payment,
            amount: normalizedPaymentAmounts.get(index) || 0,
          }))
          .filter((payment: any) => payment.amount > 0);

        if(posPayosRecord){
          const intent=posPayosRecord, p=normalizedPayments[intent.paymentIndex];
          if(normalizedPayments.some((x:any)=>{const src=paymentSourceMap.get(String(x.paymentSourceId));return !src?.isActive||!!src.branchId&&src.branchId!==branchId;})||normalizedPayments.length!==cleanedPayments.length||normalizedPayments.reduce((n:number,x:any)=>n+x.amount,0)!==intent.total||!p||p.paymentSourceId!==intent.sourceId||p.amount!==intent.amount||normalizedPayments.some((x:any)=>String(paymentSourceMap.get(String(x.paymentSourceId))?.type||"").toUpperCase()==="COD"))throw new BadRequestException("Khoản thanh toán POS không khớp payOS.");
          p.note=[p.note,`payOS đã xác nhận · ${intent.code} · ${intent.linkId}`].filter(Boolean).join(" | ");
        }
        let totalPaid = 0;
        let hasCodPayment = false;

        for (const payment of normalizedPayments) {
          const source = paymentSourceMap.get(String(payment.paymentSourceId!))!;

          if (String(source?.type || "").toUpperCase() === "COD") {
            hasCodPayment = true;
          } else {
            totalPaid += Number(payment.amount || 0);
          }
        }

        let paymentStatus: PaymentStatus = PaymentStatus.UNPAID;

        if (hasCodPayment && totalPaid <= 0) {
          paymentStatus = PaymentStatus.PENDING_COD;
        } else if (totalPaid > 0 && totalPaid < finalAmountNumber) {
          paymentStatus = PaymentStatus.PARTIAL;
        } else if (totalPaid >= finalAmountNumber && finalAmountNumber > 0) {
          paymentStatus = PaymentStatus.PAID;
        }

        // POS / nhận tại cửa hàng chỉ tự hoàn thành khi đây là giao dịch thực sự.
        // Nếu người dùng bấm "Tạo nháp" thì phải giữ NEW + UNFULFILLED
        // và tuyệt đối chưa trừ kho.
        const shouldCompleteCounterSale =
          isInstantCounterSale && mode !== "draft";

        const initialPaymentStatus = deferDraftFinance ? PaymentStatus.UNPAID : paymentStatus;

        const initialFulfillmentStatus = shouldCompleteCounterSale
          ? FulfillmentStatus.FULFILLED
          : modeConfig.fulfillmentStatus;

        const initialOrderStatus = shouldCompleteCounterSale
          ? OrderStatus.COMPLETED
          : modeConfig.status;

        const order = await tx.order.create({
          data: {
            orderCode: posPayosRecord?.receipt?.orderCode || `ORD-${Date.now()}`,
            salesChannel,
            customerId,
            customerName: customerName || null,
            customerPhone: customerPhone || null,
            branchId,
            currency: "VND",
            createdByStaffId: user?.id || null,
            createdByStaffName: user?.name || user?.code || user?.username || null,
            soldAt: new Date(),

            totalAmount: new Prisma.Decimal(totalAmount),
            discountAmount,
            shippingFee,
            finalAmount,

            paymentStatus: initialPaymentStatus,
            fulfillmentStatus: initialFulfillmentStatus,
            status: initialOrderStatus,
            note: serviceMemo ? [body.note, serviceMemo].filter(Boolean).join(" | ") : body.note || null,
            source: body.source || null,
            omniConversationId: body.omniConversationId || null,
            quickOrderRequestId: body.quickOrderRequestId || null,

            customerAddressId: isInstantCounterSale
              ? null
              : shippingSnapshot.shippingAddressId || null,
            shippingRecipientName: isInstantCounterSale
              ? null
              : shippingSnapshot.shippingRecipientName || null,
            shippingPhone: isInstantCounterSale
              ? null
              : shippingSnapshot.shippingPhone || null,
            shippingAddressLine1: isInstantCounterSale
              ? null
              : shippingSnapshot.shippingAddressLine1 || null,
            shippingAddressLine2: isInstantCounterSale
              ? null
              : shippingSnapshot.shippingAddressLine2 || null,
            shippingWard: isInstantCounterSale
              ? null
              : shippingSnapshot.shippingWard || null,
            shippingDistrict: isInstantCounterSale
              ? null
              : shippingSnapshot.shippingDistrict || null,
            shippingCity: isInstantCounterSale
              ? null
              : shippingSnapshot.shippingCity ||
                shippingSnapshot.shippingProvince ||
                null,
            shippingProvince: isInstantCounterSale
              ? null
              : shippingSnapshot.shippingProvince ||
                shippingSnapshot.shippingCity ||
                null,
            shippingCountry: isInstantCounterSale
              ? null
              : shippingSnapshot.shippingCountry || null,
            shippingPostalCode: isInstantCounterSale
              ? null
              : shippingSnapshot.shippingPostalCode || null,
            shippingGhnDistrictId: isInstantCounterSale
              ? null
              : normalizedShippingGhnDistrictId,
            shippingGhnWardCode: isInstantCounterSale
              ? null
              : normalizedShippingGhnWardCode,
          },
        });

        await tx.orderItem.createMany({
          data: preparedItems.map((item) => ({
            orderId: order.id,
            variantId: item.variantId,
            sku: item.sku,
            productName: item.productName,
            color: item.color,
            size: item.size,
            qty: item.qty,
            unitPrice: item.unitPrice,
            lineTotal: item.lineTotal,
          })),
        });

        if (deferDraftFinance) {
          await tx.$executeRawUnsafe(
            `INSERT INTO "OrderDraftFinancial" ("orderId","payload") VALUES ($1,$2::jsonb)`,
            order.id, JSON.stringify({
              payments: normalizedPayments.map((p: any) => ({ paymentSourceId: String(p.paymentSourceId), amount: p.amount, note: p.note || null })),
              services: orderServices.map(p => ({ amount: p.amount, note: p.note.trim(), sourceId: p.sourceId })),
            }),
          );
        }
        if (!deferDraftFinance && normalizedPayments.length) {
          await tx.payment.createMany({
            data: normalizedPayments.map((payment: any, index: number) => {
              const source = paymentSourceMap.get(String(payment.paymentSourceId!))!;

              return {
                orderId: order.id,
                amount: new Prisma.Decimal(payment.amount),
                status:
                  source.type === "COD"
                    ? PaymentStatus.PENDING_COD
                    : PaymentStatus.PAID,
                method: source.name,
                paymentSourceId: payment.paymentSourceId,
                note: payment.note || null,
                ...(posPayosRecord && index === posPayosRecord.paymentIndex ? { transactionRef: `POS_PAYOS:${posPayosRecord.code}:${posPayosRecord.linkId}` } : {}),
                paidAt: source.type === "COD" ? null : new Date(),
              };
            }),
          });

          // POS cash voucher sync runs after the order transaction commits.
          // Keep CashVoucher out of the main order transaction to avoid PostgreSQL 25P02 rollback.
        }

        // A separate confirmed receipt is counted alongside Payment in Finance Daily.
        // Keep this in the order transaction, including when two receipts have equal amounts.
        for (const [i, extra] of (deferDraftFinance ? [] : [...services, ...orderServices]).entries()) {
          const voucherCode = await this.generateOrderCashVoucherCode(tx, "RECEIPT");
          await tx.$executeRawUnsafe(
            `INSERT INTO "CashVoucher" (
              "id","code","voucherCode","direction","voucherType","type","status",
              "branchId","paymentSourceId","amount","category","title","refType","orderRefId","note",
              "partnerName","partnerPhone","customerName","customerPhone",
              "createdById","createdByName","staffId","staffName","confirmedById","confirmedByName",
              "confirmedAt","createdAt","updatedAt"
            ) VALUES (
              $1,$2,$2,'IN','Dịch vụ POS','RECEIPT','CONFIRMED',
              $3,$4,$5,'Dịch vụ POS',$6,'POS_SERVICE',$7,$8,
              $9,$10,$9,$10,$11,$12,$11,$12,$11,$12,$13,$13,NOW()
            )`,
            `cv_service_${order.id}_${i+1}`, voucherCode, branchId, extra.sourceId, extra.amount,
            `${orderServices.length ? "Dịch vụ đơn hàng" : "Dịch vụ POS"} #${i+1} · ${order.orderCode}`, order.id, `${order.orderCode} | ${serviceMemos[i]}`,
            customerName || (orderServices.length ? "Khách hàng" : "Khách POS"), customerPhone || null, user?.id || null,
            user?.name || user?.code || null, order.createdAt,
          );
        }

        if(posPayosRecord) await this.posPayos().consume(tx,posPayosRecord,order);
        if (modeConfig.deductStockNow || shouldCompleteCounterSale) {
          for (const [variantId, qty] of Object.entries(qtyByVariantId)) {
            const deductQty = Number(qty || 0);

            if (deductQty <= 0) continue;

            const inventory = await tx.inventoryItem.findUnique({
              where: {
                variantId_branchId: {
                  variantId,
                  branchId,
                },
              },
              select: {
                availableQty: true,
              },
            });

            const beforeQty = Number(inventory?.availableQty || 0);
            const afterQty = beforeQty - deductQty;

            if (beforeQty < deductQty) {
              const variant = variantMap.get(String(variantId));
              addNegativeStockWarning({
                variantId: String(variantId),
                sku: variant?.sku,
                availableQty: beforeQty,
                neededQty: deductQty,
              });
            }

            await tx.inventoryItem.upsert({
              where: {
                variantId_branchId: {
                  variantId,
                  branchId,
                },
              },
              update: {
                availableQty: afterQty,
              },
              create: {
                variantId,
                branchId,
                availableQty: afterQty,
              },
            });

            await this.logInventoryMovement(tx, {
              variantId,
              type: InventoryMovementType.SALE,
              qty: -deductQty,
              beforeQty,
              afterQty,
              note: shouldCompleteCounterSale
                ? "Trừ kho bán tại quầy / khách nhận tại cửa hàng"
                : "Trừ kho khi xuất đơn",
              refType: "ORDER",
              refId: order.id,
              branchId,
            });
          }
        }

        if (customerId && mode !== "draft") {
          await tx.customer.update({
            where: { id: customerId },
            data: {
              totalOrders: {
                increment: 1,
              },
              totalSpent: {
                increment: new Prisma.Decimal(finalAmountNumber),
              },
              lastOrderAt: new Date(),
            },
          });
        }

        if (isInstantCounterSale) {
          return {
            ...order,
            items: preparedItems.map((item) => ({
              ...item,
              id: item.variantId,
              orderId: order.id,
              unitPrice: item.unitPrice,
              lineTotal: item.lineTotal,
            })),
            shipment: null,
            payments: (deferDraftFinance ? [] : normalizedPayments).map((payment: any,index:number) => {
              const source = paymentSourceMap.get(String(payment.paymentSourceId!))!;

              return {
                id: payment.paymentSourceId,
                orderId: order.id,
                amount: new Prisma.Decimal(payment.amount),
                status:
                  source.type === "COD"
                    ? PaymentStatus.PENDING_COD
                    : PaymentStatus.PAID,
                method: source.name,
                paymentSourceId: payment.paymentSourceId,
                paymentSource: source,
                note: payment.note || null,
                ...(posPayosRecord && index===posPayosRecord.paymentIndex ? {transactionRef:`POS_PAYOS:${posPayosRecord.code}:${posPayosRecord.linkId}`} : {}),
                paidAt: source.type === "COD" ? null : new Date(),
              };
            }),
            customer: customerId
              ? {
                id: customerId,
                fullName: customerName || null,
                phone: customerPhone || null,
              }
              : null,
          };
        }

        const completedOrder = await tx.order.findUnique({
          where: { id: order.id },
          include: {
            items: true,
            shipment: true,
            payments: {
              include: {
                paymentSource: true,
              },
            },
            customer: {
              select: {
                id: true,
                fullName: true,
                phone: true,
              },
            },
          },
        });

        return completedOrder || order;
      },
      {
        maxWait: 10000,
        timeout: 20000,
      }
    );

    let finalOrder = createdOrder;

    const snapshotPartner = String(
      body?.shippingSnapshot?.shippingPartner ||
      body?.shippingSnapshot?.carrier ||
      body?.shippingMethod ||
      ""
    ).toUpperCase();

    const frontendWillCreateCarrierShipment = [
      "GHN",
      "VIETTELPOST",
      "VIETTEL_POST",
      "VTP",
      "AHAMOVE",
    ].includes(snapshotPartner);

    if (
      mode === "ship" &&
      !frontendWillCreateCarrierShipment &&
      !this.isPickupLikeOrder(body, body?.salesChannel)
    ) {
      await this.createShipmentIfNeeded(createdOrder, body);

      // createShipmentIfNeeded gọi ShipmentService để tạo vận đơn và service đã set:
      // order.status = SHIPPED, order.fulfillmentStatus = PROCESSING,
      // shipment.shippingStatus = READY_TO_PICK nếu GHN chưa trả trạng thái rõ ràng.
      const reloadedOrder = await this.prisma.order.findUnique({
        where: { id: createdOrder.id },
        include: {
          items: true,
          shipment: true,
          payments: {
            include: {
              paymentSource: true,
            },
          },
          customer: {
            select: {
              id: true,
              fullName: true,
              phone: true,
            },
          },
        },
      });

      if (reloadedOrder) {
        finalOrder = reloadedOrder;
      }
    }

    const finalOrderAny = finalOrder as any;
    const finalSalesChannel = String(finalOrderAny?.salesChannel || "").toUpperCase();
    const finalStatus = String(finalOrderAny?.status || "").toUpperCase();

    if (finalSalesChannel === "POS" && finalStatus === "COMPLETED" && finalOrderAny?.branchId) {
      try {
        const finalOrderWithPayments = await this.prisma.order.findUnique({
          where: { id: finalOrderAny.id },
          include: {
            payments: {
              include: { paymentSource: true },
              orderBy: { createdAt: "asc" },
            },
          },
        });

        const finalOrderPayments = Array.isArray((finalOrderWithPayments as any)?.payments)
          ? (finalOrderWithPayments as any).payments
          : Array.isArray(finalOrderAny?.payments)
            ? finalOrderAny.payments
            : [];

        const paidPayments = finalOrderPayments
          .filter((payment: any) => {
            const sourceType = String(payment?.paymentSource?.type || payment?.sourceType || "").toUpperCase();

            return (
              payment?.paymentSourceId &&
              payment?.status === PaymentStatus.PAID &&
              sourceType !== "COD" &&
              this.toNumber(payment?.amount) > 0
            );
          })
          .map((payment: any) => ({
            paymentSourceId: payment.paymentSourceId,
            amount: this.toNumber(payment.amount),
            note: payment.note || null,
            paidAt: payment.paidAt || payment.createdAt || finalOrderAny.createdAt || null,
          }));

        if (paidPayments.length) {
          const paymentSourceMap = new Map<string, any>(
            finalOrderPayments
              .filter((payment: any) => payment?.paymentSourceId)
              .map((payment: any) => [
                String(payment.paymentSourceId),
                payment.paymentSource || {
                  id: payment.paymentSourceId,
                  name: payment.method,
                  type: payment.sourceType || "CASH",
                },
              ])
          );

          const voucherInput={order:finalOrderWithPayments||finalOrderAny,payments:paidPayments,paymentSourceMap,branchId:String(finalOrderAny.branchId),user,customerName:finalOrderAny.customerName,customerPhone:finalOrderAny.customerPhone};
          if(posPayosCode!==undefined){
            // DDL stays outside the voucher transaction as in the original POS implementation.
            await this.ensureOrderCashVoucherTable(this.prisma);
            await this.prisma.$transaction(async tx=>{
              const service=this.posPayos(),r=await service.lockForFinalization(tx,posPayosCode,service.staff(user));
              if(r.financeSynced)return;
              if(r.orderId!==String(finalOrderAny.id))throw new BadRequestException("Đơn payOS không khớp.");
              await tx.$queryRaw`SELECT "id" FROM "Order" WHERE "id" = ${String(finalOrderAny.id)} FOR UPDATE`;
              await this.createPosCashVouchers(tx,voucherInput,true);
              await service.markFinanceSynced(tx,r);
            },{maxWait:10000,timeout:20000});
          }else {
            await this.ensureOrderCashVoucherTable(this.prisma);
            await this.prisma.$transaction(async tx => {
              await tx.$queryRaw`SELECT "id" FROM "Order" WHERE "id" = ${String(finalOrderAny.id)} FOR UPDATE`;
              await this.createPosCashVouchers(tx, voucherInput, true);
            }, {maxWait:10000,timeout:20000});
          }
        }
      } catch (error) {
        console.error("[POS_CASH_VOUCHER_SYNC_FAILED]", {
          orderCode: finalOrderAny?.orderCode, posPayosCode,
          code: (error as any)?.code, databaseCode: (error as any)?.meta?.code,
          databaseMessage: (error as any)?.meta?.message || (error as any)?.message,
        });
        if(posPayosCode!==undefined)throw new BadRequestException("Đơn đã lưu và tiền đã nhận, nhưng chưa đồng bộ phiếu thu. Bấm thử hoàn tất lại; không thu tiền lần nữa.");
      }
    }
    if(posPayosCode!==undefined){const r=await this.posPayos().get(posPayosCode);if(!r?.financeSynced)throw new BadRequestException("Đơn đã lưu; chưa đồng bộ phiếu thu. Thử hoàn tất lại hoặc liên hệ quản lý.");}

    if (!resumedPosOrder) try {
      const orderForPush = finalOrder as any;

      void this.mobilePushService
        .notifyNewOrder({
          id: String(orderForPush?.id || ""),
          orderCode: orderForPush?.orderCode || "",
          finalAmount: Number(orderForPush?.finalAmount || 0),
          customerName:
            orderForPush?.customerName ||
            orderForPush?.shippingRecipientName ||
            "Khách lẻ",
          customerPhone:
            orderForPush?.customerPhone || orderForPush?.shippingPhone || "",
          branchId: orderForPush?.branchId || null,
          salesChannel: orderForPush?.salesChannel || "",
          createdByStaffName: orderForPush?.createdByStaffName || "",
          createdAt: orderForPush?.createdAt || new Date(),
        })
        .catch((error) => {
          console.error("[MOBILE_PUSH_NEW_ORDER_ASYNC_FAILED]", error);
        });
    } catch (error) {
      console.error("[MOBILE_PUSH_NEW_ORDER_FAILED]", error);
    }

    const [orderWithServices] = await this.attachOrderServiceDetails([finalOrder]);
    return {
      ...this.mapOrderResponse(orderWithServices),
      ...(deferDraftFinance
        ? { draftFinancialSaved: true, orderServiceDraftCount: orderServices.length, orderServiceReceiptCount: 0 }
        : orderServices.length ? { orderServiceReceiptCount: orderServices.length } : {}),
      negativeStockWarnings,
      hasNegativeStockWarning: negativeStockWarnings.length > 0,
    };
  }

  private normalizeOrderKeyword(value?: string | null) {
    return String(value || "").trim();
  }

  private normalizeOrderKeywordForContains(value?: string | null) {
    return this.normalizeOrderKeyword(value).replace(/[%_]/g, "");
  }

  private normalizeOrderKeywordPhone(value?: string | null) {
    const digits = String(value || "").replace(/\D/g, "").trim();
    return digits || "";
  }

  private isSalesChannelKeyword(keyword: string): keyword is SalesChannel {
    return (Object.values(SalesChannel) as string[]).includes(keyword.toUpperCase());
  }

  private buildExactOrderSearchWhere(keyword: string): Prisma.OrderWhereInput {
    const safeKeyword = this.normalizeOrderKeyword(keyword);
    const phoneKeyword = this.normalizeOrderKeywordPhone(safeKeyword);
    const exactOr: Prisma.OrderWhereInput[] = [
      { orderCode: { equals: safeKeyword, mode: "insensitive" } },
      { shipment: { is: { trackingCode: { equals: safeKeyword, mode: "insensitive" } } } },
      { items: { some: { sku: { equals: safeKeyword, mode: "insensitive" } } } },
    ];

    if (phoneKeyword) {
      exactOr.push({ customerPhone: { equals: phoneKeyword, mode: "insensitive" } });
      exactOr.push({ shippingPhone: { equals: phoneKeyword, mode: "insensitive" } });
    }

    return { OR: exactOr };
  }

  private buildBroadOrderSearchWhere(keyword: string): Prisma.OrderWhereInput {
    const safeKeyword = this.normalizeOrderKeywordForContains(keyword);
    const phoneKeyword = this.normalizeOrderKeywordPhone(safeKeyword);
    const broadOr: Prisma.OrderWhereInput[] = [
      { orderCode: { contains: safeKeyword, mode: "insensitive" } },
      { customerName: { contains: safeKeyword, mode: "insensitive" } },
      { customerPhone: { contains: safeKeyword, mode: "insensitive" } },
      { createdByStaffName: { contains: safeKeyword, mode: "insensitive" } },
      { note: { contains: safeKeyword, mode: "insensitive" } },
      { shippingRecipientName: { contains: safeKeyword, mode: "insensitive" } },
      { shippingPhone: { contains: safeKeyword, mode: "insensitive" } },
      { shippingAddressLine1: { contains: safeKeyword, mode: "insensitive" } },
      { shippingAddressLine2: { contains: safeKeyword, mode: "insensitive" } },
      { shippingWard: { contains: safeKeyword, mode: "insensitive" } },
      { shippingDistrict: { contains: safeKeyword, mode: "insensitive" } },
      { shippingCity: { contains: safeKeyword, mode: "insensitive" } },
      { shippingProvince: { contains: safeKeyword, mode: "insensitive" } },
      { shipment: { is: { trackingCode: { contains: safeKeyword, mode: "insensitive" } } } },
      { shipment: { is: { carrier: { contains: safeKeyword, mode: "insensitive" } } } },
      { items: { some: { sku: { contains: safeKeyword, mode: "insensitive" } } } },
      { items: { some: { productName: { contains: safeKeyword, mode: "insensitive" } } } },
    ];

    if (phoneKeyword && phoneKeyword !== safeKeyword) {
      broadOr.push({ customerPhone: { contains: phoneKeyword, mode: "insensitive" } });
      broadOr.push({ shippingPhone: { contains: phoneKeyword, mode: "insensitive" } });
    }

    if (this.isSalesChannelKeyword(safeKeyword)) {
      broadOr.push({ salesChannel: { equals: safeKeyword.toUpperCase() as SalesChannel } });
    }

    return { OR: broadOr };
  }


  private normalizeCodReconciliationFilter(value?: string | null) {
    return String(value || "")
      .split(/[,\|;]/g)
      .map((item) => item.trim().toUpperCase())
      .filter((item) => item && item !== "ALL");
  }

  private normalizeOrderListFilterValues(value?: string | null) {
    return Array.from(
      new Set(
        String(value || "")
          .split(/[\|,;]/g)
          .map((item) => item.trim())
          .filter(Boolean),
      ),
    );
  }

  private buildCreatedByStaffWhere(
    staffIds?: string | null,
    staffNames?: string | null,
  ): Prisma.OrderWhereInput | null {
    const ids = this.normalizeOrderListFilterValues(staffIds);
    const names = this.normalizeOrderListFilterValues(staffNames);
    const conditions: Prisma.OrderWhereInput[] = [];

    if (ids.length) {
      conditions.push({ createdByStaffId: { in: ids } });
    }

    if (names.length) {
      conditions.push({
        createdByStaffName: {
          in: names,
          mode: "insensitive",
        },
      });
    }

    return conditions.length ? { OR: conditions } : null;
  }

  private trueCodReconciliationStatusSql(alias = "s") {
    return `UPPER(COALESCE(${alias}."codReconciliationStatus", '')) IN (
      'PAID',
      'CONFIRMED',
      'RECONCILED',
      'COD_RECONCILED',
      'COD_RECONCILIATION_PAID',
      'USER_CONFIRMED'
    )
    OR UPPER(COALESCE(${alias}."codReconciliationIssue", '')) LIKE '%COD_RECONCILIATION_PAID%'
    OR UPPER(COALESCE(${alias}."codReconciliationIssue", '')) LIKE '%USER_CONFIRMED%'`;
  }

  private async findOrderIdsByCodReconciliationFilter(value?: string | null) {
    const selected = this.normalizeCodReconciliationFilter(value);
    if (!selected.length) return null;

    const trueSql = this.trueCodReconciliationStatusSql("s");
    // Một phiên GHN nhập tay đã xác nhận có thể không ghi được trạng thái lên Shipment.
    const confirmedInHistorySql = `EXISTS (
      SELECT 1 FROM "GhnCodReconciliationRow" g
      WHERE UPPER(COALESCE(g."actionStatus", '')) IN ('CONFIRMED', 'PAID')
        AND (g."orderId" = o."id" OR g."orderCode" = o."orderCode" OR g."customerOrderCode" = o."orderCode")
    )`;
    const conditions: string[] = [];

    for (const item of selected) {
      if (item === "RECONCILED") {
        conditions.push(`((${trueSql}) OR ${confirmedInHistorySql})`);
        continue;
      }

      if (item === "NOT_RECONCILED") {
        // MATCHED/MATCHED_BY_PARTIAL_DELIVERY chỉ là trạng thái khớp nháp khi chạy đối soát,
        // chưa phải trạng thái đã chốt. Vì vậy chỉ loại các trạng thái thật sự đã xác nhận/thanh toán.
        conditions.push(`(NOT (${trueSql}) AND NOT ${confirmedInHistorySql})`);
        continue;
      }

      if (item === "MISMATCH") {
        conditions.push(`(
          UPPER(COALESCE(s."codReconciliationStatus", '')) = 'MISMATCH'
          OR UPPER(COALESCE(s."codReconciliationIssue", '')) LIKE '%COD_MISMATCH%'
          OR UPPER(COALESCE(s."codReconciliationIssue", '')) LIKE '%FEE_MISMATCH%'
          OR UPPER(COALESCE(s."codReconciliationIssue", '')) LIKE '%PARTIAL_DELIVERY_AMOUNT_MISMATCH%'
        )`);
        continue;
      }

      if (item === "NOT_FOUND") {
        conditions.push(`(
          UPPER(COALESCE(s."codReconciliationStatus", '')) = 'NOT_FOUND'
          OR UPPER(COALESCE(s."codReconciliationIssue", '')) LIKE '%NOT_FOUND_INTERNAL_ORDER%'
        )`);
        continue;
      }

      if (item === "SAVED") {
        conditions.push(`(
          UPPER(COALESCE(s."codReconciliationStatus", '')) = 'SAVED'
          OR UPPER(COALESCE(s."codReconciliationIssue", '')) LIKE '%BATCH_SAVED%'
        )`);
      }
    }

    if (!conditions.length) return null;

    try {
      const rows = await this.prisma.$queryRawUnsafe<Array<{ orderId: string }>>(
        `
          SELECT DISTINCT o."id" AS "orderId"
          FROM "Order" o
          LEFT JOIN "Shipment" s ON s."orderId" = o."id"
          WHERE ${conditions.map((condition) => `(${condition})`).join(" OR ")}
        `,
      );

      return rows
        .map((row) => String(row.orderId || "").trim())
        .filter(Boolean);
    } catch (error) {
      // Nếu môi trường nào chưa có cột đối soát COD trên Shipment thì không làm chết danh sách đơn.
      console.warn(
        "[ORDERS_COD_RECONCILIATION_FILTER_SKIP]",
        error instanceof Error ? error.message : error,
      );
      return null;
    }
  }

  // Ghép COD giao một phần theo orderId ở API danh sách (1 query cho cả trang).
  // Không ghi lại COD GHN, không sửa phiếu PDL hoặc chứng từ đối soát.
  private async attachPartialDeliveryCodToList<T extends any>(orders: T[]): Promise<T[]> {
    if (!orders.length) return orders;
    const orderIds = orders.map((order: any) => String(order.id || "")).filter(Boolean);
    const orderCodes = orders.map((order: any) => String(order.orderCode || "")).filter(Boolean);
    if (!orderIds.length) return orders;
    try {
      // Đối chiếu bằng cả ID và mã đơn: các phiếu PDL cũ có thể lưu khóa
      // không đồng nhất nhưng vẫn giữ orderCode chuẩn của đơn gốc.
      const records = await this.prisma.partialDeliveryRecord.findMany({
        where: { OR: [{ orderId: { in: orderIds } }, { orderCode: { in: orderCodes } }] },
        select: { orderId: true, orderCode: true, originalCod: true, adjustedCod: true, createdAt: true },
        orderBy: { createdAt: "desc" },
      });
      const latestByKey = new Map<string, number>();
      for (const record of records) {
        const adjusted = Number(record.adjustedCod);
        const original = Number(record.originalCod);
        if (!Number.isFinite(adjusted) || adjusted < 0 ||
            !Number.isFinite(original) || original < adjusted) continue;
        for (const key of [String(record.orderId || ""), String(record.orderCode || "")]) {
          if (key && !latestByKey.has(key)) latestByKey.set(key, adjusted);
        }
      }
      return orders.map((order: any) => {
        const adjusted = latestByKey.get(String(order.id)) ?? latestByKey.get(String(order.orderCode));
        if (adjusted === undefined) return order;
        return {
          ...order,
          isPartialDelivery: true, // Chỉ đánh dấu trong dữ liệu trả về, không update DB.
          effectivePartialDeliveryCod: adjusted,
          shopActualReceived: Math.max(0, Math.round(adjusted - this.getCarrierShippingFee(order))),
        };
      });
    } catch (error) {
      console.warn("[ORDERS_PARTIAL_COD_LIST_SKIP]", error instanceof Error ? error.message : error);
      return orders;
    }
  }

  private async attachCodReconciliationFields<T extends any>(orders: T[]): Promise<T[]> {
    if (!orders.length) return orders;

    const ids = orders
      .map((order: any) => String(order?.id || "").replace(/'/g, "''"))
      .filter(Boolean);

    if (!ids.length) return orders;

    try {
      // Phiên nhập tay có thể lưu mã đơn nhưng thiếu shipmentId/orderId.
      // Đọc các dòng đã xác nhận theo lô, chỉ để hiển thị; không ghi Payment/Shipment.
      const orderIds = orders.map((order: any) => String(order?.id || "")).filter(Boolean);
      const orderCodes = orders.map((order: any) => String(order?.orderCode || "")).filter(Boolean);
      const confirmedRows: any[] = await (this.prisma as any).ghnCodReconciliationRow.findMany({
        where: {
          actionStatus: { in: ["CONFIRMED", "PAID"] },
          OR: [
            { orderId: { in: orderIds } },
            { orderCode: { in: orderCodes } },
            { customerOrderCode: { in: orderCodes } },
          ],
        },
        select: {
          id: true, orderId: true, orderCode: true, customerOrderCode: true,
          actionStatus: true, confirmedAt: true, paidAt: true,
          batchId: true, codAmount: true, issues: true, createdAt: true,
        },
        orderBy: { createdAt: "desc" },
      }).catch((error: any) => {
        console.warn("[ORDERS_GHN_CONFIRMED_ROWS_SKIP]", error instanceof Error ? error.message : error);
        return [];
      });
      const confirmedByOrder = new Map<string, any>();
      for (const row of confirmedRows) {
        for (const key of [row.orderId, row.orderCode, row.customerOrderCode]) {
          if (key && !confirmedByOrder.has(String(key))) confirmedByOrder.set(String(key), row);
        }
      }

      const rows = await this.prisma.$queryRawUnsafe<
        Array<{
          orderId: string;
          codReconciliationStatus: string | null;
          codReconciledAt: Date | null;
          codReconciliationBatchId: string | null;
          codReconciliationRowId: string | null;
          codReconciliationIssue: string | null;
          codReconciliationAmount: Prisma.Decimal | number | string | null;
        }>
      >(
        `
          SELECT
            "orderId",
            "codReconciliationStatus",
            "codReconciledAt",
            "codReconciliationBatchId",
            "codReconciliationRowId",
            "codReconciliationIssue",
            "codReconciliationAmount"
          FROM "Shipment"
          WHERE "orderId" IN (${ids.map((id) => `'${id}'`).join(",")})
        `,
      );
      const byShipment = new Map(rows.map((row) => [String(row.orderId), row]));

      return orders.map((order: any) => {
        const stored = byShipment.get(String(order.id));
        const confirmed = confirmedByOrder.get(String(order.id)) || confirmedByOrder.get(String(order.orderCode));
        const storedStatus = String(stored?.codReconciliationStatus || "").toUpperCase();
        const alreadyFinal = ["PAID", "CONFIRMED", "RECONCILED", "COD_RECONCILED", "COD_RECONCILIATION_PAID", "USER_CONFIRMED"].includes(storedStatus);
        const useConfirmedFallback = Boolean(confirmed) && !alreadyFinal;
        if (!stored && !useConfirmedFallback) return order;

        const status = useConfirmedFallback ? String(confirmed.actionStatus) : stored?.codReconciliationStatus || null;
        const recordedAmount = useConfirmedFallback
          ? Number(confirmed.codAmount || 0)
          : this.toNumber(stored?.codReconciliationAmount);
        const carrier = String(order?.shipment?.carrier || "").toUpperCase();
        const amount = !useConfirmedFallback && carrier.includes("AHAMOVE")
          ? this.getShopActualReceived(order)
          : recordedAmount;
        const reconciledAt = useConfirmedFallback
          ? confirmed.confirmedAt || confirmed.paidAt || null
          : stored?.codReconciledAt || null;
        const batchId = useConfirmedFallback ? confirmed.batchId : stored?.codReconciliationBatchId || null;
        const rowId = useConfirmedFallback ? confirmed.id : stored?.codReconciliationRowId || null;
        const issues = useConfirmedFallback
          ? (Array.isArray(confirmed.issues) ? confirmed.issues.join(", ") : String(confirmed.issues || ""))
          : stored?.codReconciliationIssue || null;

        return {
          ...order,
          shopActualReceived: this.getShopActualReceived(order),
          shipmentCodReconciliationStatus: status,
          shipmentCodReconciledAt: reconciledAt,
          shipmentCodReconciliationBatchId: batchId,
          shipmentCodReconciliationRowId: rowId,
          shipmentCodReconciliationIssue: issues,
          shipmentCodReconciliationAmount: amount,
          shipment: order.shipment
            ? {
                ...order.shipment,
                codReconciliationStatus: status,
                codReconciledAt: reconciledAt,
                codReconciliationBatchId: batchId,
                codReconciliationRowId: rowId,
                codReconciliationIssue: issues,
                codReconciliationAmount: amount,
              }
            : order.shipment,
        };
      });
    } catch (error) {
      console.warn(
        "[ORDERS_COD_RECONCILIATION_ATTACH_SKIP]",
        error instanceof Error ? error.message : error,
      );
      return orders;
    }
  }

  // Danh sách đơn: đối chiếu theo lô, tránh N+1 và tuyệt đối không ghi tiền/kho.
  // Chỉ cấn trừ khi duy nhất một RTN hoàn tất khớp số COD giảm của phiếu PDL.
  private async attachReturnSettlementToList<T extends any>(orders: T[]): Promise<T[]> {
    const partialOrders = orders.filter((o: any) => o.isPartialDelivery === true);
    if (!partialOrders.length) return orders;
    const ids = partialOrders.map((o: any) => String(o.id));
    try {
      const [records, returns] = await Promise.all([
        this.prisma.partialDeliveryRecord.findMany({
          where: { orderId: { in: ids } },
          select: { orderId: true, originalCod: true, adjustedCod: true, createdAt: true },
        }),
        this.prisma.returnExchange.findMany({
          where: { originalOrderId: { in: ids }, status: "COMPLETED" },
          select: { id: true, originalOrderId: true, returnAmount: true },
        }),
      ]);
      const returnsByOrder = new Map<string, typeof returns>();
      for (const rtn of returns) {
        const key = String(rtn.originalOrderId);
        returnsByOrder.set(key, [...(returnsByOrder.get(key) || []), rtn]);
      }
      const credits = new Map<string, number>();
      const usedReturnIds = new Set<string>();
      for (const record of [...records].sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime())) {
        const difference = Math.max(0, this.toNumber(record.originalCod) - this.toNumber(record.adjustedCod));
        if (!difference) continue;
        const candidates = (returnsByOrder.get(String(record.orderId)) || []).filter(
          rtn => !usedReturnIds.has(rtn.id) && Math.abs(this.toNumber(rtn.returnAmount) - difference) <= 1,
        );
        if (candidates.length !== 1) continue;
        usedReturnIds.add(candidates[0].id);
        credits.set(String(record.orderId), (credits.get(String(record.orderId)) || 0) + difference);
      }
      return orders.map((order: any) => {
        if (!credits.has(String(order.id))) return order;
        const paid = Array.isArray(order.payments) ? order.payments.reduce((sum: number, p: any) =>
          sum + (["PAID", "PARTIAL"].includes(String(p.status || "").toUpperCase()) ? Math.max(0, this.toNumber(p.amount)) : 0), 0) : 0;
        const before = Math.max(0, this.toNumber(order.finalAmount) - paid);
        return { ...order, remainingDueAfterReturns: Math.max(0, before - (credits.get(String(order.id)) || 0)) };
      });
    } catch (error) {
      console.warn("[ORDERS_SETTLEMENT_LIST_SKIP]", error instanceof Error ? error.message : error);
      return orders;
    }
  }

  private buildFastOrderListSelect(): Prisma.OrderSelect {
    return {
      id: true,
      orderCode: true,
      salesChannel: true,
      customerName: true,
      customerPhone: true,
      branchId: true,
      createdByStaffId: true,
      createdByStaffName: true,
      soldAt: true,
      totalAmount: true,
      discountAmount: true,
      shippingFee: true,
      finalAmount: true,
      isPartialDelivery: true,
      paymentStatus: true,
      fulfillmentStatus: true,
      status: true,
      note: true,
      customerAddressId: true,
      shippingRecipientName: true,
      shippingPhone: true,
      shippingAddressLine1: true,
      shippingAddressLine2: true,
      shippingWard: true,
      shippingDistrict: true,
      shippingCity: true,
      shippingProvince: true,
      shippingCountry: true,
      shippingPostalCode: true,
      createdAt: true,
      updatedAt: true,
      items: {
        select: {
          id: true,
          qty: true,
          sku: true,
          productName: true,
          color: true,
          size: true,
        },
      },
      shipment: {
        select: {
          id: true,
          carrier: true,
          trackingCode: true,
          shippingStatus: true,
          partnerStatus: true,
          metadata: true,
          codAmount: true,
          shippingFee: true,
        },
      },
      payments: {
        select: {
          id: true,
          method: true,
          amount: true,
          status: true,
          paidAt: true,
          paymentSourceId: true,
          paymentSource: {
            select: {
              id: true,
              code: true,
              name: true,
              type: true,
              branchId: true,
            },
          },
        },
      },
    };
  }

  // Dòng lịch sử đổi/trả trên danh sách đơn: lần theo exchangeOrderId để thấy cả các lần đổi tiếp.
  // Chỉ đọc dữ liệu đã lưu, không thay đổi thanh toán, COD hoặc tồn kho.
  private async attachReturnAndPartialBadgesToList<T extends any>(orders: T[]): Promise<T[]> {
    if (!orders.length) return orders;
    const rootIds = orders.map((order: any) => String(order.id)).filter(Boolean);
    try {
      const [partialRecords, firstTickets] = await Promise.all([
        this.prisma.partialDeliveryRecord.findMany({
          where: { orderId: { in: rootIds } },
          select: { orderId: true, code: true, reason: true, note: true, createdAt: true },
          orderBy: { createdAt: "desc" },
        }),
        this.prisma.returnExchange.findMany({
          where: { originalOrderId: { in: rootIds }, status: { not: "CANCELLED" } },
          select: {
            id: true, code: true, originalOrderId: true, exchangeOrderId: true,
            exchangeOrderCode: true, exchangeTrackingCode: true,
            status: true, note: true, createdAt: true,
            items: { select: { itemType: true, productName: true, sku: true, qty: true } },
          },
          orderBy: { createdAt: "asc" },
        }),
      ]);
      const allTickets: any[] = [...firstTickets];
      const seenTicketIds = new Set(allTickets.map((t) => String(t.id)));
      const seenOrderIds = new Set(rootIds);
      let frontier = [...new Set(firstTickets.map(t => String(t.exchangeOrderId || "")).filter(Boolean))];
      // Giới hạn số cấp/phần tử, tránh lặp vòng hoặc truy vấn lịch sử không giới hạn.
      for (let depth = 0; depth < 8 && frontier.length && seenOrderIds.size < 1000; depth++) {
        frontier = frontier.filter(id => !seenOrderIds.has(id)).slice(0, 1000 - seenOrderIds.size);
        if (!frontier.length) break;
        frontier.forEach(id => seenOrderIds.add(id));
        const next = await this.prisma.returnExchange.findMany({
          where: { originalOrderId: { in: frontier }, status: { not: "CANCELLED" } },
          select: {
            id: true, code: true, originalOrderId: true, exchangeOrderId: true,
            exchangeOrderCode: true, exchangeTrackingCode: true,
            status: true, note: true, createdAt: true,
            items: { select: { itemType: true, productName: true, sku: true, qty: true } },
          },
          orderBy: { createdAt: "asc" },
        });
        for (const ticket of next) {
          if (seenTicketIds.has(String(ticket.id))) continue;
          seenTicketIds.add(String(ticket.id));
          allTickets.push(ticket);
        }
        frontier = next.map(t => String(t.exchangeOrderId || "")).filter(Boolean);
      }
      const exchangeIds = [...new Set(allTickets.map(t => String(t.exchangeOrderId || "")).filter(Boolean))];
      const exchangeOrders = exchangeIds.length ? await this.prisma.order.findMany({
        where: { id: { in: exchangeIds } },
        select: {
          id: true, orderCode: true, status: true, paymentStatus: true,
          fulfillmentStatus: true, createdAt: true,
          shipment: { select: { shippingStatus: true, carrier: true, trackingCode: true } },
        },
      }) : [];
      const orderById = new Map(exchangeOrders.map(o => [String(o.id), o] as const));
      const ticketsBySource = new Map<string, any[]>();
      for (const ticket of allTickets) {
        const sourceId = String(ticket.originalOrderId);
        const list = ticketsBySource.get(sourceId) || [];
        list.push(ticket);
        ticketsBySource.set(sourceId, list);
      }
      const rtnByOrder = new Map<string, any[]>();
      for (const rootId of rootIds) {
        const history: any[] = [];
        const visited = new Set<string>();
        const walk = (sourceId: string, depth: number) => {
          if (depth > 8 || visited.has(sourceId)) return;
          visited.add(sourceId);
          const tickets = (ticketsBySource.get(sourceId) || []).slice().sort(
            (a, b) => +new Date(a.createdAt) - +new Date(b.createdAt),
          );
          for (const ticket of tickets) {
            const exchange = ticket.exchangeOrderId ? orderById.get(String(ticket.exchangeOrderId)) : null;
            history.push({
              id: ticket.id, code: ticket.code, originalOrderId: sourceId,
              status: ticket.status, note: ticket.note,
              createdAt: ticket.createdAt, depth,
              exchangeOrderId: ticket.exchangeOrderId || null,
              exchangeOrderCode: exchange?.orderCode || ticket.exchangeOrderCode || null,
              exchangeStatus: exchange?.status || null,
              exchangePaymentStatus: exchange?.paymentStatus || null,
              exchangeFulfillmentStatus: exchange?.fulfillmentStatus || null,
              exchangeShippingStatus: exchange?.shipment?.shippingStatus || null,
              exchangeCarrier: exchange?.shipment?.carrier || null,
              exchangeTrackingCode: exchange?.shipment?.trackingCode || ticket.exchangeTrackingCode || null,
              items: ticket.items.map((item) => ({
                type: item.itemType, name: item.productName || item.sku || "Sản phẩm",
                sku: item.sku, qty: Number(item.qty || 0),
              })),
            });
            if (ticket.exchangeOrderId) walk(String(ticket.exchangeOrderId), depth + 1);
          }
        };
        walk(rootId, 0);
        rtnByOrder.set(rootId, history);
      }
      const pdlByOrder = new Map<string, any[]>();
      for (const record of partialRecords) {
        const key = String(record.orderId);
        const existing = pdlByOrder.get(key) || [];
        existing.push({ code: record.code, note: record.note || record.reason || null });
        pdlByOrder.set(key, existing);
      }
      return orders.map((order: any) => ({
        ...order,
        returnTicketSummaries: rtnByOrder.get(String(order.id)) || [],
        partialDeliverySummaries: pdlByOrder.get(String(order.id)) || [],
      }));
    } catch (error) {
      console.warn("[ORDER_RETURN_TIMELINE_SKIP]", error instanceof Error ? error.message : error);
      return orders;
    }
  }

  private mapOrderListResponse(order: any) {
    return {
      ...order,
      totalAmount: this.toNumber(order.totalAmount),
      discountAmount: this.toNumber(order.discountAmount),
      shippingFee: this.toNumber(order.shippingFee),
      finalAmount: this.toNumber(order.finalAmount),
      shopActualReceived: this.getShopActualReceived(order),
      effectiveCustomerCollection: this.getEffectiveCustomerCollection(order),
      createdAt: order.createdAt,
      updatedAt: order.updatedAt,
      soldAt: order.soldAt || null,
      items: Array.isArray(order.items)
        ? order.items.map((item: any) => ({
          ...item,
          qty: Number(item.qty || 0),
        }))
        : [],
      itemCount: Array.isArray(order.items)
        ? order.items.reduce(
          (sum: number, item: any) => sum + Number(item.qty || 0),
          0
        )
        : 0,
      payments: Array.isArray(order.payments)
        ? order.payments.map((payment: any) => ({
          ...payment,
          amount: this.toNumber(payment.amount),
          sourceName: payment.paymentSource?.name || payment.method || null,
          sourceCode: payment.paymentSource?.code || null,
          sourceType: payment.paymentSource?.type || null,
          paidAt: payment.paidAt || null,
        }))
        : [],
      shipment: order.shipment
        ? {
          ...order.shipment,
          shippingFee: this.toNumber(order.shipment.shippingFee),
          codAmount: this.toNumber(order.shipment.codAmount),
        }
        : null,
    };
  }

  private resolveVietnamDatePreset(preset?: string | null) {
    const key = String(preset || "").trim().toLowerCase();
    if (!["today", "yesterday", "7d", "30d"].includes(key)) {
      return { dateFrom: "", dateTo: "" };
    }

    // Tính ngày theo múi giờ Việt Nam ở backend, không phụ thuộc timezone của máy chạy app.
    const now = new Date();
    const vietnamNow = new Date(
      now.toLocaleString("en-US", { timeZone: "Asia/Ho_Chi_Minh" }),
    );

    const from = new Date(vietnamNow);
    const to = new Date(vietnamNow);

    if (key === "yesterday") {
      from.setDate(from.getDate() - 1);
      to.setDate(to.getDate() - 1);
    } else if (key === "7d") {
      from.setDate(from.getDate() - 6);
    } else if (key === "30d") {
      from.setDate(from.getDate() - 29);
    }

    const ymd = (date: Date) =>
      [
        date.getFullYear(),
        String(date.getMonth() + 1).padStart(2, "0"),
        String(date.getDate()).padStart(2, "0"),
      ].join("-");

    return {
      dateFrom: ymd(from),
      dateTo: ymd(to),
    };
  }

  private parseVietnamDateBoundary(value: string, boundary: "start" | "end") {
    const normalized = String(value || "").trim();
    if (!normalized) return null;

    // Query từ UI dùng YYYY-MM-DD. Phải hiểu theo ngày Việt Nam, không phải UTC.
    // Ví dụ 29/07 tại Việt Nam tương ứng 28/07 17:00Z -> 29/07 16:59:59.999Z.
    if (/^\d{4}-\d{2}-\d{2}$/.test(normalized)) {
      const suffix = boundary === "start" ? "T00:00:00.000+07:00" : "T23:59:59.999+07:00";
      const parsed = new Date(`${normalized}${suffix}`);
      return Number.isNaN(parsed.getTime()) ? null : parsed;
    }

    const parsed = new Date(normalized);
    if (Number.isNaN(parsed.getTime())) return null;
    return parsed;
  }

  private buildOrderBaseWhereForList(params: Pick<GetOrdersParams, "branchId" | "orderStatus" | "paymentStatus" | "dateFrom" | "dateTo">) {
    const baseWhere: Prisma.OrderWhereInput = {};
    const { branchId = "", orderStatus = "", paymentStatus = "", dateFrom = "", dateTo = "" } = params;

    if (branchId && branchId !== "ALL") {
      baseWhere.branchId = branchId;
    }

    if (orderStatus && orderStatus !== "ALL") {
      baseWhere.status = orderStatus as OrderStatus;
    }

    if (paymentStatus && paymentStatus !== "ALL") {
      baseWhere.paymentStatus = paymentStatus as PaymentStatus;
    }

    if (dateFrom || dateTo) {
      const fromBoundary = this.parseVietnamDateBoundary(dateFrom, "start");
      const toBoundary = this.parseVietnamDateBoundary(dateTo, "end");

      if (fromBoundary || toBoundary) {
        baseWhere.createdAt = {};
        if (fromBoundary) {
          (baseWhere.createdAt as Prisma.DateTimeFilter).gte = fromBoundary;
        }
        if (toBoundary) {
          (baseWhere.createdAt as Prisma.DateTimeFilter).lte = toBoundary;
        }
      }
    }

    return baseWhere;
  }

  private shipmentStatusTextWhere(words: string[]): Prisma.OrderWhereInput {
    return {
      shipment: {
        is: {
          OR: words.flatMap((word) => [
            { shippingStatus: { contains: word, mode: "insensitive" } },
            { partnerStatus: { contains: word, mode: "insensitive" } },
            { note: { contains: word, mode: "insensitive" } },
          ]),
        },
      },
    };
  }

  private buildQuickStatusWhere(quickStatus?: string | null): Prisma.OrderWhereInput | null {
    const status = String(quickStatus || "").trim().toUpperCase();
    if (!status || status === "ALL") return null;

    const forwardWords = [
      "CREATED",
      "READY_TO_PICK",
      "WAITING_TO_PICK",
      "PICKING",
      "PICKED",
      "STORING",
      "SORTING",
      "TRANSPORT",
      "IN_TRANSIT",
      "DELIVERING",
      "READY_TO_DELIVER",
      "WAITING_TO_DELIVER",
      "IN_PROCESS",
    ];

    if (status === "WAITING_APPROVE") return { status: OrderStatus.NEW };
    if (status === "WAITING_PAYMENT") {
      return { paymentStatus: { in: [PaymentStatus.UNPAID, PaymentStatus.PARTIAL, PaymentStatus.PENDING_COD] } };
    }
    if (status === "WAITING_PACKING") return { status: OrderStatus.PACKING };
    if (status === "WAITING_SHIP") return { status: { in: [OrderStatus.APPROVED, OrderStatus.PACKING] } };
    if (status === "DELIVERING") {
      return {
        OR: [
          { status: OrderStatus.SHIPPED },
          this.shipmentStatusTextWhere(forwardWords),
        ],
      };
    }
    if (status === "SOON_DELIVERY") {
      return this.shipmentStatusTextWhere(["DELIVERING", "READY_TO_DELIVER", "WAITING_TO_DELIVER", "DANG GIAO", "DANG PHAT"]);
    }
    if (status === "FAIL") {
      return {
        AND: [
          { status: { not: OrderStatus.CANCELLED } },
          {
            OR: [
              { paymentStatus: PaymentStatus.FAILED },
              this.shipmentStatusTextWhere(["FAIL", "FAILED", "EXCEPTION", "LOST", "DAMAGE", "KHONG THANH CONG", "THAT BAI"]),
            ],
          },
        ],
      };
    }
    if (status === "REDELIVERY") {
      return {
        AND: [
          { status: { not: OrderStatus.CANCELLED } },
          {
            OR: [
              this.shipmentStatusTextWhere(["REDELIVERY", "GIAO LAI", "FAIL", "RETURN", "WAITING_TO_RETURN"]),
              { note: { contains: "giao lại", mode: "insensitive" } },
              { note: { contains: "redelivery", mode: "insensitive" } },
            ],
          },
        ],
      };
    }
    if (status === "LOCAL_DELIVERY") {
      return {
        shipment: {
          is: {
            OR: ["AHAMOVE", "GRAB", "SHIPPER", "INTERNAL"].map((carrier) => ({
              carrier: { contains: carrier, mode: "insensitive" },
            })),
          },
        },
      };
    }

    return null;
  }

  async getQuickStatusCounts(
    params: Pick<GetOrdersParams, "branchId" | "dateFrom" | "dateTo"> = {},
    user?: any,
  ) {
    const baseWhere = this.buildOrderBaseWhereForList({
      branchId: params.branchId || "",
      dateFrom: params.dateFrom || "",
      dateTo: params.dateTo || "",
    });

    const scopedBaseWhere = this.buildOrderWhereByUser(user, baseWhere);

    const countFor = async (quickStatus: string) => {
      const quickWhere = this.buildQuickStatusWhere(quickStatus);
      const where = quickWhere
        ? ({ AND: [scopedBaseWhere, quickWhere] } as Prisma.OrderWhereInput)
        : scopedBaseWhere;
      return this.prisma.order.count({ where });
    };

    const [
      waitingApprove,
      waitingPayment,
      waitingPacking,
      waitingShip,
      delivering,
      soonDelivery,
      failed,
      redelivery,
      localDelivery,
    ] = await Promise.all([
      countFor("WAITING_APPROVE"),
      countFor("WAITING_PAYMENT"),
      countFor("WAITING_PACKING"),
      countFor("WAITING_SHIP"),
      countFor("DELIVERING"),
      countFor("SOON_DELIVERY"),
      countFor("FAIL"),
      countFor("REDELIVERY"),
      countFor("LOCAL_DELIVERY"),
    ]);

    return {
      waitingApprove,
      waitingPayment,
      waitingPacking,
      waitingShip,
      delivering,
      soonDelivery,
      failed,
      redelivery,
      localDelivery,
    };
  }

  async getOrderFilterOptions(user?: any) {
    const scoped = this.buildOrderWhereByUser(user, {});
    const [carriers, channels, paymentSources] = await Promise.all([
      this.prisma.order.findMany({ where: { AND: [scoped, { shipment: { isNot: null } }] },
        distinct: ["id"], select: { shipment: { select: { carrier: true } } }, take: 10000 }),
      this.prisma.order.findMany({ where: scoped, distinct: ["salesChannel"], select: { salesChannel: true } }),
      this.prisma.paymentSource.findMany({
        select: { id: true, name: true, code: true, type: true, branchId: true, isActive: true },
        orderBy: { name: "asc" },
      }),
    ]);
    return {
      shippingPartners: Array.from(new Set(carriers.map(row => String(row.shipment?.carrier || "").trim()).filter(Boolean))),
      salesChannels: channels.map(row => String(row.salesChannel || "")).filter(Boolean),
      paymentSources: paymentSources.filter(row => row.isActive !== false && (this.isOwner(user) || !row.branchId || row.branchId === (user?.branchId || user?.workingBranchId || user?.currentBranchId || user?.branch?.id))).map(row => ({
        id: row.id, name: row.name, code: row.code, type: row.type, branchId: row.branchId,
      })),
    };
  }

  /** Lọc trên database trước phân trang; giá trị trong từng nhóm là OR. */
  private buildAdvancedListWhere(params: GetOrdersParams): Prisma.OrderWhereInput[] {
    const split = (value?: string) => String(value || "").split(/[|,]/).map(v => v.trim()).filter(v => v && v !== "ALL");
    const parts: Prisma.OrderWhereInput[] = [];
    const branchIds = split(params.branchIds);
    if (branchIds.length) parts.push({ branchId: { in: branchIds } });
    const orderStatuses = split(params.orderStatuses);
    if (orderStatuses.length) {
      // Trạng thái hoàn là trạng thái vận hành của shipment, không thuộc enum OrderStatus.
      // Lọc ngay trong database trước skip/take để phân trang chính xác.
      const received: Prisma.OrderWhereInput = {
        shipment: { is: { metadata: { path: ["returnReceiveStatus"], equals: "RECEIVED" } } },
      };
      const returningCodes = ["WAITING_TO_RETURN", "RETURN_TRANSPORTING", "RETURN_SORTING", "RETURNING", "RETURN"];
      const returnedCodes = ["RETURNED", "RETURNED_TO_CLIENT"];
      const returned: Prisma.OrderWhereInput = {
        AND: [
          { shipment: { is: { shippingStatus: { in: returnedCodes } } } },
          { NOT: received },
        ],
      };
      const returning: Prisma.OrderWhereInput = {
        AND: [
          { shipment: { is: { shippingStatus: { in: returningCodes } } } },
          { NOT: received },
        ],
      };
      const choices: Prisma.OrderWhereInput[] = [];
      const normal = orderStatuses.filter(s => !["RETURNING_ORDER", "RETURNED_ORDER", "RETURN_RECEIVED_ORDER"].includes(s));
      if (normal.length) choices.push({ status: { in: normal as OrderStatus[] } });
      if (orderStatuses.includes("RETURNING_ORDER")) choices.push(returning);
      if (orderStatuses.includes("RETURNED_ORDER")) choices.push(returned);
      if (orderStatuses.includes("RETURN_RECEIVED_ORDER")) choices.push(received);
      if (choices.length) parts.push({ OR: choices });
    }
    const paymentSourceIds = split(params.paymentSourceIds);
    if (paymentSourceIds.length) parts.push({ payments: { some: { paymentSourceId: { in: paymentSourceIds } } } });
    const paymentStatuses = split(params.paymentStatuses);
    if (paymentStatuses.length) parts.push({ paymentStatus: { in: paymentStatuses as PaymentStatus[] } });
    const fulfillmentStatuses = split(params.fulfillmentStatuses);
    if (fulfillmentStatuses.length) parts.push({ fulfillmentStatus: { in: fulfillmentStatuses as FulfillmentStatus[] } });
    const channels = split(params.salesChannels);
    if (channels.length) parts.push({ salesChannel: { in: channels as SalesChannel[] } });

    const partners = split(params.shippingPartners);
    if (partners.length) {
      const groups: Record<string, string[]> = {
        GHN: ["GHN", "GIAO HANG NHANH"], AHAMOVE: ["AHAMOVE", "AHA MOVE"],
        VIETTEL_POST: ["VIETTEL", "VTP"], SPX: ["SPX", "SHOPEE"],
        GHTK: ["GHTK", "GIAO HANG TIET KIEM"], GRAB: ["GRAB"],
        INTERNAL_SHIPPER: ["SHIPPER", "INTERNAL"],
      };
      const matches: Prisma.OrderWhereInput[] = [];
      for (const partner of partners) {
        if (partner === "NONE") {
          matches.push({ shipment: { is: null }, NOT: { note: { contains: "Đơn vị giao:", mode: "insensitive" } } });
          continue;
        }
        const aliases = groups[partner] || [partner];
        for (const alias of aliases) {
          matches.push({ shipment: { is: { carrier: { contains: alias, mode: "insensitive" } } } });
          matches.push({ note: { contains: `Đơn vị giao: ${alias}`, mode: "insensitive" } });
        }
      }
      if (matches.length) parts.push({ OR: matches });
    }
    const modes = split(params.shippingModes);
    if (modes.length) parts.push({ OR: modes.map(mode => ({ note: { contains: `Cách giao: ${mode}`, mode: "insensitive" } })) });
    const tracking = split(params.trackingStatuses);
    if (tracking.length) parts.push({ OR: tracking.map(v => v === "HAS"
      ? { shipment: { is: { trackingCode: { not: "" } } } }
      : { OR: [{ shipment: { is: null } }, { shipment: { is: { trackingCode: "" } } }] }) });
    const cod = split(params.codStatuses);
    if (cod.length) parts.push({ OR: cod.map(v => v === "HAS_COD"
      ? { shipment: { is: { codAmount: { gt: 0 } } } }
      : { OR: [{ shipment: { is: null } }, { shipment: { is: { codAmount: { lte: 0 } } } }, { shipment: { is: { codAmount: null } } }] }) });
    const dues = split(params.amountDueStatuses);
    if (dues.length) {
      const unpaid: Prisma.OrderWhereInput = {
        status: { not: OrderStatus.CANCELLED },
        paymentStatus: { notIn: [PaymentStatus.PAID, PaymentStatus.REFUNDED] },
        finalAmount: { gt: 0 },
      };
      parts.push({ OR: dues.map(v => v === "HAS_DUE" ? unpaid : { NOT: unpaid }) });
    }
    const itemCounts = split(params.itemCountStatuses);
    if (itemCounts.length) parts.push({ OR: itemCounts.map(v => v === "HAS_ITEMS"
      ? { items: { some: {} } } : { items: { none: {} } }) });
    const skus = split(params.productSkus);
    if (skus.length) parts.push({ items: { some: { OR: skus.map(sku => ({ sku: { equals: sku, mode: "insensitive" } })) } } });
    const statuses = split(params.deliveryStatuses);
    if (statuses.length) {
      // Match the persisted canonical status first. Partner's free-text or a stale
      // note must not turn an already returned parcel into "in transit".
      const matchShipment = (codes: string[]): Prisma.OrderWhereInput => ({
        shipment: { is: { shippingStatus: { in: codes } } },
      });
      const choices: Prisma.OrderWhereInput[] = [];
      for (const label of statuses) {
        switch (label) {
          case "Giao thành công": choices.push(matchShipment(["DELIVERED", "DELIVERY_SUCCESS", "COMPLETED"])); break;
          case "Chờ lấy hàng": choices.push(matchShipment(["CREATED", "READY_TO_PICK", "WAITING_PICK", "WAITING_TO_PICK", "PENDING"])); break;
          case "Đang lấy hàng": choices.push(matchShipment(["PICKING", "PICKED", "ACCEPTED"])); break;
          case "Đang trung chuyển": choices.push(matchShipment(["IN_TRANSIT", "STORING", "SORTING", "TRANSPORTING"])); break;
          case "Đang giao hàng": choices.push(matchShipment(["IN_TRANSIT", "STORING", "SORTING", "TRANSPORTING", "DELIVERING", "IN_PROCESS"])); break;
          case "Đang tìm tài xế": choices.push(matchShipment(["ASSIGNING", "IDLE"])); break;
          case "Giao khách thất bại": choices.push(matchShipment(["DELIVERY_FAILED", "DELIVERY_FAIL"])); break;
          case "Chờ chuyển hoàn":
          case "Chờ xử lý chuyển hoàn": choices.push(matchShipment(["WAITING_TO_RETURN"])); break;
          case "Đang trung chuyển hoàn": choices.push(matchShipment(["RETURN_TRANSPORTING"])); break;
          case "Đang phân loại hàng hoàn": choices.push(matchShipment(["RETURN_SORTING"])); break;
          case "Đang hoàn về shop": choices.push(matchShipment(["RETURNING", "RETURN"])); break;
          case "Đang hoàn hàng": choices.push(matchShipment(["RETURN_TRANSPORTING", "RETURN_SORTING", "RETURNING", "RETURN"])); break;
          case "Hoàn hàng thất bại": choices.push(matchShipment(["RETURN_FAILED", "RETURN_FAIL"])); break;
          case "GHN đã hoàn về shop":
          case "Đã hoàn hàng": choices.push({ AND: [matchShipment(["RETURNED", "RETURNED_TO_CLIENT"]),
            { NOT: { shipment: { is: { metadata: { path: ["returnReceiveStatus"], equals: "RECEIVED" } } } } }] }); break;
          case "Đã nhận hàng hoàn": choices.push({ shipment: { is: { metadata: { path: ["returnReceiveStatus"], equals: "RECEIVED" } } } }); break;
          case "Đã huỷ vận đơn": choices.push(matchShipment(["CANCEL", "CANCELLED"])); break;
          case "Có sự cố": choices.push(matchShipment(["FAILED", "DELIVERY_FAILED", "RETURN_FAILED", "EXCEPTION", "LOST", "DAMAGE"])); break;
          default: choices.push({ shipment: { is: { shippingStatus: { equals: label, mode: "insensitive" } } } });
        }
      }
      if (choices.length) parts.push({ OR: choices });
    }
    return parts;
  }

  async getOrders(params: GetOrdersParams = {}, user?: any) {
    const {
      page = 1,
      pageSize = 50,
      q = "",
      branchId = "",
      orderStatus = "",
      paymentStatus = "",
      dateFrom = "",
      dateTo = "",
      datePreset = "",
      codReconciliationStatus = "",
      createdByStaffIds = "",
      createdByStaffNames = "",
      quickStatus = "",
      exportMode = false,
    } = params;

    const safePage = Math.max(Number(page || 1), 1);
    const maxPageSize = exportMode ? 1000 : 100;
    const safePageSize = Math.min(Math.max(Number(pageSize || 50), 1), maxPageSize);
    const skip = (safePage - 1) * safePageSize;
    const keyword = this.normalizeOrderKeyword(q);

    const presetRange = this.resolveVietnamDatePreset(datePreset);
    const effectiveDateFrom = presetRange.dateFrom || dateFrom;
    const effectiveDateTo = presetRange.dateTo || dateTo;

    const baseWhere = this.buildOrderBaseWhereForList({
      branchId,
      orderStatus,
      paymentStatus,
      dateFrom: effectiveDateFrom,
      dateTo: effectiveDateTo,
    });

    const codReconciliationOrderIds = await this.findOrderIdsByCodReconciliationFilter(
      codReconciliationStatus,
    );

    if (Array.isArray(codReconciliationOrderIds)) {
      baseWhere.id = {
        in: codReconciliationOrderIds.length
          ? codReconciliationOrderIds
          : ["__NO_COD_RECONCILIATION_MATCH__"],
      };
    }

    // Bộ lọc server-side trạng thái nhận hàng cũ của đơn đổi.
    // Chỉ lọc những RTN có mode thu hồi cùng chuyến và liên kết exchangeOrderId thật.
    const returnReceiveFilter = String(params.exchangeReturnStatus || "").toUpperCase();
    if (["PENDING", "RECEIVED", "ALL_EXCHANGE"].includes(returnReceiveFilter)) {
      const tickets = await this.prisma.returnExchange.findMany({
        where: {
          exchangeOrderId: { not: null },
          note: { contains: "[EXCHANGE_COLLECT_ON_DELIVERY]" },
          status: returnReceiveFilter === "PENDING" ? "PENDING" : returnReceiveFilter === "RECEIVED" ? "COMPLETED" : { in: ["PENDING", "COMPLETED"] },
        },
        select: { exchangeOrderId: true },
      });
      const ids = tickets.map((ticket) => ticket.exchangeOrderId).filter((id): id is string => Boolean(id));
      // AND with any previous COD filter, never overwrite it.
      const oldIdFilter = baseWhere.id;
      baseWhere.AND = [...(Array.isArray(baseWhere.AND) ? baseWhere.AND : baseWhere.AND ? [baseWhere.AND] : []),
        ...(oldIdFilter ? [{ id: oldIdFilter }] : []), { id: { in: ids.length ? ids : ["__NO_MATCHING_EXCHANGE__"] } }];
      delete baseWhere.id;
    }

    let searchWhere: Prisma.OrderWhereInput | null = null;
    let exactSearchHit = false;
    const createdByStaffWhere = this.buildCreatedByStaffWhere(
      createdByStaffIds,
      createdByStaffNames,
    );

    if (keyword) {
      const exactWhere = this.buildOrderWhereByUser(user, {
        AND: [
          baseWhere,
          ...(createdByStaffWhere ? [createdByStaffWhere] : []),
          this.buildExactOrderSearchWhere(keyword),
        ],
      } as Prisma.OrderWhereInput);

      const exactTotal = await this.prisma.order.count({ where: exactWhere });

      if (exactTotal > 0) {
        searchWhere = this.buildExactOrderSearchWhere(keyword);
        exactSearchHit = true;
      } else {
        searchWhere = this.buildBroadOrderSearchWhere(keyword);
      }
    }

    let assignedStaffWhere: Prisma.OrderWhereInput | null = null;
    const assignedValues = String(params.assignedStaffNames || "").split("|").map(v => v.trim()).filter(Boolean);
    if (assignedValues.length) {
      const wantUnassigned = assignedValues.includes("UNASSIGNED");
      const names = assignedValues.filter(v => v !== "UNASSIGNED");
      try {
        const assignedIds = await this.prisma.$queryRaw<{ id: string }[]>(Prisma.sql`
          SELECT "id" FROM "Order"
          WHERE ${Prisma.join([
            ...(names.length ? [Prisma.sql`"assignedStaffName" IN (${Prisma.join(names)})`] : []),
            ...(wantUnassigned ? [Prisma.sql`("assignedStaffName" IS NULL OR "assignedStaffName" = '')`] : []),
          ], ' OR ')}
        `);
        assignedStaffWhere = { id: { in: assignedIds.map(row => row.id) } };
      } catch (error) {
        console.warn("[ORDERS_ASSIGNED_FILTER]", error);
        assignedStaffWhere = { id: { in: [] } };
      }
    }

    const quickStatusWhere = this.buildQuickStatusWhere(quickStatus);
    const filterParts = [
      baseWhere,
      createdByStaffWhere,
      searchWhere,
      quickStatusWhere,
      assignedStaffWhere,
      ...this.buildAdvancedListWhere(params),
    ].filter(Boolean) as Prisma.OrderWhereInput[];

    const scopedWhere = this.buildOrderWhereByUser(
      user,
      filterParts.length > 1
        ? ({ AND: filterParts } as Prisma.OrderWhereInput)
        : filterParts[0] || {},
    );

    const [orders, total] = await Promise.all([
      this.prisma.order.findMany({
        where: scopedWhere,
        orderBy: { createdAt: "desc" },
        skip,
        take: safePageSize,
        select: this.buildFastOrderListSelect(),
      }),
      this.prisma.order.count({ where: scopedWhere }),
    ]);

    const ordersWithAssignedStaff = await this.attachAssignedStaffFields(orders);
    // Phải gắn PDL trước đối soát để cả shopActualReceived và cảnh báo sai lệch dùng COD thực.
    const ordersWithPartialCod = await this.attachPartialDeliveryCodToList(ordersWithAssignedStaff);
    const ordersWithCodReconciliation = await this.attachCodReconciliationFields(ordersWithPartialCod);
    const ordersWithSettlement = await this.attachReturnSettlementToList(ordersWithCodReconciliation);
    const ordersWithBadges = await this.attachReturnAndPartialBadgesToList(ordersWithSettlement);
    const ordersWithServices = await this.attachOrderServiceDetails(ordersWithBadges);
    const data = ordersWithServices.map((order) => this.mapOrderListResponse(order));

    return {
      data,
      pagination: {
        page: safePage,
        pageSize: safePageSize,
        total,
        totalPages: Math.ceil(total / safePageSize),
      },
      search: {
        q: keyword,
        exact: exactSearchHit,
      },
    };
  }

  // Bảng đối chiếu chỉ để HIỂN THỊ, tuyệt đối không tạo Payment/CashVoucher hay thay đổi công nợ sổ cái.
  // Chỉ cấn trừ phiếu RTN đã được liên kết đúng với PDL và có giá trị tương ứng mức giảm COD.
  private async buildReturnSettlementPreview(order: any, partialDeliveries: any[]) {
    const originalTotal = Math.max(0, this.toNumber(order.finalAmount));
    const payments = Array.isArray(order.payments) ? order.payments : [];
    const paid = payments.reduce((sum: number, payment: any) => {
      const status = String(payment.status || "").toUpperCase();
      return sum + (["PAID", "PARTIAL"].includes(status) ? Math.max(0, this.toNumber(payment.amount)) : 0);
    }, 0);
    const dueBefore = Math.max(0, originalTotal - paid);
    const creditedIds = new Set<string>();
    const creditLines: any[] = [];
    let remaining = dueBefore;

    for (const record of [...partialDeliveries].sort((a: any, b: any) =>
      new Date(a.createdAt || 0).getTime() - new Date(b.createdAt || 0).getTime())) {
      const rtn = record._returnExchange || record.returnExchange || null;
      const rtnId = String(rtn?.id || "");
      if (!rtnId || creditedIds.has(rtnId) || String(rtn.status).toUpperCase() !== "COMPLETED") continue;
      const difference = Math.max(0, this.toNumber(record.originalCod) - this.toNumber(record.adjustedCod));
      const returned = Math.max(0, this.toNumber(rtn.returnAmount));
      // Nếu COD giảm khác giá hàng trả, đây có thể là giảm giá hoặc điều chỉnh tay: không tự cấn trừ.
      if (!difference || Math.abs(difference - returned) > 1) continue;
      const credit = Math.min(remaining, returned);
      if (!credit) continue;
      creditedIds.add(rtnId);
      remaining -= credit;
      creditLines.push({
        returnId: rtnId,
        returnCode: rtn.code,
        amount: credit,
        returnAmount: returned,
        date: rtn.createdAt,
        source: "MATCHED_PARTIAL_DELIVERY",
      });
    }

    const returns = await (this.prisma as any).returnExchange.findMany({
      where: { originalOrderId: order.id, status: { not: "CANCELLED" } },
      select: {
        id: true, code: true, status: true, returnAmount: true,
        cashVouchers: { select: { id: true, code: true, direction: true, status: true, amount: true, voucherType: true } },
      },
      orderBy: { createdAt: "asc" },
    });
    const warningVouchers = returns.flatMap((rtn: any) => (rtn.cashVouchers || [])
      .filter((v: any) => String(v.direction).toUpperCase() === "OUT" && String(v.status).toUpperCase() === "CONFIRMED")
      .map((v: any) => ({ returnId: rtn.id, returnCode: rtn.code, voucherCode: v.code, amount: this.toNumber(v.amount), status: "CONFIRMED", isCredited: creditedIds.has(String(rtn.id)) })));
    const unlinkedReturns = returns.filter((rtn: any) => !creditedIds.has(String(rtn.id)))
      .map((rtn: any) => ({ returnCode: rtn.code, returnAmount: this.toNumber(rtn.returnAmount) }));
    return {
      originalTotal,
      paidAmount: paid,
      dueBeforeReturns: dueBefore,
      returnCreditAmount: dueBefore - remaining,
      remainingDuePreview: remaining,
      creditLines,
      unlinkedReturns,
      confirmedRefundVouchers: warningVouchers,
      status: remaining === 0 ? "PREVIEW_SETTLED" : "PREVIEW_DUE",
      note: "Đối chiếu hiển thị; chưa ghi giảm công nợ hoặc xác nhận giao dịch tiền mặt trong sổ cái.",
    };
  }

  // Hiển thị luồng đổi hàng đã tạo thành đơn riêng: không ghi nhận lại tiền/kho.
  // Ưu tiên khóa liên kết exchangeOrderId; chỉ gợi ý ghép bằng số điện thoại + chênh lệch
  // khi có DUY NHẤT một phiếu trả phù hợp (không tự ghi quan hệ vào DB).
  private async findExchangeContextForOrder(order: any) {
    const cod = this.toNumber(order?.shipment?.codAmount);
    const total = this.toNumber(order?.finalAmount);
    if (!order?.id || !order?.items?.length) return null;

    // CHỈ HIỂN THỊ TRAO ĐỔI KHI CÓ KHÓA LIÊN KẾT THẬT.
    // Tuyệt đối không ghép theo SĐT / mức COD: hai giao dịch có thể hoàn toàn độc lập.
    const candidates: any[] = await (this.prisma as any).returnExchange.findMany({
      where: { exchangeOrderId: order.id, status: { not: "CANCELLED" } },
      include: { items: true },
    });
    const linkMethod: "EXPLICIT" = "EXPLICIT";

    if (candidates.length !== 1) return null;
    const rtn = candidates[0];
    const returnedItems = (rtn.items || [])
      .filter((item: any) => String(item.itemType || "RETURN").toUpperCase() === "RETURN")
      .map((item: any) => ({
        sku: item.sku || null, productName: item.productName || null,
        qty: this.toNumber(item.qty), amount: this.toNumber(item.lineTotal),
      }));
    if (!returnedItems.length) return null;
    const source = await this.prisma.order.findUnique({
      where: { id: rtn.originalOrderId }, select: { orderCode: true },
    });
    return {
      returnId: rtn.id, returnCode: rtn.code,
      sourceOrderCode: source?.orderCode || null,
      linkMethod, returnStatus: rtn.status,
      manualCollection: /\[MANUAL_COLLECTION\]|\[MANUAL_EXCHANGE_LINK\]/.test(String(rtn.note || "")),
      returnedItems,
      returnedAmount: this.toNumber(rtn.returnAmount),
      deliveredItems: order.items.map((item: any) => ({
        sku: item.sku || null, productName: item.productName || null,
        qty: this.toNumber(item.qty), amount: this.toNumber(item.lineTotal),
      })),
      goodsAmount: this.toNumber(rtn.exchangeAmount) || (order.items || []).reduce((sum: number, item: any) => sum + this.toNumber(item.lineTotal), 0),
      shippingFee: this.toNumber(order.shippingFee),
      customerCod: cod,
      remainingDifference: (this.toNumber(rtn.exchangeAmount) || (order.items || []).reduce((sum: number, item: any) => sum + this.toNumber(item.lineTotal), 0)) + this.toNumber(rtn.shippingFee) - this.toNumber(rtn.returnAmount) - cod,
    };
  }

  async getOrderById(idOrCode: string, user?: any) {
    const order = await this.prisma.order.findFirst({
      where: {
        OR: [{ id: idOrCode }, { orderCode: idOrCode }],
      },
      include: {
        items: {
          include: {
            variant: {
              select: {
                imageUrl: true,
                product: { select: { imageUrl: true } },
              },
            },
          },
        },
        shipment: true,
        partialDeliveries: {
          orderBy: { createdAt: "desc" },
          include: {
            items: true,
            returnOrder: {
              include: {
                shipment: true,
              },
            },
          },
        },
        payments: {
          include: {
            paymentSource: true,
          },
        },
        customer: {
          select: {
            id: true,
            fullName: true,
            phone: true,
          },
        },
      },
    });

    if (!order) {
      throw new BadRequestException("Không tìm thấy đơn hàng");
    }

    if (!this.isOwner(user)) {
      const canViewAll = this.hasOrderPermission(
        user,
        "orders.view",
        order.branchId || null
      );
      const canViewOwn = this.hasOrderPermission(
        user,
        "orders.view_own",
        order.branchId || null
      );

      if (!canViewAll) {
        const ownWhere = this.buildOwnOrderScope(user);
        const ownOrder = await this.prisma.order.findFirst({
          where: {
            AND: [
              { id: order.id, branchId: order.branchId },
              ownWhere,
            ],
          },
          select: { id: true, branchId: true },
        });

        if (!canViewOwn || !ownOrder) {
          throw new ForbiddenException("Bạn không có quyền xem đơn này.");
        }
      }
    }

    const [orderWithAssignedStaff] = await this.attachAssignedStaffFields([order]);

    // Đơn cũ có thể thiếu variantId nhưng vẫn lưu SKU chính xác.
    // Tìm bằng SKU chỉ khi thiếu ảnh, không đoán theo tên/màu.
    const missingImageSkus = [...new Set(
      (orderWithAssignedStaff.items || [])
        .filter((item: any) => !item.variant?.imageUrl && !item.variant?.product?.imageUrl)
        .map((item: any) => String(item.sku || "").trim())
        .filter(Boolean),
    )];
    const skuImageMap = new Map<string, string>();
    if (missingImageSkus.length) {
      const catalogVariants = await this.prisma.productVariant.findMany({
        where: { sku: { in: missingImageSkus } },
        select: {
          sku: true,
          imageUrl: true,
          product: { select: { imageUrl: true } },
        },
      });
      for (const variant of catalogVariants) {
        const imageUrl = variant.imageUrl || variant.product?.imageUrl;
        if (imageUrl) skuImageMap.set(variant.sku, imageUrl);
      }
    }

    const partialDeliveries = await this.attachPartialReturnContext(
      Array.isArray(orderWithAssignedStaff.partialDeliveries)
        ? orderWithAssignedStaff.partialDeliveries
        : [],
      orderWithAssignedStaff,
    );

    const [settlementPreview, exchangeContext] = await Promise.all([
      this.buildReturnSettlementPreview(orderWithAssignedStaff, partialDeliveries),
      this.findExchangeContextForOrder(orderWithAssignedStaff),
    ]);
    // Đối soát nội thành cũ đã lưu nguồn tiền ở paymentRows nhưng chưa tạo Payment.
    // Chỉ cung cấp lịch sử riêng để hiển thị; không cộng thêm vào số đã thu.
    let localReconciliationHistory: any[] = [];
    try {
      const history = await this.prisma.$queryRawUnsafe<any[]>(
        `SELECT "code", "status", "createdAt", "confirmedAt", "paidAt", "paymentRows", "paidAmount"
         FROM "LocalDeliveryReconciliation" WHERE "orderId" = $1 AND "status" <> 'CANCELLED'
         ORDER BY "createdAt" DESC`, order.id,
      );
      localReconciliationHistory = history.map((r) => ({
        code: r.code,
        status: r.status,
        createdAt: r.createdAt,
        confirmedAt: r.confirmedAt,
        paidAt: r.paidAt,
        paidAmount: Number(r.paidAmount || 0),
        payments: Array.isArray(r.paymentRows?.payments) ? r.paymentRows.payments : [],
        shippingFeeSettlement: r.paymentRows?.shippingFeeSettlement || null,
      }));
    } catch (error) {
      // Database chưa tạo bảng đối soát nội thành vẫn xem đơn hàng bình thường.
    }
    const [orderWithServices] = await this.attachOrderServiceDetails([orderWithAssignedStaff], this.prisma, true);
    return {
      ...this.mapOrderResponse({
        ...orderWithServices,
        items: (orderWithAssignedStaff.items || []).map((item: any) => ({
          ...item,
          imageUrl: item.variant?.imageUrl || item.variant?.product?.imageUrl ||
            skuImageMap.get(String(item.sku || "").trim()) || null,
        })),
        partialDeliveries,
      }),
      settlementPreview,
      exchangeContext,
      localReconciliationHistory,
    };
  }

  async updateOrder(orderId: string, body: any, user?: any) {
    const existing = await this.prisma.order.findFirst({
      where: this.buildOrderWhereByUser(user, { id: orderId }),
      include: {
        items: true,
        shipment: true,
        payments: {
          include: {
            paymentSource: true,
          },
        },
        customer: {
          select: {
            id: true,
            fullName: true,
            phone: true,
          },
        },
      },
    });

    if (!existing) {
      throw new BadRequestException("Không tìm thấy đơn hàng");
    }

    this.assertOrderActionPermission(user, "orders.edit", existing.branchId || null);

    if (existing.status === OrderStatus.CANCELLED) {
      throw new BadRequestException("Đơn đã hủy, không thể sửa.");
    }

    if (body.draftServiceSources !== undefined) {
      if (!Array.isArray(body.draftServiceSources) || body.draftServiceSources.length > 20 ||
          body.draftServiceSources.some((id: any) => typeof id !== "string" || id.length > 200)) {
        throw new BadRequestException("Nguồn tiền dịch vụ dự kiến không hợp lệ.");
      }
      await this.prisma.$transaction(async tx => {
        await tx.$queryRaw`SELECT "id" FROM "Order" WHERE "id" = ${orderId} FOR UPDATE`;
        const live = await tx.order.findUnique({ where: { id: orderId } });
        if (!live || live.status !== OrderStatus.NEW) throw new BadRequestException("Chỉ sửa nguồn dịch vụ khi đơn còn nháp.");
        const draft = await this.getOrderDraftFinancial(tx, orderId);
        if (!draft || !Array.isArray(draft.services) || draft.services.length !== body.draftServiceSources.length) {
          throw new BadRequestException("Khoản dịch vụ đã thay đổi. Tải lại đơn nháp.");
        }
        const ids: string[] = [...new Set<string>(body.draftServiceSources.map((id: string) => id.trim()).filter(Boolean))];
        const sources = ids.length ? await tx.paymentSource.findMany({ where: { id: { in: ids } } }) : [];
        if (ids.some(id => !sources.some(source => source.id === id && source.isActive &&
          (!source.branchId || source.branchId === live.branchId) && String(source.type).toUpperCase() !== "COD"))) {
          throw new BadRequestException("Nguồn tiền dịch vụ không đúng chi nhánh hoặc không còn hoạt động.");
        }
        const payload = { ...draft, services: draft.services.map((line: any, i: number) =>
          ({ ...line, sourceId: body.draftServiceSources[i].trim() })) };
        await tx.$executeRawUnsafe(`UPDATE "OrderDraftFinancial" SET "payload" = $2::jsonb WHERE "orderId" = $1`,
          orderId, JSON.stringify(payload));
      });
      return this.getOrderById(orderId, user);
    }

    if (existing.payments.some(p=>String(p.transactionRef||"").startsWith("POS_PAYOS:"))) {
      if(Array.isArray(body?.items)) throw new BadRequestException("Đơn POS payOS đã thanh toán. Sửa sản phẩm qua quy trình đổi/trả.");
      for(const key of ["totalAmount","discountAmount","shippingFee","finalAmount"] as const){if(body?.[key]!==undefined&&Number(body[key])!==Number(existing[key]))throw new BadRequestException("Không sửa số tiền đơn POS đã thanh toán payOS.");}
      if(body?.salesChannel!==undefined&&body.salesChannel!==existing.salesChannel)throw new BadRequestException("Không đổi kênh đơn POS payOS.");
    }
    const qrIntent = existing.payments.find(p => String(p.transactionRef || "").startsWith("WEB_QR:"));
    if (qrIntent && ["VN_WEB", "INTL_WEB"].includes(String(existing.salesChannel))) {
      for (const key of ["totalAmount", "discountAmount", "shippingFee", "finalAmount"] as const) {
        if (body?.[key] !== undefined && Number(body[key]) !== Number(existing[key]))
          throw new BadRequestException("Đơn VietQR đã phát hành số tiền thanh toán. Không sửa số tiền; liên hệ khách để xử lý đơn mới hoặc hoàn tiền.");
      }
      if (body?.salesChannel !== undefined && body.salesChannel !== existing.salesChannel) throw new BadRequestException("Không đổi kênh đơn VietQR.");
    }
    const items = Array.isArray(body.items) ? body.items : null;

    const updated = await this.prisma.$transaction(async (tx) => {
      if (items) {
        await tx.orderItem.deleteMany({
          where: { orderId },
        });

        if (items.length) {
          await tx.orderItem.createMany({
            data: items.map((item: any) => ({
              orderId,
              variantId: item.variantId ? String(item.variantId) : null,
              productName: String(item.productName || ""),
              sku: String(item.sku || ""),
              color: item.color ? String(item.color) : null,
              size: item.size ? String(item.size) : null,
              qty: Number(item.qty || 0),
              unitPrice: new Prisma.Decimal(this.toNumber(item.unitPrice)),
              lineTotal: new Prisma.Decimal(this.toNumber(item.lineTotal)),
            })),
          });
        }
      }

      await tx.order.update({
        where: { id: orderId },
        data: {
          customerName:
            typeof body.customerName === "string"
              ? body.customerName.trim()
              : undefined,
          customerPhone:
            typeof body.customerPhone === "string"
              ? this.normalizePhone(body.customerPhone)
              : undefined,

          salesChannel:
            typeof body.salesChannel === "string"
              ? (body.salesChannel as SalesChannel)
              : undefined,

          note: typeof body.note === "string" ? body.note : undefined,

          shippingRecipientName:
            typeof body.shippingRecipientName === "string"
              ? body.shippingRecipientName
              : undefined,
          shippingPhone:
            typeof body.shippingPhone === "string"
              ? body.shippingPhone
              : undefined,
          shippingEmail:
            typeof body.shippingEmail === "string"
              ? body.shippingEmail
              : undefined,

          shippingAddressLine1:
            typeof body.shippingAddressLine1 === "string"
              ? body.shippingAddressLine1
              : undefined,
          shippingAddressLine2:
            typeof body.shippingAddressLine2 === "string"
              ? body.shippingAddressLine2
              : undefined,
          shippingWard:
            typeof body.shippingWard === "string" ? body.shippingWard : undefined,
          shippingDistrict:
            typeof body.shippingDistrict === "string"
              ? body.shippingDistrict
              : undefined,
          shippingProvince:
            typeof body.shippingProvince === "string"
              ? body.shippingProvince
              : undefined,
          shippingPostalCode:
            typeof body.shippingPostalCode === "string"
              ? body.shippingPostalCode
              : undefined,

          discountAmount:
            body.discountAmount !== undefined
              ? new Prisma.Decimal(this.toNumber(body.discountAmount))
              : undefined,
          shippingFee:
            body.shippingFee !== undefined
              ? new Prisma.Decimal(this.toNumber(body.shippingFee))
              : undefined,
          totalAmount:
            body.totalAmount !== undefined
              ? new Prisma.Decimal(this.toNumber(body.totalAmount))
              : undefined,
          finalAmount:
            body.finalAmount !== undefined
              ? new Prisma.Decimal(this.toNumber(body.finalAmount))
              : undefined,
        },
      });

      return tx.order.findUnique({
        where: { id: orderId },
        include: {
          items: true,
          shipment: true,
          payments: {
            include: {
              paymentSource: true,
            },
          },
          customer: {
            select: {
              id: true,
              fullName: true,
              phone: true,
            },
          },
        },
      });
    });

    if (!updated) {
      throw new BadRequestException("Không cập nhật được đơn hàng");
    }

    return this.getOrderById(orderId, user);
  }
  async getAssignableStaffForOrders(user?: any) {
    if (!user) return [];

    const isOwner = this.isOwner(user);
    const branchRows = Array.isArray(user?.branchPermissions)
      ? user.branchPermissions
      : [];

    const branchIds = Array.from(
      new Set(
        [
          user?.branchId,
          ...branchRows
            .map((row: any) => row?.branchId)
            .filter((branchId: any) =>
              this.hasOrderActionPermission(user, "orders.edit", String(branchId || "")),
            ),
        ]
          .map((value) => String(value || "").trim())
          .filter(Boolean),
      ),
    );

    if (!isOwner && !branchIds.length) return [];

    const rows = await this.prisma.staffUser.findMany({
      where: {
        isActive: { not: false },
        ...(isOwner
          ? {}
          : {
              branchId: { in: branchIds },
            }),
      } as any,
      select: {
        id: true,
        code: true,
        name: true,
        branchId: true,
        isActive: true,
      },
      orderBy: [
        { branchId: "asc" },
        { name: "asc" },
      ] as any,
    });

    return rows.map((staff: any) => ({
      id: staff.id,
      code: staff.code,
      name: staff.name,
      fullName: staff.name,
      branchId: staff.branchId || null,
      branchName: staff.branchId || null,
      isActive: staff.isActive !== false,
    }));
  }

  async assignStaffToOrder(
    orderId: string,
    assignedStaffId: string | null,
    user?: any
  ) {
    const existing = await this.prisma.order.findFirst({
      where: this.buildOrderWhereByUser(user, { id: orderId }),
      select: {
        id: true,
        branchId: true,
      },
    });

    if (!existing) {
      throw new BadRequestException("Không tìm thấy đơn hàng");
    }

    this.assertOrderActionPermission(user, "orders.edit", existing.branchId || null);

    // Chỉ cần quyền sửa đơn trong đúng chi nhánh để gán NV phụ trách.
    // Không bắt buộc orders.view toàn chi nhánh, vì nhiều nhân viên chỉ được orders.view_own
    // nhưng vẫn cần chuyển/gán đơn trong phạm vi được giao.
    let assignedStaffName: string | null = null;

    if (assignedStaffId) {
      const staff = await this.prisma.staffUser.findUnique({
        where: { id: assignedStaffId },
        select: {
          id: true,
          code: true,
          name: true,
          branchId: true,
          isActive: true,
        },
      });

      if (!staff || staff.isActive === false) {
        throw new BadRequestException("Nhân viên nhận đơn không tồn tại hoặc đã ngừng hoạt động.");
      }

      if (staff.branchId && existing.branchId && staff.branchId !== existing.branchId && !this.isOwner(user)) {
        throw new BadRequestException("Nhân viên nhận đơn không cùng chi nhánh với đơn hàng.");
      }

      assignedStaffName = staff.name || staff.code || staff.id;
    }

    await this.prisma.$executeRawUnsafe(
      `UPDATE "Order" SET "assignedStaffId" = $1, "assignedStaffName" = $2, "updatedAt" = NOW() WHERE id = $3`,
      assignedStaffId,
      assignedStaffName,
      orderId
    );

    return this.getOrderById(orderId, user);
  }


  async createPartialDelivery(body: any, user?: any) {
    const orderId = String(body?.orderId || "").trim();
    if (!orderId) throw new BadRequestException("Thiếu orderId.");

    const existing = await this.prisma.order.findFirst({
      where: this.buildOrderWhereByUser(user, { id: orderId }),
      include: {
        items: true,
        shipment: true,
        partialDeliveries: true,
      },
    });

    if (!existing) throw new BadRequestException("Không tìm thấy đơn hàng.");
    this.assertOrderActionPermission(user, "orders.edit", existing.branchId || null);

    const inputItems = Array.isArray(body?.items) ? body.items : [];
    if (!inputItems.length) throw new BadRequestException("Thiếu sản phẩm giao hàng 1 phần.");

    const itemById = new Map((existing.items || []).map((item: any) => [String(item.id), item]));
    const normalizedItems = inputItems.map((row: any) => {
      const source = itemById.get(String(row.orderItemId || ""));
      const orderedQty = Number(row.orderedQty ?? source?.qty ?? 0);
      const deliveredQty = Math.max(0, Math.min(Number(row.deliveredQty ?? orderedQty), orderedQty));
      const returnedQty = Math.max(0, orderedQty - deliveredQty);
      const unitPrice = Number(row.unitPrice ?? source?.unitPrice ?? 0);
      return {
        source,
        orderItemId: row.orderItemId || source?.id || null,
        variantId: source?.variantId || row.variantId || null,
        productName: String(row.productName || source?.productName || "Sản phẩm"),
        sku: String(row.sku || source?.sku || ""),
        color: row.color ?? source?.color ?? null,
        size: row.size ?? source?.size ?? null,
        orderedQty,
        deliveredQty,
        returnedQty,
        unitPrice,
        keptLineTotal: deliveredQty * unitPrice,
        returnedLineTotal: returnedQty * unitPrice,
      };
    });

    const returnedItems = normalizedItems.filter((item) => item.returnedQty > 0);
    if (!returnedItems.length) {
      throw new BadRequestException("Phiếu giao 1 phần phải có ít nhất 1 sản phẩm hoàn về.");
    }

    const originalCod = Number(body?.originalCod ?? existing.shipment?.codAmount ?? existing.finalAmount ?? 0);
    const adjustedCod = Number(body?.adjustedCod ?? 0);
    const code = this.partialDeliveryCode();
    const baseGhnTrackingCode = String(existing.shipment?.trackingCode || body?.ghnTrackingCode || "").trim();
    const returnTrackingCode = String(
      body?.returnTrackingCode || (baseGhnTrackingCode ? `${baseGhnTrackingCode}_PR` : "")
    ).trim() || null;
    const returnOrderCodeBase = returnTrackingCode || `${existing.orderCode}_PR`;

    const result = await this.prisma.$transaction(async (tx) => {
      let returnOrder = await tx.order.findFirst({
        where: { orderCode: returnOrderCodeBase },
        include: { shipment: true },
      });

      if (!returnOrder) {
        const returnedTotal = returnedItems.reduce((sum, item) => sum + item.returnedLineTotal, 0);
        returnOrder = await tx.order.create({
          data: {
            orderCode: returnOrderCodeBase,
            salesChannel: existing.salesChannel,
            customerId: existing.customerId || null,
            customerName: existing.customerName || null,
            customerPhone: existing.customerPhone || null,
            branchId: existing.branchId || null,
            currency: existing.currency || "VND",
            totalAmount: returnedTotal,
            discountAmount: 0,
            shippingFee: 0,
            finalAmount: 0,
            paymentStatus: PaymentStatus.UNPAID,
            fulfillmentStatus: FulfillmentStatus.PROCESSING,
            status: OrderStatus.SHIPPED,
            note: `Đơn hoàn tự động từ phiếu giao hàng 1 phần ${code} của đơn ${existing.orderCode}`,
            source: "PARTIAL_DELIVERY_RETURN",
            customerAddressId: existing.customerAddressId || null,
            shippingRecipientName: existing.shippingRecipientName || existing.customerName || null,
            shippingPhone: existing.shippingPhone || existing.customerPhone || null,
            shippingAddressLine1: existing.shippingAddressLine1 || null,
            shippingAddressLine2: existing.shippingAddressLine2 || null,
            shippingWard: existing.shippingWard || null,
            shippingDistrict: existing.shippingDistrict || null,
            shippingCity: existing.shippingCity || null,
            shippingProvince: existing.shippingProvince || null,
            shippingCountry: existing.shippingCountry || null,
            shippingPostalCode: existing.shippingPostalCode || null,
            shippingGhnDistrictId: existing.shippingGhnDistrictId || null,
            shippingGhnWardCode: existing.shippingGhnWardCode || null,
            createdByStaffId: user?.id ? String(user.id) : existing.createdByStaffId || null,
            createdByStaffName: user?.name || user?.fullName || user?.code || existing.createdByStaffName || null,
            assignedStaffId: existing.assignedStaffId || null,
            assignedStaffName: existing.assignedStaffName || null,
            isPartialDelivery: true,
            partialReason: body?.reason || "Đơn hoàn từ giao hàng 1 phần",
            items: {
              create: returnedItems.map((item) => ({
                variantId: item.variantId,
                sku: item.sku,
                productName: item.productName,
                color: item.color,
                size: item.size,
                qty: item.returnedQty,
                unitPrice: item.unitPrice,
                lineTotal: item.returnedLineTotal,
              })),
            },
          },
          include: { shipment: true },
        });
      }

      const record = await tx.partialDeliveryRecord.create({
        data: {
          code,
          orderId: existing.id,
          orderCode: existing.orderCode,
          ghnTrackingCode: body?.ghnTrackingCode || existing.shipment?.trackingCode || null,
          originalCod,
          adjustedCod,
          shippingFee: Number(existing.shippingFee || 0),
          reason: body?.reason || null,
          note: body?.note || null,
          approvedBy: body?.approvedBy || user?.name || user?.fullName || user?.code || null,
          approvedById: user?.id ? String(user.id) : null,
          handledAt: new Date(),
          returnOrderId: returnOrder.id,
          returnOrderCode: returnTrackingCode || returnOrder.orderCode,
          returnTrackingCode,
          returnStatus: this.mapPartialReturnStatus(returnOrder.shipment?.shippingStatus || returnOrder.fulfillmentStatus),
          items: {
            create: normalizedItems.flatMap((item) => {
              const rows: any[] = [];
              if (item.deliveredQty > 0) {
                rows.push({
                  orderItemId: item.orderItemId,
                  variantId: item.variantId,
                  productName: item.productName,
                  sku: item.sku,
                  color: item.color,
                  size: item.size,
                  orderedQty: item.orderedQty,
                  deliveredQty: item.deliveredQty,
                  returnedQty: 0,
                  actionType: "KEPT",
                  unitPrice: item.unitPrice,
                  lineTotal: item.keptLineTotal,
                });
              }
              if (item.returnedQty > 0) {
                rows.push({
                  orderItemId: item.orderItemId,
                  variantId: item.variantId,
                  productName: item.productName,
                  sku: item.sku,
                  color: item.color,
                  size: item.size,
                  orderedQty: item.orderedQty,
                  deliveredQty: item.deliveredQty,
                  returnedQty: item.returnedQty,
                  actionType: "RETURNED",
                  unitPrice: item.unitPrice,
                  lineTotal: item.returnedLineTotal,
                });
              }
              return rows;
            }),
          },
        },
        include: {
          items: true,
          returnOrder: { include: { shipment: true } },
        },
      });

      await tx.order.update({
        where: { id: existing.id },
        data: {
          isPartialDelivery: true,
          partialReason: body?.reason || "Giao hàng 1 phần",
          fulfillmentStatus: FulfillmentStatus.PARTIAL,
        },
      });

      if (existing.shipment?.id) {
        await tx.shipment.update({
          where: { id: existing.shipment.id },
          data: { codAmount: adjustedCod },
        }).catch(() => null);
      }

      return record;
    });

    return this.mapPartialDeliveryRecord(result);
  }

  async getPartialDelivery(id: string, user?: any) {
    const record = await this.prisma.partialDeliveryRecord.findUnique({
      where: { id },
      include: {
        items: true,
        order: {
          include: {
            items: true,
            shipment: true,
          },
        },
        returnOrder: { include: { shipment: true, items: true } },
      },
    });

    if (!record) throw new BadRequestException("Không tìm thấy phiếu giao hàng 1 phần.");
    this.ensureBranchAccess(user, record.order?.branchId || null);

    const [recordWithContext] = await this.attachPartialReturnContext([record], record.order);
    return this.mapPartialDeliveryRecord(recordWithContext);
  }

  async updateOrderStatus(orderId: string, status: OrderStatus, user?: any) {
    return this.prisma.$transaction(
      async (tx) => {
        await tx.$queryRaw`SELECT "id" FROM "Order" WHERE "id" = ${orderId} FOR UPDATE`;
        const order = await tx.order.findFirst({
          where: this.buildOrderWhereByUser(user, { id: orderId }),
          include: {
            items: true,
            shipment: true,
            customer: {
              select: {
                id: true,
                fullName: true,
                phone: true,
              },
            },
          },
        });

        if (!order) {
          throw new BadRequestException("Không tìm thấy đơn hàng");
        }

        this.assertOrderActionPermission(
          user,
          this.permissionForNextOrderStatus(status),
          order.branchId || null,
        );

        const currentStatus = order.status;
        const nextStatus = status;
        if ((nextStatus === OrderStatus.SHIPPED || nextStatus === OrderStatus.COMPLETED) && ["VN_WEB", "INTL_WEB"].includes(String(order.salesChannel))) {
          const qr = await tx.payment.findFirst({ where: { orderId, transactionRef: { startsWith: "WEB_QR:" } } });
          if (qr && (qr.status !== PaymentStatus.PAID || order.paymentStatus !== PaymentStatus.PAID || Number(qr.amount) !== Number(order.finalAmount))) {
            throw new BadRequestException("Đơn VietQR chưa được xác nhận đủ tiền. Không thể giao hàng.");
          }
        }

        if (nextStatus === OrderStatus.CANCELLED && currentStatus !== OrderStatus.CANCELLED) {
          // Không cho phép hủy nội bộ sau xuất kho: giữ nguyên sổ kho, COD và vận đơn.
          const hasStockOut = await tx.inventoryMovement.findFirst({
            where: { refType: "ORDER", refId: order.id, type: InventoryMovementType.SALE },
            select: { id: true },
          });
          const hasCarrierShipment = Boolean(order.shipment?.trackingCode) ||
            Boolean(order.shipment && !["CANCELLED", "CANCEL"].includes(String(order.shipment.shippingStatus || "").toUpperCase()));
          if (
            !(currentStatus === OrderStatus.NEW || currentStatus === OrderStatus.APPROVED || currentStatus === OrderStatus.PACKING) ||
            hasStockOut || hasCarrierShipment
          ) {
            throw new BadRequestException("Chỉ hủy được đơn nháp hoặc chưa xuất kho. Đơn đã xuất kho/gửi hãng vận chuyển không được hủy nội bộ; hãy xử lý theo quy trình hoàn hàng.");
          }
        }

        if (
          currentStatus !== OrderStatus.CANCELLED &&
          nextStatus === OrderStatus.CANCELLED
        ) {
          await this.restoreStockForOrder(tx, order.id, order.branchId || null);
        }

        const draft = await this.getOrderDraftFinancial(tx, order.id);
        let postedPaymentStatus: PaymentStatus | undefined;
        if (draft) {
          if (nextStatus === OrderStatus.CANCELLED) {
            await this.clearOrderDraftFinancial(tx, order.id);
          } else if (nextStatus !== OrderStatus.NEW) {
            if (currentStatus !== OrderStatus.NEW) {
              throw new BadRequestException("Đơn có thanh toán nháp chưa xử lý. Kiểm tra trước khi đổi trạng thái.");
            }
            if (nextStatus !== OrderStatus.APPROVED) {
              throw new BadRequestException("Hãy duyệt đơn nháp trước khi xử lý hoặc gửi hàng.");
            }
            postedPaymentStatus = await this.postOrderDraftFinancial(tx, order, draft, user);
          }
        }

        const updated = await tx.order.update({
          where: { id: orderId },
          data: {
            status: nextStatus,
            paymentStatus: postedPaymentStatus,
            note: postedPaymentStatus !== undefined && typeof order.note === "string"
              ? order.note.replace(/Dịch vụ dự kiến \+/g, "Dịch vụ đơn hàng +")
                  .replace("Tiền hàng dự kiến thu:", "Khách đã trả:")
              : undefined,
            fulfillmentStatus:
              nextStatus === OrderStatus.APPROVED
                ? FulfillmentStatus.UNFULFILLED
                : nextStatus === OrderStatus.PACKING
                  ? FulfillmentStatus.PROCESSING
                  : nextStatus === OrderStatus.SHIPPED
                    ? FulfillmentStatus.FULFILLED
                    : nextStatus === OrderStatus.COMPLETED
                      ? FulfillmentStatus.FULFILLED
                      : undefined,
          },
          include: {
            items: true,
            shipment: true,
            payments: { include: { paymentSource: true } },
            customer: {
              select: {
                id: true,
                fullName: true,
                phone: true,
              },
            },
          },
        });

        const [shown] = await this.attachOrderServiceDetails([updated], tx, true);
        return this.mapOrderResponse(shown);
      },
      {
        maxWait: 10000,
        timeout: 20000,
      }
    );
  }

  async updatePaymentStatus(
    orderId: string,
    paymentStatus: PaymentStatus,
    user?: any
  ) {
    const existing = await this.prisma.order.findFirst({
      where: this.buildOrderWhereByUser(user, { id: orderId }),
      select: { id: true, branchId: true },
    });

    if (!existing) {
      throw new BadRequestException("Không tìm thấy đơn hàng");
    }

    this.assertOrderActionPermission(user, "orders.pay", existing.branchId || null);

    const updated = await this.prisma.$transaction(async tx => {
      // Serialize repeated confirmation clicks; record cash exactly once.
      await tx.$queryRaw`SELECT "id" FROM "Order" WHERE "id" = ${orderId} FOR UPDATE`;
      const live = await tx.order.findUnique({ where: { id: orderId }, include: { payments: true, shipment: true } });
      if (!live) throw new BadRequestException("Không tìm thấy đơn hàng");
      this.assertOrderActionPermission(user, "orders.pay", live.branchId || null);
      if (live.status === OrderStatus.NEW && await this.getOrderDraftFinancial(tx, orderId)) {
        throw new BadRequestException("Hãy duyệt đơn nháp trước khi xác nhận thanh toán.");
      }
      if(live.payments.some(p=>String(p.transactionRef||"").startsWith("POS_PAYOS:"))&&paymentStatus!==live.paymentStatus)throw new BadRequestException("Không đổi trạng thái thanh toán POS payOS thủ công. Sử dụng quy trình đổi/trả hoặc hoàn tiền.");
      const intents = live.payments.filter(p => String(p.transactionRef || "").startsWith("WEB_QR:"));
      if (intents.length && ["VN_WEB", "INTL_WEB"].includes(String(live.salesChannel))) {
        if (intents.length !== 1) throw new BadRequestException("Đơn có nhiều yêu cầu VietQR; cần kiểm tra thủ công.");
        const intent = intents[0];
        if (String(intent.transactionRef || "").includes(":PAYOS:") && paymentStatus === PaymentStatus.PAID && (intent.status !== PaymentStatus.PAID || live.paymentStatus !== PaymentStatus.PAID)) {
          throw new BadRequestException("Đơn payOS chờ xác nhận tự động từ ngân hàng. Kiểm tra giao dịch payOS trước khi xử lý.");
        }
        if (paymentStatus !== PaymentStatus.PAID) {
          if (paymentStatus !== live.paymentStatus) throw new BadRequestException("Không đổi trạng thái VietQR thủ công. Dùng quy trình hoàn tiền nếu cần.");
        } else {
          const expected = Number(String(intent.transactionRef).split(":")[1]);
          if (live.status === OrderStatus.CANCELLED || !Number.isSafeInteger(expected) || expected <= 0 || expected !== Number(live.finalAmount) || !intent.paymentSourceId || live.payments.length !== 1 || Number(live.shipment?.codAmount || 0) > 0) {
            throw new BadRequestException("Số tiền, nguồn tiền hoặc vận đơn VietQR không khớp. Cần kiểm tra trước khi xác nhận.");
          }
          if (intent.status === PaymentStatus.UNPAID && Number(intent.amount) === 0) {
            await tx.payment.update({ where: { id: intent.id }, data: { amount: new Prisma.Decimal(expected), status: PaymentStatus.PAID, paidAt: new Date() } });
          } else if (intent.status !== PaymentStatus.PAID || Number(intent.amount) !== expected) {
            throw new BadRequestException("Giao dịch VietQR đã thay đổi; cần kiểm tra thủ công.");
          }
        }
      }
      return tx.order.update({
      where: { id: orderId },
      data: {
        paymentStatus,
      },
      include: {
        items: true,
        shipment: true,
        payments: {
          include: {
            paymentSource: true,
          },
        },
        customer: {
          select: {
            id: true,
            fullName: true,
            phone: true,
          },
        },
      },
      });
    });

    const [shown] = await this.attachOrderServiceDetails([updated], this.prisma, true);
    return this.mapOrderResponse(shown);
  }
  async shipOrder(
    id: string,
    body: { weight: number; shippingFee?: number; note?: string },
    user?: any
  ) {
    const order = await this.prisma.order.findFirst({
      where: this.buildOrderWhereByUser(user, { id }),
      include: {
        items: true,
        shipment: true,
        payments: {
          include: {
            paymentSource: true,
          },
        },
      },
    });

    if (!order) {
      throw new BadRequestException("Không tìm thấy đơn hàng.");
    }

    this.assertOrderActionPermission(user, "orders.pack_ship", order.branchId || null);

    if (order.status !== OrderStatus.PACKING) {
      throw new BadRequestException(
        "Chỉ đơn ở trạng thái Đang xử lý mới được gửi hàng."
      );
    }

    const qr = order.payments.find(p => String(p.transactionRef || "").startsWith("WEB_QR:"));
    if (qr && ["VN_WEB", "INTL_WEB"].includes(String(order.salesChannel)) && (qr.status !== PaymentStatus.PAID || order.paymentStatus !== PaymentStatus.PAID || Number(qr.amount) !== Number(order.finalAmount))) {
      throw new BadRequestException("Đơn VietQR chưa được xác nhận đủ tiền.");
    }
    const shippingFee = Number(body?.shippingFee || 30000);
    const trackingCode = `SHIP-${Date.now()}`;

    await this.prisma.shipment.upsert({
      where: { orderId: id },
      update: {
        carrier: "GHN",
        trackingCode,
        shippingStatus: "SHIPPED",
        shippingFee: new Prisma.Decimal(shippingFee),
        codAmount: new Prisma.Decimal(this.calculateRemainingCodAmount(order)),
      },
      create: {
        orderId: id,
        carrier: "GHN",
        trackingCode,
        shippingStatus: "SHIPPED",
        shippingFee: new Prisma.Decimal(shippingFee),
        codAmount: new Prisma.Decimal(this.calculateRemainingCodAmount(order)),
      },
    });

    await this.prisma.order.update({
      where: { id },
      data: {
        status: OrderStatus.SHIPPED,
        fulfillmentStatus: FulfillmentStatus.FULFILLED,
        shippingFee: qr ? order.shippingFee : new Prisma.Decimal(shippingFee),
        note: body?.note
          ? `${order.note ? order.note + " | " : ""}Ghi chú giao hàng: ${body.note}`
          : order.note,
      },
    });

    return {
      success: true,
      trackingCode,
      shippingFee,
      weight: Number(body?.weight || 0),
    };
  }



  async deleteOrder(orderId: string, user?: any) {
    const order = await this.prisma.order.findFirst({
      where: this.buildOrderWhereByUser(user, {
        id: orderId,
      }),
      include: {
        items: true,
      },
    });

    if (!order) {
      throw new NotFoundException("Không tìm thấy đơn hàng");
    }

    this.assertOrderActionPermission(user, "orders.delete", order.branchId || null);

    await this.prisma.$transaction(async (tx) => {
      if (
        order.status === OrderStatus.APPROVED ||
        order.status === OrderStatus.PACKING
      ) {
        await this.restoreStockForOrder(
          tx,
          order.id,
          order.branchId || null
        );
      }

      await tx.payment.deleteMany({
        where: {
          orderId: order.id,
        },
      });

      await tx.shipment.deleteMany({
        where: {
          orderId: order.id,
        },
      });

      await tx.orderItem.deleteMany({
        where: {
          orderId: order.id,
        },
      });

      await tx.order.delete({
        where: {
          id: order.id,
        },
      });
    });

    return {
      success: true,
      message: "Đã xoá đơn hàng",
    };
  }

  async getInventoryMovements(limit = 100, user?: any) {
    const where = this.isOwner(user)
      ? {}
      : {
        branchId: this.resolveBranchIdFromUser(user) || "__NO_BRANCH__",
      };

    const rows = await this.prisma.inventoryMovement.findMany({
      where,
      orderBy: { createdAt: "desc" },
      take: limit,
      include: {
        variant: {
          include: {
            product: true,
          },
        },
      },
    });

    return rows.map((row) => ({
      id: row.id,
      type: row.type,
      qty: row.qty,
      note: row.note,
      refType: row.refType,
      refId: row.refId,
      branchId: row.branchId,
      createdAt: new Date(row.createdAt).toLocaleString("vi-VN"),
      sku: row.variant?.sku || "—",
      productName: row.variant?.product?.name || "—",
      color: row.variant?.color || "",
      size: row.variant?.size || "",
    }));
  }
}
