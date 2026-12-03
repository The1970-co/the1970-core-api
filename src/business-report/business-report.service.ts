import { Injectable, OnModuleInit, OnModuleDestroy, ForbiddenException, BadRequestException } from '@nestjs/common';
import { PrismaService } from '../prisma/prisma.service';
import { DashboardService } from '../dashboard/dashboard.service';
import { MobilePushService } from '../mobile-push/mobile-push.service';
import { ShipmentService } from '../shipment/shipment.service';
import { OrderService } from '../order/order.service';

const TZ = 'Asia/Ho_Chi_Minh';
const KEY_PREFIX = 'business_report_settings:';
const METRICS = ['orders','pos','cod','createdRevenue','successRevenue','actualProfit','estimatedProfit','ads'] as const;
type Metric = typeof METRICS[number];
type AlertName = 'pos' | 'cod' | 'revenue' | 'growth' | 'record' | 'decline';
type ReportSettings = {
  enabled: boolean; slots: { time: string; enabled: boolean }[];
  metrics: Record<Metric, boolean>;
  alerts: Record<AlertName, boolean>;
  posTarget: number; codTarget: number; revenueTarget: number;
  growthPct: number; declinePct: number; recordDays: 7 | 14 | 30;
  operatingCostEnabled: boolean; dailyOperatingCost: number;
  productReport: { enabled: boolean; slots: { time: string; enabled: boolean }[]; topN: number };
};
const defaults: ReportSettings = {
  enabled: true,
  slots: [{time:'12:00',enabled:true},{time:'20:00',enabled:true},{time:'22:00',enabled:true}],
  metrics: {orders:true,pos:true,cod:true,createdRevenue:true,successRevenue:true,actualProfit:false,estimatedProfit:false,ads:false},
  alerts: {pos:false,cod:false,revenue:false,growth:true,record:true,decline:false},
  posTarget: 20_000_000, codTarget: 30_000_000, revenueTarget: 50_000_000,
  growthPct: 0, declinePct: 20, recordDays: 7,
  operatingCostEnabled: true, dailyOperatingCost: 7_000_000,
  productReport: { enabled: false, slots: [{time:'21:00',enabled:true}], topN: 20 },
};

// Convert a local wall-clock date/time to UTC; no dependence on Railway's TZ.
function vnParts(d = new Date()) {
  const p = new Intl.DateTimeFormat('en-GB', {timeZone:TZ,year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hourCycle:'h23'}).formatToParts(d);
  const v = (k:string) => p.find(x=>x.type===k)?.value || '00';
  return {day:`${v('year')}-${v('month')}-${v('day')}`,time:`${v('hour')}:${v('minute')}`, minutes:Number(v('hour'))*60+Number(v('minute'))};
}
function vnUtc(day: string, mins=0) {
  const [y,m,d]=day.split('-').map(Number);
  return new Date(Date.UTC(y,m-1,d,Math.floor(mins/60)-7,mins%60));
}
function shiftDay(day:string, days:number) {
  const d=vnUtc(day); d.setUTCDate(d.getUTCDate()+days);
  return vnParts(d).day;
}
const fmt = (n:number) => new Intl.NumberFormat('vi-VN').format(Math.round(n));
const num = (n:any) => Number.isFinite(Number(n)) ? Number(n) : 0;

// Product-report calculation follows DashboardPage (2026-12-03).
type ProductFulfillmentFilter = "all" | "shipped" | "unshipped";

type ProductReportOrderDetail = {
  orderId: string;
  orderCode: string;
  customerName: string;
  source: string;
  group: "POS" | "Facebook" | "Khác";
  status: string;
  paymentStatus: string;
  quantity: number;
  revenue: number;
};

type ProductEconomicsPayload = {
  fromDate: string; toDate: string; fetchedAt: string; adsAvailable: boolean;
  catalog: Array<{ id: string; sku: string; productId: string; productName: string; costPrice: number | null }>;
  ads: Array<{ productId: string; name: string; code: string; spend: number; ads: number; activeAds: number; knownStatuses: number }>;
  unallocatedSpend: number; unallocatedAds: number; totalSpend: number;
  unmatched?: Array<{ id: string; name: string; spend: number; reason: string }>;
};

type ProductOrderReportItem = {
  totalCost?: number | null;
  adsSpend?: number | null;
  adsPerUnit?: number | null;
  profitAfterAds?: number | null;
  profitPerUnit?: number | null;
  profitMargin?: number | null;
  adsInfo?: ProductEconomicsPayload["ads"][number];
  id: string;
  productId?: string | null;
  variantId?: string | null;
  name: string;
  sku?: string | null;
  meta?: string | null;
  orderCount: number;
  quantity: number;
  revenue: number;
  shippedQty: number;
  unshippedQty: number;
  shippedOrderCount?: number;
  unshippedOrderCount?: number;
  actionUrl?: string;
  productName?: string | null;
  variantName?: string | null;
  size?: string | null;
  color?: string | null;
  avgOrderValue?: number;
  orderCodes?: string[];
  customerNames?: string[];
  sources?: string[];
  orderStatuses?: string[];
  cancelledOrderCount?: number;
  orderDetails?: ProductReportOrderDetail[];
  channelQty?: { pos: number; facebook: number; other: number };
};

type DashboardOrderLine = {
  id?: string | null;
  productId?: string | null;
  variantId?: string | null;
  productName?: string | null;
  variantName?: string | null;
  name?: string | null;
  sku?: string | null;
  quantity?: number | string | null;
  qty?: number | string | null;
  price?: number | string | null;
  unitPrice?: number | string | null;
  salePrice?: number | string | null;
  finalPrice?: number | string | null;
  total?: number | string | null;
  lineTotal?: number | string | null;
  amount?: number | string | null;
  totalAmount?: number | string | null;
  finalAmount?: number | string | null;
  costPrice?: number | string | null;
  unitCost?: number | string | null;
  cost?: number | string | null;
  lineCost?: number | string | null;
  totalCost?: number | string | null;
  status?: string | null;
  fulfillmentStatus?: string | null;
  exportedQty?: number | string | null;
  shippedQty?: number | string | null;
};

type DashboardOrderRow = {
  id?: string | null;
  code?: string | null;
  orderCode?: string | null;
  customerName?: string | null;
  customer?: { name?: string | null; phone?: string | null } | null;
  phone?: string | null;
  status?: string | null;
  fulfillmentStatus?: string | null;
  deliveryStatus?: string | null;
  shippingStatus?: string | null;
  shipmentStatus?: string | null;
  trackingStatus?: string | null;
  carrierStatus?: string | null;
  carrierStatusName?: string | null;
  ghnStatus?: string | null;
  codStatus?: string | null;
  paymentMethod?: string | null;
  paymentType?: string | null;
  paymentStatus?: string | null;
  salesChannel?: string | null;
  channel?: string | null;
  orderType?: string | null;
  finalAmount?: number | string | null;
  totalAmount?: number | string | null;
  createdAt?: string | null;
  updatedAt?: string | null;
  shipment?: {
    id?: string | null;
    carrier?: string | null;
    trackingCode?: string | null;
    shippingStatus?: string | null;
    partnerStatus?: string | null;
    ahamoveStatus?: string | null;
    ahamoveSubStatus?: string | null;
    updatedAt?: string | null;
  } | null;
  ahamoveStatus?: string | null;
  ahamoveSubStatus?: string | null;
  items?: DashboardOrderLine[];
  orderItems?: DashboardOrderLine[];
  lines?: DashboardOrderLine[];
  orderLines?: DashboardOrderLine[];
  details?: DashboardOrderLine[];
};

function toNumber(value: unknown) {
  const parsed = Number(value || 0);
  return Number.isFinite(parsed) ? parsed : 0;
}

function normalizeStatusText(value?: unknown) {
  return String(value || "")
    .trim()
    .toLowerCase()
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .replace(/đ/g, "d")
    .replace(/[\s_-]+/g, " ")
    .trim();
}

function isCancelledStatusValue(value?: unknown) {
  const text = normalizeStatusText(value);
  if (!text) return false;
  return (
    text === "cancelled" ||
    text === "canceled" ||
    text === "cancel" ||
    text.includes("da huy") ||
    text.includes("huy don") ||
    text.includes("huy")
  );
}

function isCancelledOrder(order: DashboardOrderRow) {
  return (
    isCancelledStatusValue(order.status) ||
    isCancelledStatusValue(order.fulfillmentStatus) ||
    isCancelledStatusValue(order.deliveryStatus) ||
    isCancelledStatusValue(order.shippingStatus) ||
    isCancelledStatusValue(order.shipmentStatus) ||
    isCancelledStatusValue(order.shipment?.shippingStatus) ||
    isCancelledStatusValue(order.shipment?.partnerStatus)
  );
}

function orderStatusLabel(value?: unknown) {
  const raw = String(value || "").trim();
  const text = normalizeStatusText(raw);
  if (!text) return "Chưa rõ";
  if (isCancelledStatusValue(text)) return "Đã huỷ";
  if (text.includes("completed") || text.includes("complete") || text.includes("hoan thanh")) return "Hoàn thành";
  if (text.includes("delivered") || text.includes("giao thanh cong") || text.includes("da giao")) return "Đã giao";
  if (text.includes("fulfilled") || text.includes("fulfill")) return "Đã xử lý";
  if (text.includes("shipped") || text.includes("shipping") || text.includes("dang giao")) return "Đang giao";
  if (text.includes("approved") || text.includes("duyet")) return "Đã duyệt";
  if (text.includes("new") || text.includes("created") || text.includes("pending") || text.includes("moi")) return "Mới tạo";
  if (text.includes("processing") || text.includes("packing") || text.includes("xu ly")) return "Đang xử lý";
  return raw || "Chưa rõ";
}

function formatQty(value: unknown) {
  return new Intl.NumberFormat("vi-VN").format(toNumber(value));
}

function sumProductChannelQty(details: ProductReportOrderDetail[]) {
  return details.reduce(
    (acc, detail) => {
      const group = String(detail.group || "").toLowerCase();
      const source = String(detail.source || "").toLowerCase();
      const qty = toNumber(detail.quantity);
      if (group === "pos" || (!group && source.includes("pos"))) acc.pos += qty;
      else if (group === "facebook" || (!group && /facebook|fb|cod|meta/.test(source))) acc.facebook += qty;
      else acc.other += qty;
      return acc;
    },
    { pos: 0, facebook: 0, other: 0 },
  );
}

function orderLinesOf(order: DashboardOrderRow): DashboardOrderLine[] {
  return (
    order.items ||
    order.orderItems ||
    order.lines ||
    order.orderLines ||
    order.details ||
    []
  );
}

function isPosOrder(order: DashboardOrderRow) {
  const raw =
    `${order.salesChannel || ""} ${order.channel || ""} ${order.orderType || ""} ${order.paymentMethod || ""}`.toLowerCase();
  return (
    raw.includes("pos") ||
    raw.includes("bán lẻ") ||
    raw.includes("ban le") ||
    raw.includes("retail") ||
    raw.includes("quầy") ||
    raw.includes("quay")
  );
}

function isCodOrder(order: DashboardOrderRow) {
  const raw =
    `${order.salesChannel || ""} ${order.channel || ""} ${order.orderType || ""} ${order.paymentMethod || ""} ${order.paymentType || ""}`.toLowerCase();
  // Với hệ thống The 1970: đơn Facebook được xem như nhóm COD/online cần giao hàng.
  return (
    raw.includes("facebook") ||
    raw.includes("fb") ||
    raw.includes("meta") ||
    raw.includes("cod") ||
    raw.includes("giao hàng") ||
    raw.includes("ship") ||
    raw.includes("delivery")
  );
}

function getOrderAmount(order: DashboardOrderRow) {
  return toNumber(order.finalAmount ?? order.totalAmount ?? 0);
}

function isOrderInDateRange(
  order: DashboardOrderRow,
  fromDate: string,
  toDate: string,
) {
  if (!order.createdAt) return true;
  const created = new Date(order.createdAt);
  if (Number.isNaN(created.getTime())) return true;
  const start = new Date(`${fromDate}T00:00:00+07:00`);
  const end = new Date(`${toDate}T23:59:59.999+07:00`);
  return created >= start && created <= end;
}

function isLineShipped(order: DashboardOrderRow, line: DashboardOrderLine) {
  const raw =
    `${line.status || ""} ${line.fulfillmentStatus || ""} ${order.status || ""} ${order.fulfillmentStatus || ""}`.toLowerCase();
  return (
    raw.includes("shipped") ||
    raw.includes("delivered") ||
    raw.includes("completed") ||
    raw.includes("success") ||
    raw.includes("xuất") ||
    raw.includes("xuat") ||
    raw.includes("đã giao") ||
    raw.includes("da giao")
  );
}

function getOrderLineQty(line: DashboardOrderLine) {
  return toNumber(line.quantity ?? line.qty ?? 0);
}

function getOrderLineRevenue(line: DashboardOrderLine) {
  const qty = getOrderLineQty(line);
  const direct = toNumber(
    line.total ??
      line.lineTotal ??
      line.amount ??
      line.totalAmount ??
      line.finalAmount,
  );
  if (direct > 0) return direct;
  const unit = toNumber(
    line.price ?? line.unitPrice ?? line.salePrice ?? line.finalPrice,
  );
  return unit * qty;
}

function productReportFromOrders(
  orders: DashboardOrderRow[],
): ProductOrderReportItem[] {
  const activeOrders = orders.filter((order) => !isCancelledOrder(order));
  const map = new Map<
    string,
    ProductOrderReportItem & {
      orderIds: Set<string>;
      orderCodeSet: Set<string>;
      customerSet: Set<string>;
      sourceSet: Set<string>;
      orderStatusSet: Set<string>;
      orderDetails: ProductReportOrderDetail[];
    }
  >();

  activeOrders.forEach((order, orderIndex) => {
    const orderId = String(
      order.id || order.code || order.orderCode || orderIndex,
    );
    const orderCode = String(order.code || order.orderCode || order.id || "—");
    const customerName = String(
      order.customerName || order.customer?.name || "—",
    );
    const source = String(
      order.salesChannel || order.channel || order.orderType || "—",
    );
    const group: "POS" | "Facebook" | "Khác" = isPosOrder(order)
      ? "POS"
      : isCodOrder(order)
        ? "Facebook"
        : "Khác";
    const lines = orderLinesOf(order);
    const orderAmount = getOrderAmount(order);
    const totalQtyInOrder = lines.reduce(
      (sum, line) => sum + getOrderLineQty(line),
      0,
    );

    lines.forEach((line, lineIndex) => {
      const qty = getOrderLineQty(line);
      if (qty <= 0) return;

      const key = String(
        line.variantId ||
          line.productId ||
          line.sku ||
          line.id ||
          `${line.name || line.productName || "SP"}-${lineIndex}`,
      );
      const productName = String(
        line.productName ||
          line.name ||
          line.variantName ||
          line.sku ||
          "Sản phẩm",
      );
      const variantName = String(line.variantName || line.name || "");
      const shippedQty = isLineShipped(order, line)
        ? toNumber(line.shippedQty ?? line.exportedQty ?? qty)
        : toNumber(line.shippedQty ?? line.exportedQty ?? 0);
      const directRevenue = getOrderLineRevenue(line);
      const revenue =
        directRevenue > 0
          ? directRevenue
          : totalQtyInOrder > 0
            ? Math.round((orderAmount * qty) / totalQtyInOrder)
            : 0;
      const existing = map.get(key);

      if (!existing) {
        map.set(key, {
          id: key,
          productId: line.productId || null,
          variantId: line.variantId || null,
          name: variantName || productName,
          productName,
          variantName,
          sku: line.sku || null,
          meta: line.sku || null,
          orderCount: 0,
          quantity: 0,
          revenue: 0,
          shippedQty: 0,
          unshippedQty: 0,
          avgOrderValue: 0,
          orderCodes: [],
          customerNames: [],
          sources: [],
          orderStatuses: [],
          cancelledOrderCount: 0,
          orderDetails: [],
          orderIds: new Set<string>(),
          orderCodeSet: new Set<string>(),
          customerSet: new Set<string>(),
          sourceSet: new Set<string>(),
          orderStatusSet: new Set<string>(),
        });
      }

      const target = map.get(key)!;
      target.orderIds.add(orderId);
      if (orderCode && orderCode !== "—") target.orderCodeSet.add(orderCode);
      if (customerName && customerName !== "—")
        target.customerSet.add(customerName);
      if (source && source !== "—") target.sourceSet.add(source);
      target.orderStatusSet.add(
        orderStatusLabel(order.status || order.fulfillmentStatus || order.deliveryStatus),
      );
      target.orderDetails.push({
        orderId,
        orderCode,
        customerName,
        source,
        group,
        status: String(order.status || order.fulfillmentStatus || "—"),
        paymentStatus: String(
          order.paymentStatus ||
            order.paymentMethod ||
            order.paymentType ||
            "—",
        ),
        quantity: qty,
        revenue,
      });
      target.quantity += qty;
      target.revenue += revenue;
      target.shippedQty += shippedQty;
      target.unshippedQty += Math.max(qty - shippedQty, 0);
    });
  });

  return Array.from(map.values())
    .map((item) => ({
      ...item,
      orderCount: item.orderIds.size,
      avgOrderValue: item.orderIds.size
        ? Math.round(item.revenue / item.orderIds.size)
        : 0,
      orderCodes: Array.from(item.orderCodeSet).slice(0, 12),
      customerNames: Array.from(item.customerSet).slice(0, 12),
      sources: Array.from(item.sourceSet).slice(0, 12),
      orderStatuses: Array.from(item.orderStatusSet).slice(0, 8),
      channelQty: sumProductChannelQty(item.orderDetails),
      orderDetails: item.orderDetails.slice(0, 200),
      orderIds: undefined,
      orderCodeSet: undefined,
      customerSet: undefined,
      sourceSet: undefined,
      orderStatusSet: undefined,
    }))
    .sort(
      (a, b) =>
        b.quantity - a.quantity ||
        b.revenue - a.revenue ||
        b.orderCount - a.orderCount,
    );
}

function mergeProductRowsByMainProduct(
  rows: ProductOrderReportItem[],
): ProductOrderReportItem[] {
  const map = new Map<
    string,
    ProductOrderReportItem & {
      orderIdSet: Set<string>;
      orderCodeSet: Set<string>;
      customerSet: Set<string>;
      sourceSet: Set<string>;
      statusSet: Set<string>;
      variantSet: Set<string>;
      skuSet: Set<string>;
      detailRows: ProductReportOrderDetail[];
    }
  >();

  rows.forEach((row, index) => {
    const productName = String(row.productName || row.name || "Sản phẩm").trim();
    const key = String(row.productId || productName || row.id || index).toLowerCase();

    if (!map.has(key)) {
      map.set(key, {
        ...row,
        id: `main-${key}`,
        name: productName,
        productName,
        variantName: "",
        sku: "",
        meta: "",
        orderCount: 0,
        quantity: 0,
        revenue: 0,
        totalCost: 0,
        shippedQty: 0,
        unshippedQty: 0,
        shippedOrderCount: 0,
        unshippedOrderCount: 0,
        avgOrderValue: 0,
        orderCodes: [],
        customerNames: [],
        sources: [],
        orderStatuses: [],
        cancelledOrderCount: 0,
        orderDetails: [],
        orderIdSet: new Set<string>(),
        orderCodeSet: new Set<string>(),
        customerSet: new Set<string>(),
        sourceSet: new Set<string>(),
        statusSet: new Set<string>(),
        variantSet: new Set<string>(),
        skuSet: new Set<string>(),
        detailRows: [],
        channelQty: { pos: 0, facebook: 0, other: 0 },
      });
    }

    const target = map.get(key)!;
    const details = Array.isArray(row.orderDetails) ? row.orderDetails : [];

    if (details.length) {
      details.forEach((detail) => {
        const orderKey = String(detail.orderId || detail.orderCode || "").trim();
        if (orderKey) target.orderIdSet.add(orderKey);
        if (detail.orderCode) target.orderCodeSet.add(detail.orderCode);
        if (detail.customerName) target.customerSet.add(detail.customerName);
        if (detail.source) target.sourceSet.add(detail.source);
        if (detail.status) target.statusSet.add(orderStatusLabel(detail.status));
        target.detailRows.push(detail);
      });
    } else {
      for (let i = 0; i < Math.max(1, toNumber(row.orderCount)); i += 1) {
        target.orderIdSet.add(`${row.id}-${i}`);
      }
      (row.orderCodes || []).forEach((value) => target.orderCodeSet.add(value));
      (row.customerNames || []).forEach((value) => target.customerSet.add(value));
      (row.sources || []).forEach((value) => target.sourceSet.add(value));
      (row.orderStatuses || []).forEach((value) => target.statusSet.add(value));
    }

    if (row.variantName && row.variantName !== productName) {
      target.variantSet.add(String(row.variantName));
    }
    if (row.sku) target.skuSet.add(String(row.sku));

    const perChannel = row.channelQty || (details.length ? sumProductChannelQty(details) : null);
    if (perChannel && target.channelQty) {
      target.channelQty.pos += toNumber(perChannel.pos);
      target.channelQty.facebook += toNumber(perChannel.facebook);
      target.channelQty.other += toNumber(perChannel.other);
    } else {
      // Không suy đoán số lượng từ danh sách tên nguồn nếu API không trả chi tiết.
      target.channelQty = undefined;
    }
    target.quantity += toNumber(row.quantity);
    target.revenue += toNumber(row.revenue);
    target.totalCost = target.totalCost == null || row.totalCost == null ? null : target.totalCost + row.totalCost;
    target.shippedQty += toNumber(row.shippedQty);
    target.unshippedQty += toNumber(row.unshippedQty);
    target.cancelledOrderCount =
      toNumber(target.cancelledOrderCount) + toNumber(row.cancelledOrderCount);
  });

  return Array.from(map.values()).map((item) => {
    const variantCount = item.variantSet.size;
    const skuCount = item.skuSet.size;
    const orderCount = item.orderIdSet.size || toNumber(item.orderCount);

    return {
      ...item,
      orderCount,
      avgOrderValue: orderCount ? Math.round(item.revenue / orderCount) : 0,
      variantName: variantCount ? `${formatQty(variantCount)} phiên bản` : "Gộp sản phẩm chính",
      sku: skuCount ? `${formatQty(skuCount)} SKU` : null,
      meta: skuCount
        ? Array.from(item.skuSet).slice(0, 3).join(", ") +
          (skuCount > 3 ? ` +${skuCount - 3}` : "")
        : null,
      orderCodes: Array.from(item.orderCodeSet).slice(0, 12),
      customerNames: Array.from(item.customerSet).slice(0, 12),
      sources: Array.from(item.sourceSet).slice(0, 12),
      orderStatuses: Array.from(item.statusSet).slice(0, 8),
      orderDetails: item.detailRows.slice(0, 300),
      orderIdSet: undefined,
      orderCodeSet: undefined,
      customerSet: undefined,
      sourceSet: undefined,
      statusSet: undefined,
      variantSet: undefined,
      skuSet: undefined,
      detailRows: undefined,
    } as ProductOrderReportItem;
  });
}

function enrichProductRows(rows: ProductOrderReportItem[], economics: ProductEconomicsPayload | null): ProductOrderReportItem[] {
    const variants = economics?.catalog || [];
    const byId = new Map(variants.map(v => [v.id, v]));
    const bySku = new Map(variants.map(v => [v.sku.trim().toUpperCase(), v]));
    return rows.map(row => {
      const v = byId.get(row.variantId || "") || bySku.get(String(row.sku || "").trim().toUpperCase());
      return { ...row, productId: v?.productId || row.productId,
        productName: v?.productName || row.productName,
        totalCost: v?.costPrice != null && v.costPrice > 0 ? v.costPrice * row.quantity : null };
    });
}
function buildProductReportRows(economicsRows: ProductOrderReportItem[], economics: ProductEconomicsPayload | null, mainProduct = true) {
  const adsByProduct = new Map((economics?.ads || []).map(a => [a.productId, a]));
  return (mainProduct
    ? mergeProductRowsByMainProduct(economicsRows)
    : economicsRows).map((row): ProductOrderReportItem => {
      const adsInfo = adsByProduct.get(row.productId || "");
      // Ads are a product-family expense. Never repeat the full spend on each variant.
      const adsSpend = mainProduct && economics?.adsAvailable && row.productId ? (adsInfo?.spend || 0) : null;
      const profitAfterAds = adsSpend != null && row.totalCost != null ? row.revenue - row.totalCost - adsSpend : null;
      return { ...row, adsInfo, adsSpend,
        adsPerUnit: adsSpend != null && row.quantity > 0 ? adsSpend / row.quantity : null,
        profitAfterAds,
        profitPerUnit: profitAfterAds != null && row.quantity > 0 ? profitAfterAds / row.quantity : null,
        profitMargin: profitAfterAds != null && row.revenue > 0 ? profitAfterAds / row.revenue * 100 : null };
    });
}
function matchesProductFulfillmentFilter(item: ProductOrderReportItem, fulfillment: ProductFulfillmentFilter) {
  if (fulfillment === 'shipped') return item.shippedQty > 0;
  if (fulfillment === 'unshipped') return item.unshippedQty > 0 || item.shippedQty === 0;
  return true;
}
function summarizeProductReport(rows: ProductOrderReportItem[], filteredRows: ProductOrderReportItem[], fulfillment: ProductFulfillmentFilter) {
  const productReportSummarySourceRows = rows.filter(
    item => matchesProductFulfillmentFilter(item, fulfillment),
  );
  const productReportSummaryOrderIds = new Set<string>();
  let productReportFallbackOrderCount = 0;

  productReportSummarySourceRows.forEach((item, itemIndex) => {
    const details = Array.isArray(item.orderDetails) ? item.orderDetails : [];
    if (details.length) {
      details.forEach((detail, detailIndex) => {
        const key = String(
          detail.orderId || detail.orderCode || `${item.id || itemIndex}-${detailIndex}`,
        ).trim();
        if (key) productReportSummaryOrderIds.add(key);
      });
      return;
    }

    productReportFallbackOrderCount += toNumber(item.orderCount);
  });

  const productReportSummaryTotals = productReportSummarySourceRows.reduce(
    (acc, item) => ({
      quantity: acc.quantity + item.quantity,
      revenue: acc.revenue + item.revenue,
    }),
    { quantity: 0, revenue: 0 },
  );

  return {
    productCount: filteredRows.length,
    orderCount: productReportSummaryOrderIds.size || productReportFallbackOrderCount,
    quantity: productReportSummaryTotals.quantity,
    revenue: productReportSummaryTotals.revenue,
  };

}



@Injectable()
export class BusinessReportService implements OnModuleInit, OnModuleDestroy {
  private timer?: ReturnType<typeof setTimeout>;
  private scheduleVersion = 0;
  private readonly RETRY_DELAY_MS = 90_000;
  private readonly MAX_DELIVERY_ATTEMPTS = 3;
  private readonly DELIVERY_WINDOW_MS = 10 * 60_000;
  private nextScheduledAt: Date | null = null;
  private running=false;
  private lastTickAt: Date | null = null;
  private lastTickError: string | null = null;
  private lastTickSummary: Record<string, unknown> | null = null;
  constructor(private prisma:PrismaService, private dashboard:DashboardService, private push:MobilePushService, private shipment:ShipmentService, private orders:OrderService) {}
  onModuleInit() {
    // One-shot timer to the next configured local time; no per-minute polling.
    void this.planNextRun(true).catch(error => console.error('[REPORT_SCHEDULER_INIT_FAILED]', error));
  }
  onModuleDestroy() {
    ++this.scheduleVersion;
    if (this.timer) clearTimeout(this.timer);
    this.timer = undefined;
  }

  private async planNextRun(checkRecent = false) {
    const version = ++this.scheduleVersion;
    if (this.timer) clearTimeout(this.timer);
    this.timer = undefined;
    this.nextScheduledAt = null;

    // A startup check catches a due slot missed by a short Railway restart.
    if (checkRecent) await this.tick();
    if (version !== this.scheduleVersion) return;

    const [staff, activeTokens] = await Promise.all([
      this.prisma.staffUser.findMany({
        where: { isActive: true },
        select: { id: true, role: true, roles: { select: { roleCode: true } } },
      }),
      this.prisma.mobilePushToken.findMany({
        where: { isActive: true, platform: 'ios', provider: 'apns', userId: { not: null } },
        select: { userId: true },
      }),
    ]);
    if (version !== this.scheduleVersion) return;
    const authorized = new Set(staff.filter(user => {
      const roles = [user.role, ...user.roles.map(role => role.roleCode)]
        .map(role => String(role || '').trim().toLowerCase());
      return roles.includes('owner') || roles.includes('admin');
    }).map(user => user.id));
    const userIds = [...new Set(activeTokens.map(t => t.userId).filter((id): id is string => Boolean(id)))]
      .filter(id => authorized.has(id));

    const now = Date.now();
    const today = vnParts(new Date()).day;
    // Midnight refresh picks up device registrations without a periodic scan.
    let nearest = vnUtc(shiftDay(today, 1)).getTime() + 1000;
    for (const userId of userIds) {
      const cfg = await this.settings({ id: userId, role: 'OWNER' });
      if (version !== this.scheduleVersion) return;
      const slots = [
        ...(cfg.enabled ? cfg.slots : []),
        ...(cfg.productReport.enabled ? cfg.productReport.slots : []),
      ].filter(x => x.enabled);
      for (const slot of slots) {
        const [hour, minute] = slot.time.split(':').map(Number);
        if (!Number.isInteger(hour) || !Number.isInteger(minute)) continue;
        const mins = hour * 60 + minute;
        let dueAt = vnUtc(today, mins).getTime() + 1000;
        if (dueAt <= now) dueAt = vnUtc(shiftDay(today, 1), mins).getTime() + 1000;
        nearest = Math.min(nearest, dueAt);
      }
    }
    // Retry failed scheduled notifications with a one-shot timer, not per-minute polling.
    // Retry window is limited to 10 minutes after the configured slot.
    const todayRows=await this.prisma.businessReportDelivery.findMany({
      where:{userId:{in:userIds},OR:[
        {key:{contains:`:${today}:`}},
      ],status:{in:['FAILED_1','FAILED_2','NO_DEVICE_1','NO_DEVICE_2','SENDING_1','SENDING_2','SENDING_3']}},
      select:{key:true,status:true,updatedAt:true},take:200,
    });
    for(const row of todayRows){
      const m=/^(daily|products):[^:]+:(\d{4}-\d{2}-\d{2}):(\d{2}:\d{2})$/.exec(row.key);
      if(!m)continue;
      const [h,min]=m[3].split(':').map(Number);
      const start=vnUtc(m[2],h*60+min).getTime();
      const deadline=start+this.DELIVERY_WINDOW_MS;
      const delay=/^SENDING_/.test(row.status)?5*60_000:this.RETRY_DELAY_MS;
      const candidate=Math.max(now+1000,row.updatedAt.getTime()+delay);
      if(candidate<=deadline && candidate<nearest)nearest=candidate;
    }
    if (version !== this.scheduleVersion) return;
    this.nextScheduledAt = new Date(nearest);
    this.timer = setTimeout(() => {
      if (version !== this.scheduleVersion) return;
      void (async () => {
        try { await this.tick(); }
        catch (error) { console.error('[REPORT_SCHEDULER_RUN_FAILED]', error); }
        finally { await this.planNextRun(); }
      })().catch(error => console.error('[REPORT_SCHEDULER_REARM_FAILED]', error));
    }, Math.max(1, nearest - Date.now()));
    console.log('[REPORT_SCHEDULER_NEXT]', this.nextScheduledAt.toISOString());
  }

  private owner(user:any) {
    const id=String(user?.id || user?.userId || '');
    if(!id) throw new ForbiddenException('Không xác định tài khoản');
    const roles = [user?.role, ...(Array.isArray(user?.roles) ? user.roles.map((r:any) => typeof r === 'string' ? r : r?.roleCode) : [])]
      .map((r:any) => String(r || '').trim().toLowerCase());
    if(!roles.includes('owner') && !roles.includes('admin')) throw new ForbiddenException('Chỉ owner/admin được cấu hình báo cáo doanh thu và lợi nhuận');
    return id;
  }
  async settings(user:any) {
    const id=this.owner(user);
    const row=await this.prisma.systemSetting.findUnique({where:{key:KEY_PREFIX+id}});
    const v=(row?.value || {}) as Partial<ReportSettings>;
    return {
      ...defaults,...v,
      slots:Array.isArray(v.slots)?v.slots:defaults.slots,
      metrics:{...defaults.metrics,...v.metrics},
      alerts:{...defaults.alerts,...v.alerts},
      productReport: { ...defaults.productReport, ...(v.productReport || {}), slots: Array.isArray(v.productReport?.slots) ? v.productReport.slots : defaults.productReport.slots },
    } as ReportSettings;
  }
  async save(user:any, input:Partial<ReportSettings>) {
    const id=this.owner(user), prev=await this.settings(user);
    const slots=Array.isArray(input.slots) ? input.slots.map(x=>({time:String(x.time),enabled:Boolean(x.enabled)})) : prev.slots;
    if(slots.length>12 || slots.some(x=>!/^(?:[01]\d|2[0-3]):[0-5]\d$/.test(x.time))) throw new BadRequestException('Giờ gửi phải là HH:mm; tối đa 12 mốc');
    const productSlots = Array.isArray(input.productReport?.slots) ? input.productReport.slots.map(x=>({time:String(x.time),enabled:Boolean(x.enabled)})) : prev.productReport.slots;
    if(productSlots.length>12 || productSlots.some(x=>!/^(?:[01]\d|2[0-3]):[0-5]\d$/.test(x.time))) throw new BadRequestException('Giờ báo cáo sản phẩm phải là HH:mm; tối đa 12 mốc');
    const safeNum=(v:any,f:number,max=1e12)=>v===undefined?f:Math.max(0,Math.min(max,num(v)));
    const next:ReportSettings={
      enabled:input.enabled===undefined?prev.enabled:Boolean(input.enabled),
      slots,
      metrics:Object.fromEntries(METRICS.map(k=>[k,input.metrics?.[k]===undefined?prev.metrics[k]:Boolean(input.metrics[k])])) as Record<Metric,boolean>,
      alerts:Object.fromEntries((Object.keys(defaults.alerts) as AlertName[]).map(k=>[k,input.alerts?.[k]===undefined?prev.alerts[k]:Boolean(input.alerts[k])])) as Record<AlertName,boolean>,
      posTarget:safeNum(input.posTarget,prev.posTarget),codTarget:safeNum(input.codTarget,prev.codTarget),revenueTarget:safeNum(input.revenueTarget,prev.revenueTarget),
      growthPct:safeNum(input.growthPct,prev.growthPct,10000),declinePct:safeNum(input.declinePct,prev.declinePct,100),
      recordDays:[7,14,30].includes(Number(input.recordDays))?Number(input.recordDays) as 7|14|30:prev.recordDays,
      operatingCostEnabled:input.operatingCostEnabled===undefined?prev.operatingCostEnabled:Boolean(input.operatingCostEnabled),
      dailyOperatingCost:safeNum(input.dailyOperatingCost,prev.dailyOperatingCost),
      productReport:{
        enabled:input.productReport?.enabled===undefined?prev.productReport.enabled:Boolean(input.productReport.enabled),
        slots:productSlots,
        topN:Math.min(20,Math.max(1,Math.floor(safeNum(input.productReport?.topN,prev.productReport.topN,20)))),
      },
    };
    await this.prisma.systemSetting.upsert({where:{key:KEY_PREFIX+id},create:{key:KEY_PREFIX+id,value:next as any},update:{value:next as any}});
    void this.planNextRun().catch(error => console.error('[REPORT_SCHEDULER_REPLAN_FAILED]', error));
    return next;
  }
  async history(user:any) {const id=this.owner(user);return this.prisma.businessReportDelivery.findMany({where:{userId:id},orderBy:{createdAt:'desc'},take:50});}
  async devices(user:any) {
    const userId=this.owner(user);
    const devices=await this.prisma.mobilePushToken.findMany({
      where:{userId,isActive:true,platform:'ios',provider:'apns'},
      select:{id:true,deviceId:true,appVersion:true,lastSeenAt:true,createdAt:true,token:true},
      orderBy:{lastSeenAt:'desc'},take:50,
    });
    return devices.map((d,i)=>({id:d.id,label:`iPhone ${i+1} · ${d.token.slice(-6)}`,deviceId:d.deviceId,appVersion:d.appVersion,lastSeenAt:d.lastSeenAt}));
  }

  // Dashboard Web currently combines DashboardService (daily ads) with
  // ShipmentService.getWarRoomDeliveryRevenue (actual delivered sales and created orders).
  // Keep the same two independent sources here. Never infer delivered sales from
  // overview.dailyRows.raw.revenue, which includes non-delivered orders.
  async snapshot(settings:ReportSettings, now=new Date()) {
    const p=vnParts(now);
    const [overview, warRoom] = await Promise.all([
      this.dashboard.getOverview(),
      this.shipment.getWarRoomDeliveryRevenue({range:'today',fromDate:p.day,toDate:p.day}),
    ]);
    if (!warRoom || !Array.isArray(warRoom.dailySuccessRows) || !Array.isArray(warRoom.createdOrders)) {
      throw new Error('War Room chưa trả đủ dữ liệu giao thành công và đơn tạo; ngừng gửi báo cáo để tránh số liệu sai');
    }
    const daily=(overview.dailyRows || []) as any[];
    const today=daily.find(r=>String(r.date || '').slice(0,10)===p.day)?.raw || {};
    const delivered=(warRoom.dailySuccessRows as any[]).find(r=>String(r.date || '').slice(0,10)===p.day);
    // No delivered row today means zero delivered revenue, NOT overview daily revenue.
    const revenue=num(delivered?.successAmount);
    const cost=num(delivered?.successCost);
    const ads=num(today.adsCost);
    const operating=settings.operatingCostEnabled?settings.dailyOperatingCost:0;

    const created=(warRoom.createdOrders as any[]).filter(order=>{
      const status=String(order?.status || '').trim().toUpperCase();
      return status!=='CANCELLED' && status!=='CANCELED';
    });
    const channelOf=(order:any):'pos'|'facebook'|'other'=>{
      const value=String([order.salesChannel,order.channel,order.orderType,order.paymentMethod,order.paymentType].filter(Boolean).join(' '))
        .toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g,'').replace(/đ/g,'d');
      if(/pos|ban le|retail|quay/.test(value))return 'pos';
      if(/facebook|\bfb\b|meta|cod|giao hang|ship|delivery/.test(value))return 'facebook';
      return 'other';
    };
    const amountOf=(order:any)=>num(order.finalAmount ?? order.totalAmount ?? order.amount);
    const costOf=(order:any)=>{
      const items=Array.isArray(order.items)?order.items:Array.isArray(order.orderItems)?order.orderItems:[];
      return items.reduce((sum:number,item:any)=>{
        const direct=num(item.lineCost ?? item.totalCost ?? item.costAmount ?? item.totalCostAmount ?? item.costTotal);
        if(direct>0)return sum+direct;
        const unit=num(item.costPrice ?? item.unitCost ?? item.cost ?? item.variant?.costPrice ?? item.productVariant?.costPrice ?? item.inventoryCost ?? item.importPrice);
        return sum+unit*num(item.qty ?? item.quantity);
      },0);
    };
    const pos=created.filter(x=>channelOf(x)==='pos');
    const cod=created.filter(x=>channelOf(x)==='facebook');
    const sum=(rows:any[], f:(x:any)=>number)=>rows.reduce((total,x)=>total+f(x),0);
    const posRevenue=sum(pos,amountOf),codRevenue=sum(cod,amountOf);
    const createdRevenue=posRevenue+codRevenue;
    const directCreatedCost=sum([...pos,...cod],costOf);
    // Match DashboardPage.tsx: direct cost if available, otherwise today's actual
    // cost ratio, falling back to 42% when there is no usable actual cost ratio.
    const successCostRate=revenue>0&&cost>0?cost/revenue:0;
    const estimatedCost=directCreatedCost>0?directCreatedCost:
      createdRevenue>0?Math.round(createdRevenue*(successCostRate || 0.42)):0;
    const actualProfit=revenue-cost-ads-operating;
    const estimatedProfit=createdRevenue-estimatedCost-ads-operating;
    return {day:p.day,time:p.time,minutes:p.minutes,
      orders:created.length,pos:pos.length,cod:cod.length,
      createdRevenue:sum(created,amountOf),posRevenue,codRevenue,
      successRevenue:revenue,actualProfit,estimatedProfit,
      ads,operating,historical:daily,
    };
  }
  // Use exactly the order list service that powers /orders on the web Dashboard.
  // For scheduled notifications, no Meta API call is required; the same catalog
  // and grouping are used, with the existing all-orders scope.
  async productSnapshot(now = new Date(), requestedDay?: string, options: {
    fromDate?: string; toDate?: string; fulfillment?: string; user?: any; includeAds?: boolean;
  } = {}) {
    const current = vnParts(now);
    const fromDate = options.fromDate ?? requestedDay ?? current.day;
    const toDate = options.toDate ?? requestedDay ?? fromDate;
    const valid = (s:string) => /^\d{4}-\d{2}-\d{2}$/.test(s) && Number.isFinite(Date.parse(s)) && new Date(s).toISOString().slice(0,10) === s;
    if (!valid(fromDate) || !valid(toDate) || fromDate > toDate || Date.parse(toDate)-Date.parse(fromDate)>365*86400000) {
      throw new BadRequestException('Khoảng ngày báo cáo không hợp lệ');
    }
    const fulfillment = options.fulfillment ?? 'all';
    if (fulfillment !== 'all' && fulfillment !== 'shipped' && fulfillment !== 'unshipped') throw new BadRequestException('Bộ lọc xuất kho không hợp lệ');
    const user = options.user;
    this.owner(user);
    const loadOrders = async () => {
      const rows: DashboardOrderRow[] = [];
      const seen = new Set<string>();
      for (let page=1; page<=100; page++) {
        const response = await this.orders.getOrders({page,pageSize:100,dateFrom:fromDate,dateTo:toDate}, user);
        if (!Array.isArray(response?.data)) throw new Error('Không lấy được danh sách đơn từ nguồn Tổng quan');
        for (const order of response.data as DashboardOrderRow[]) {
          const key = String(order.id || order.orderCode || order.code || '').trim();
          if (key && seen.has(key)) continue;
          if (key) seen.add(key);
          if (isOrderInDateRange(order, fromDate, toDate) && !isCancelledOrder(order)) rows.push(order);
        }
        if (page >= response.pagination.totalPages) return rows;
      }
      throw new BadRequestException('Khoảng ngày vượt giới hạn 10.000 đơn của Tổng quan; hãy chọn kỳ ngắn hơn');
    };
    const loadEconomics = async (): Promise<ProductEconomicsPayload | null> => {
      if (options.includeAds) {
        // Same endpoint implementation as /dashboard/product-economics.
        const e = await this.dashboard.getProductEconomics(fromDate,toDate);
        return e;
      }
      const variants = await this.prisma.productVariant.findMany({select:{id:true,sku:true,productId:true,costPrice:true,product:{select:{name:true}}}});
      return {fromDate,toDate,fetchedAt:now.toISOString(),adsAvailable:false,ads:[],unallocatedSpend:0,unallocatedAds:0,totalSpend:0,
        catalog:variants.map(v=>({id:v.id,sku:v.sku,productId:v.productId,productName:v.product.name,costPrice:v.costPrice==null?null:num(v.costPrice)}))};
    };
    const [orders,economics] = await Promise.all([loadOrders(),loadEconomics()]);
    const rows = productReportFromOrders(orders);
    const filtered = buildProductReportRows(enrichProductRows(rows,economics),economics,true)
      .filter(row=>matchesProductFulfillmentFilter(row,fulfillment)).sort((a,b)=>b.quantity-a.quantity);
    const summary = summarizeProductReport(rows,filtered,fulfillment);
    // Return only the fields needed by report UI and existing push formatter.
    const products = filtered.map(row=>({id:row.id,productId:row.productId ?? null,name:row.name,productName:row.productName,
      quantity:row.quantity,revenue:row.revenue,orderCount:row.orderCount,channelQty:row.channelQty,
      pos:row.channelQty?.pos ?? 0,facebook:row.channelQty?.facebook ?? 0,other:row.channelQty?.other ?? 0,
      shippedQty:row.shippedQty,unshippedQty:row.unshippedQty,totalCost:row.totalCost ?? null,cost:row.totalCost ?? null,
      adsInfo:row.adsInfo,adsSpend:row.adsSpend ?? null,adsPerUnit:row.adsPerUnit ?? null,profitAfterAds:row.profitAfterAds ?? null,
      profitPerUnit:row.profitPerUnit ?? null,profitMargin:row.profitMargin ?? null}));
    return {day:fromDate,fromDate,toDate,time:current.time,fulfillment,...summary,products,
      economics: economics ? {adsAvailable:economics.adsAvailable,fetchedAt:economics.fetchedAt,totalSpend:economics.totalSpend,unallocatedSpend:economics.unallocatedSpend} : null};
  }

  private productPushBody(s:Awaited<ReturnType<BusinessReportService['productSnapshot']>>,topN:number){
    // Compact each line to fit APNs 4 KB payload; iOS banner can still truncate
    // independently of payload size. The app detail page is authoritative.
    const count=Math.min(20,Math.max(1,topN));
    const head=`${s.productCount} SP · ${s.orderCount} đơn · ${fmt(s.quantity)} cái · ${fmt(s.revenue)}đ`;
    const lines=s.products.slice(0,count).map((p,i)=>{
      const name=p.name.length>42?`${p.name.slice(0,41)}…`:p.name;
      return `${i+1}. ${name} · ${p.quantity}c (P${p.pos}/F${p.facebook}${p.other?`/K${p.other}`:''}) · ${fmt(p.revenue)}đ`;
    });
    const remaining=Math.max(0,s.products.length-count);
    const footer=remaining?`Còn ${remaining} SP. Chạm để xem đầy đủ trong App.`:'Chạm để xem chi tiết trong App.';
    return [head,...lines,footer].join('\n');
  }

  async productPreview(user:any, requestedDay?:string, fromDate?:string, toDate?:string, fulfillment?:string){
    this.owner(user);
    const s=await this.productSnapshot(new Date(),requestedDay,{fromDate,toDate,fulfillment,user,includeAds:true});
    const body=this.productPushBody(s,s.products.length);
    return {title:`Sản phẩm tạo đơn ${s.day} · ${s.time}`,body,snapshot:s};
  }
  async productTest(user:any,tokenId?:string){
    const id=this.owner(user);
    const c=await this.settings(user);
    const s=await this.productSnapshot(new Date(),undefined,{user});
    return this.push.notifyReport(id,'[Thử] Báo cáo sản phẩm',this.productPushBody(s,c.productReport.topN),{kind:'product_test',day:s.day,reportPath:'/mobile/reports/products'},tokenId);
  }

  private format(s:any,c:ReportSettings) {
    const entries:[Metric,string][]=[
      ['orders',`Đơn tạo ${fmt(s.orders)}`],['pos',`POS ${fmt(s.pos)}`],['cod',`COD ${fmt(s.cod)}`],
      ['createdRevenue',`Doanh thu tạo ${fmt(s.createdRevenue)}đ`],
      ['successRevenue',`Doanh thu thành công ${fmt(s.successRevenue)}đ`],
      ['actualProfit',`Lợi nhuận thực tế ${fmt(s.actualProfit)}đ`],
      ['estimatedProfit',`Lợi nhuận ước tính ${fmt(s.estimatedProfit)}đ`],
      ['ads',`Ads ${fmt(s.ads)}đ`],
    ];
    return entries.filter(([key])=>c.metrics[key]).map(([,v])=>v).join(' · ') || 'Không có chỉ số được bật';
  }
  async preview(user:any) { const c=await this.settings(user);const s=await this.snapshot(c);return {snapshot:s, title:`Báo cáo kinh doanh ${s.time}`,body:this.format(s,c)}; }
  async test(user:any, tokenId?:string, kind:'daily'|'growth'='daily') {
    const id=this.owner(user),c=await this.settings(user),s=await this.snapshot(c);
    const title=kind==='growth'?'[Thử] Cảnh báo tăng trưởng':'[Thử] Báo cáo kinh doanh';
    const body=kind==='growth'?`Doanh thu thành công hiện tại: ${fmt(s.successRevenue)}đ. Đây là thông báo thử.`:this.format(s,c);
    // Only tokens belonging to the authenticated owner/admin may be addressed.
    return this.push.notifyReport(id,title,body,{kind:kind==='growth'?'growth':'test',day:s.day},tokenId);
  }
  private async deliver(userId:string,key:string,kind:string,title:string,body:string,day:string) {
    // Unique database key + conditional status transition: only one Railway replica may send.
    const existing = await this.prisma.businessReportDelivery.findUnique({where:{key},select:{status:true,updatedAt:true}});
    if (!existing) {
      try {
        await this.prisma.businessReportDelivery.create({data:{key,userId,kind,title,body}});
      } catch(e:any) {
        if(e?.code!=='P2002')throw e;
      }
    }
    const current = await this.prisma.businessReportDelivery.findUnique({where:{key},select:{status:true,updatedAt:true}});
    if (!current) return;
    const status=String(current.status);
    // SENT is final. A late retry must never re-send an APNs-accepted notification.
    if(status==='SENT' || status==='FAILED_3' || status==='NO_DEVICE_3')return;
    const retryMatch=/^(?:FAILED|NO_DEVICE)_(1|2)$/.exec(status);
    const sendingMatch=/^SENDING_(1|2|3)$/.exec(status);
    let attempt=1;
    if(retryMatch){
      attempt=Number(retryMatch[1])+1;
      if(Date.now()-current.updatedAt.getTime()<this.RETRY_DELAY_MS)return;
    } else if(sendingMatch){
      // Recover worker crash; wait 5 minutes so an in-flight APNs call is not duplicated.
      if(Date.now()-current.updatedAt.getTime()<5*60_000)return;
      attempt=Number(sendingMatch[1]);
    } else if(status!=='PENDING')return;
    if(attempt>this.MAX_DELIVERY_ATTEMPTS)return;
    const claimed=await this.prisma.businessReportDelivery.updateMany({
      where:{key,status:current.status,updatedAt:current.updatedAt},
      data:{status:`SENDING_${attempt}`,error:null},
    });
    if(claimed.count!==1)return;
    try {
      const result=await this.push.notifyReport(userId,title,body,{kind,day,...(kind==='product'?{reportPath:'/mobile/reports/products'}:{})});
      const accepted=Number(result.sent||0)>0;
      const failed=Number(result.failed||0);
      const rejectedReasons=Array.isArray((result as any).devices) ? (result as any).devices.map((x:any)=>x?.reason).filter(Boolean).slice(0,3).join('; ') : '';
      const reason=(!accepted && !failed)?'NO_ACTIVE_DEVICE':(!accepted?(rejectedReasons||'APNS_REJECTED'):'');
      const nextStatus=accepted?'SENT':`${failed?'FAILED':'NO_DEVICE'}_${attempt}`;
      await this.prisma.businessReportDelivery.update({where:{key},data:{status:nextStatus,sent:Number(result.sent||0),failed,error:reason||null}});
      console.log('[REPORT_DELIVERY]',{key,attempt,status:nextStatus,sent:result.sent,failed});
    } catch(e:any){
      const message=String(e?.message||e).slice(0,500);
      await this.prisma.businessReportDelivery.update({where:{key},data:{status:`FAILED_${attempt}`,error:message}});
      console.error('[REPORT_DELIVERY_FAILED]',{key,attempt,error:message,apnsEnv:{
        hasKey:Boolean(process.env.APNS_KEY_BASE64||process.env.APNS_KEY_CONTENT||process.env.APNS_KEY||process.env.APNS_KEY_PATH),
        hasKeyId:Boolean(process.env.APNS_KEY_ID),hasTeamId:Boolean(process.env.APNS_TEAM_ID),
        service:process.env.RAILWAY_SERVICE_NAME||'unknown',deployment:process.env.RAILWAY_DEPLOYMENT_ID||'unknown'
      }});
    }
  }
  private retryEligibleStatus(status:string, updatedAt:Date, now=Date.now()) {
    const name=String(status||'');
    if(name==='PENDING')return true;
    if(/^(FAILED|NO_DEVICE)_[12]$/.test(name))return now-updatedAt.getTime()>=this.RETRY_DELAY_MS;
    if(/^SENDING_[123]$/.test(name))return now-updatedAt.getTime()>=5*60_000;
    return false;
  }
  // Diagnoses whether this API process is actually running the scheduler.
  async schedulerStatus(user:any) {
    const userId=this.owner(user);
    const c=await this.settings(user);
    const p=vnParts();
    const histories=await this.prisma.businessReportDelivery.findMany({
      where:{userId,OR:[{key:{startsWith:`daily:${userId}:${p.day}:`}},{key:{startsWith:`products:${userId}:${p.day}:`}}]},
      select:{key:true,status:true,createdAt:true,sent:true,failed:true,error:true},
      orderBy:{createdAt:'desc'},take:20,
    });
    return {
      serverNow:new Date().toISOString(),localNow:p, schedulerStarted:Boolean(this.timer),nextScheduledAt:this.nextScheduledAt?.toISOString() || null,
      isRunning:this.running,lastTickAt:this.lastTickAt,lastTickError:this.lastTickError,
      lastTickSummary:this.lastTickSummary,enabled:c.enabled,slots:c.slots,productReport:c.productReport,
      // Values that have passed should have delivery rows; otherwise scheduler is not delivering.
      dueToday:c.slots.filter(x=>x.enabled&&x.time<=p.time),productDueToday:c.productReport.enabled?c.productReport.slots.filter(x=>x.enabled&&x.time<=p.time):[],histories,
    };
  }

  async runSchedulerCheck(user:any) {
    this.owner(user);
    await this.tick();
    return this.schedulerStatus(user);
  }

  private async tick(){
    if(this.running)return; this.running=true;
    const stats={owners:0, dueSlots:0, sentChecks:0, skipped:0, errors:0};
    this.lastTickAt=new Date();
    this.lastTickError=null;
    try {
      const p=vnParts();
      // JWT login and /auth/me use StaffUser + StaffUserRole, never AdminUser.
      // Only active APNs devices belonging to active owner/admin StaffUser may receive reports.
      const [staff, activeTokens] = await Promise.all([
        this.prisma.staffUser.findMany({
          where:{isActive:true},
          select:{id:true,role:true,roles:{select:{roleCode:true}}},
        }),
        this.prisma.mobilePushToken.findMany({
          where:{isActive:true,platform:'ios',provider:'apns',userId:{not:null}},
          select:{userId:true},
        }),
      ]);
      const authorized = new Set(staff.filter(user => {
        const roles = [user.role, ...user.roles.map(role => role.roleCode)]
          .map(role => String(role || '').trim().toLowerCase());
        return roles.includes('owner') || roles.includes('admin');
      }).map(user => user.id));
      const deviceIds = new Set(activeTokens.map(token => token.userId).filter((id):id is string => Boolean(id)));
      // Saved settings are loaded by settings(user) for each eligible device account.
      // Saved settings are per account; devices get its default schedule even without saved settings.
      const ids = [...deviceIds].filter(id => authorized.has(id));
      // Do not print a recipient/heartbeat entry every minute; status API retains diagnostics.
      // The periodic timer only checks the clock. Reports are generated at configured slots.
      for(const userId of ids){
        stats.owners++;
        try {
        const c=await this.settings({id:userId,role:'OWNER'});
        if(!c.enabled && !c.productReport.enabled)continue;
        // Exactly one delivery key per user, report type, day and configured HH:mm.
        // A short grace period handles scheduler delays/restarts without sending old reports hours late.
        const GRACE_MINUTES = 10;
        const due = (slots: {time:string;enabled:boolean}[]) => slots.filter(slot => {
          if (!slot.enabled) return false;
          const [hh,mm] = slot.time.split(':').map(Number);
          const elapsed = p.minutes - (hh*60+mm);
          return elapsed >= 0 && elapsed <= GRACE_MINUTES;
        });
        const productSlots=c.productReport.enabled?due(c.productReport.slots):[];
        const dailySlots=c.enabled?due(c.slots):[];
        if (!productSlots.length && !dailySlots.length) continue;

        // Cheap DB lookups first. Avoid inventory/order/dashboard snapshots if already delivered.
        const productKeys=productSlots.map(x=>`products:${userId}:${p.day}:${x.time}`);
        const dailyKeys=dailySlots.map(x=>`daily:${userId}:${p.day}:${x.time}`);
        const allKeys=[...productKeys,...dailyKeys];
        const existing=allKeys.length?await this.prisma.businessReportDelivery.findMany({
          where:{key:{in:allKeys}},select:{key:true,status:true,updatedAt:true},
        }):[];
        const existingByKey=new Map(existing.map(x=>[x.key,x]));
        const requiresDelivery=(key:string)=>{
          const row=existingByKey.get(key);
          return !row || this.retryEligibleStatus(row.status,row.updatedAt);
        };
        const pendingProducts=productSlots.filter(x=>requiresDelivery(`products:${userId}:${p.day}:${x.time}`));
        const pendingDaily=dailySlots.filter(x=>requiresDelivery(`daily:${userId}:${p.day}:${x.time}`));
        stats.dueSlots+=productSlots.length+dailySlots.length;
        stats.skipped+=allKeys.length-pendingProducts.length-pendingDaily.length;
        if(!pendingProducts.length && !pendingDaily.length) continue;

        // Product report is independent of business report: each has its own timetable.
        if(pendingProducts.length){
          const productData=await this.productSnapshot(new Date(),undefined,{user:{id:userId,role:'OWNER'}});
          const productBody=this.productPushBody(productData,c.productReport.topN);
          for(const slot of pendingProducts){
            stats.sentChecks++;
            await this.deliver(userId,`products:${userId}:${p.day}:${slot.time}`,'product',`Báo cáo sản phẩm ${slot.time}`,productBody,p.day);
          }
        }
        let businessSnapshot: Awaited<ReturnType<BusinessReportService['snapshot']>> | null = null;
        if(pendingDaily.length){
          const s=await this.snapshot(c);
          businessSnapshot=s;
          for(const slot of pendingDaily){
            stats.sentChecks++;
            await this.deliver(userId,`daily:${userId}:${p.day}:${slot.time}`,'daily',`Báo cáo kinh doanh ${slot.time}`,this.format(s,c),p.day);
          }
        }
        // Threshold/growth/record alerts are separate features. They must NOT trigger
        // expensive snapshots or database INSERT attempts every 5 minutes.
        // To avoid repeated scans and noisy log errors, evaluate them at a report slot only.
        if(pendingDaily.length && c.enabled){
          const s=businessSnapshot!;
          for(const [name,value,threshold,label] of [
            ['pos',s.posRevenue,c.posTarget,'POS'],['cod',s.codRevenue,c.codTarget,'COD'],['revenue',s.createdRevenue,c.revenueTarget,'Tổng doanh thu tạo'],
          ] as const) {
            if(c.alerts[name]&&threshold>0&&value>=threshold) await this.deliver(userId,`threshold:${name}:${userId}:${p.day}:${threshold}`,name,`${label} đạt mục tiêu`,`${label} hôm nay đạt ${fmt(value)}đ, vượt mốc ${fmt(threshold)}đ.`,p.day);
          }
          if(c.alerts.growth||c.alerts.decline){
            const previous=shiftDay(p.day,-1);
            const [a,b]=await Promise.all([
              this.prisma.order.aggregate({where:{status:{not:'CANCELLED'},soldAt:{gte:vnUtc(previous),lt:vnUtc(previous,p.minutes)}},_sum:{finalAmount:true}}),
              this.prisma.order.aggregate({where:{status:{not:'CANCELLED'},soldAt:{gte:vnUtc(p.day),lt:new Date()}},_sum:{finalAmount:true}}),
            ]);
            const before=num(a._sum.finalAmount),current=num(b._sum.finalAmount);
            if(before>0){
              const pct=100*(current-before)/before;
              if(c.alerts.growth&&pct>0&&pct>=c.growthPct)await this.deliver(userId,`growth:${userId}:${p.day}:${c.growthPct}`,'growth','Doanh thu tăng trưởng',`Doanh thu thành công tăng ${pct.toFixed(1)}% so với hôm qua cùng giờ (${fmt(current)}đ).`,p.day);
              if(c.alerts.decline&&pct<0&&pct<=-c.declinePct)await this.deliver(userId,`decline:${userId}:${p.day}:${c.declinePct}`,'decline','Doanh thu giảm',`Doanh thu thành công giảm ${Math.abs(pct).toFixed(1)}% so với hôm qua cùng giờ.`,p.day);
            }
          }
          if(c.alerts.record){
            const past=s.historical.filter((r:any)=>r.date<p.day&&r.date>=shiftDay(p.day,-c.recordDays));
            if(past.length===c.recordDays&&s.createdRevenue>0){
              const highest=Math.max(...past.map((r:any)=>num(r.raw?.createdAmount)));
              if(s.createdRevenue>highest)await this.deliver(userId,`record:${userId}:${p.day}:${c.recordDays}`,'record',`Kỷ lục doanh thu ${c.recordDays} ngày`,`Doanh thu tạo đơn ${fmt(s.createdRevenue)}đ, vượt mức cao nhất ${fmt(highest)}đ.`,p.day);
            }
          }
        }
        } catch (error:any) {
          stats.errors++;
          console.error(`[REPORT_SCHEDULER_USER_FAILED] user=${userId}`,error);
        }
      }
    } catch(error:any) {
      this.lastTickError=String(error?.message || error);
      console.error('[REPORT_SCHEDULER_TICK_FAILED]',error);
      throw error;
    } finally {
      this.lastTickSummary=stats;
      this.running=false;
      // Only log actual delivery checks/errors, not 1 heartbeat per minute (per replica).
      if(stats.sentChecks>0 || stats.errors>0 || this.lastTickError)
        console.log('[REPORT_SCHEDULER_TICK]',{at:this.lastTickAt?.toISOString(),...stats});
    }
  }
}
