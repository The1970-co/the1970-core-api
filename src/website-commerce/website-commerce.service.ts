import { readUsAddress } from "./us-address";
import { BadRequestException, Injectable, ServiceUnavailableException } from "@nestjs/common";
import { PrismaService } from "../prisma/prisma.service";
import { WebsiteSettingsService } from "../website-settings/website-settings.service";

import { PayosService } from "./payos.service";
import { ShipmentService } from "../shipment/shipment.service";

const VIETQR_BANK_BIN_FALLBACK: Record<string, string> = {
  agribank: "970405",
  vba: "970405",
  vietcombank: "970436",
  vcb: "970436",
  vietinbank: "970415",
  icb: "970415",
  bidv: "970418",
  mb: "970422",
  mbbank: "970422",
  techcombank: "970407",
  tcb: "970407",
  acb: "970416",
  vpbank: "970432",
  vpb: "970432",
  tpbank: "970423",
  tpb: "970423",
  sacombank: "970403",
  stb: "970403",
  hdbank: "970437",
  hdb: "970437",
  vib: "970441",
  shb: "970443",
  msb: "970426",
  ocb: "970448",
  lpbank: "970449",
  lpb: "970449",
};

type AddressOption = { id: string; name: string };
type CheckoutItem = { variantId: string; qty: number };

@Injectable()
export class WebsiteCommerceService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly settings: WebsiteSettingsService,
    private readonly shipment: ShipmentService,
    private readonly payos: PayosService,
  ) {}

  // Only valid parent IDs can reach GHN. Shared in-flight requests and TTL
  // prevent a new carrier request for every visitor; failures are not cached.
  private readonly addressCache = new Map<string, { expires: number; rows: AddressOption[] }>();
  private readonly addressPending = new Map<string, Promise<AddressOption[]>>();
  private readonly addressTtlMs = 6 * 60 * 60 * 1000;

  private async cachedAddress(key: string, load: () => Promise<AddressOption[]>): Promise<AddressOption[]> {
    const cached = this.addressCache.get(key);
    if (cached && cached.expires > Date.now()) return cached.rows;
    const pending = this.addressPending.get(key);
    if (pending) return pending;
    const task = Promise.resolve().then(load).then(rows => {
      if (!rows.length) throw new ServiceUnavailableException("GHN chưa trả danh sách địa chỉ. Vui lòng thử lại.");
      this.addressCache.set(key, { expires: Date.now() + this.addressTtlMs, rows });
      return rows;
    }).catch(() => {
      if (cached) return cached.rows; // last known good geography during carrier outage
      throw new ServiceUnavailableException("Chưa tải được địa chỉ GHN. Vui lòng thử lại.");
    }).finally(() => { this.addressPending.delete(key); });
    this.addressPending.set(key, task);
    return task;
  }

  private addressId(value: unknown): string {
    const id = String(value ?? "").trim();
    if (!/^[1-9]\d{0,8}$/.test(id)) throw new BadRequestException("Mã địa chỉ không hợp lệ.");
    return id;
  }

  private addressRows(raw: unknown, idKey: string, nameKey: string): AddressOption[] {
    if (!Array.isArray(raw)) return [];
    const rows = new Map<string, AddressOption>();
    for (const item of raw) {
      const id = String(item?.[idKey] ?? "").trim();
      const name = String(item?.[nameKey] ?? "").trim();
      if (id && name && !rows.has(id)) rows.set(id, {id, name});
    }
    return [...rows.values()].sort((a,b) => a.name.localeCompare(b.name, "vi"));
  }

  addressProvinces() {
    return this.cachedAddress("provinces", async () => this.addressRows(await this.shipment.ghnProvinces(), "ProvinceID", "ProvinceName"));
  }

  async addressDistricts(value: unknown) {
    const id = this.addressId(value);
    if (!(await this.addressProvinces()).some(row => row.id === id)) throw new BadRequestException("Tỉnh / thành phố không hợp lệ.");
    return this.cachedAddress(`districts:${id}`, async () => {
      const rows = await this.shipment.ghnDistricts(Number(id));
      return this.addressRows(Array.isArray(rows) ? rows.filter(row => row.ProvinceID == null || String(row.ProvinceID) === id) : rows, "DistrictID", "DistrictName");
    });
  }

  async addressWards(provinceValue: unknown, districtValue: unknown) {
    const provinceId = this.addressId(provinceValue);
    const districtId = this.addressId(districtValue);
    if (!(await this.addressDistricts(provinceId)).some(row => row.id === districtId)) throw new BadRequestException("Quận / huyện không thuộc tỉnh đã chọn.");
    return this.cachedAddress(`wards:${districtId}`, async () => {
      const rows = await this.shipment.ghnWards(Number(districtId));
      return this.addressRows(Array.isArray(rows) ? rows.filter(row => row.DistrictID == null || String(row.DistrictID) === districtId) : rows, "WardCode", "WardName");
    });
  }

  private async validateShippingAddress(body: any) {
    const provinceId = this.addressId(body?.provinceId);
    const districtId = this.addressId(body?.districtId);
    const wardCode = String(body?.wardCode ?? "").trim();
    if (!wardCode || wardCode.length > 40) throw new BadRequestException("Chọn phường / xã nhận hàng.");
    const province = (await this.addressProvinces()).find(row => row.id === provinceId);
    const district = (await this.addressDistricts(provinceId)).find(row => row.id === districtId);
    const ward = (await this.addressWards(provinceId, districtId)).find(row => row.id === wardCode);
    if (!province || !district || !ward) throw new BadRequestException("Địa chỉ không hợp lệ. Vui lòng chọn lại tỉnh, huyện, xã.");
    return { province: province.name, district: district.name, ward: ward.name, districtId: Number(district.id), wardCode: ward.id };
  }

  private phoneVariants(input: string) {
    const digits = String(input || "").replace(/\D/g, "");
    if (!digits) return [];
    const local = digits.startsWith("84") ? `0${digits.slice(2)}` : digits;
    const intl = local.startsWith("0") ? `84${local.slice(1)}` : local;
    return [...new Set([digits, local, `+${intl}`, intl])];
  }

  private async customerByPhone(phone: string) {
    const variants = this.phoneVariants(phone);
    if (!variants.length) return null;
    return this.prisma.customer.findFirst({
      where: {
        OR: variants.map((x) => ({ phone: x })),
      },
      orderBy: { updatedAt: "desc" },
    });
  }

  private async customerStatus(phone: string, market = "VN") {
    const customer = await this.customerByPhone(phone);
    const cfg = await this.settings.get(market);
    const isNewCustomer = !customer;
    const discountPercent =
      isNewCustomer && cfg.newCustomerDiscountEnabled
        ? Number(cfg.newCustomerDiscountPercent || 0)
        : 0;

    return {
      exists: !!customer,
      isNewCustomer,
      customer: customer
        ? {
            id: customer.id,
            fullName: customer.fullName,
            phone: customer.phone,
            totalOrders: customer.totalOrders,
            totalSpent: Number(customer.totalSpent || 0),
            lastOrderAt: customer.lastOrderAt,
          }
        : null,
      discountPercent,
    };
  }

  // Website orders are fulfilled by the Quốc Oai warehouse, not the
  // customer's browser or an optional website settings value.
  private async getWebsiteBranchId(): Promise<string> {
    const branch = await this.prisma.branch.findUnique({
      where: { id: "QO" },
      select: { id: true, isActive: true },
    });
    if (!branch?.isActive) {
      throw new ServiceUnavailableException("Kho Quốc Oai (QO) chưa hoạt động. Vui lòng liên hệ THE 1970.");
    }
    return branch.id;
  }

  private async priceItems(items: CheckoutItem[]) {
    if (!Array.isArray(items) || !items.length) {
      throw new BadRequestException("Giỏ hàng đang trống.");
    }

    const ids = [...new Set(items.map((x) => String(x?.variantId || "")).filter(Boolean))];
    const variants = await this.prisma.productVariant.findMany({
      where: { id: { in: ids }, status: "ACTIVE" },
      include: {
        product: true,
        inventoryItems: true,
      },
    });

    const byId = new Map(variants.map((x) => [x.id, x]));
    const requestedQty = new Map<string, number>();
    for (const item of items) {
      const qty = Number(item?.qty);
      const id = String(item?.variantId || "");
      if (!id || !Number.isSafeInteger(qty) || qty < 1) {
        throw new BadRequestException("Số lượng sản phẩm không hợp lệ.");
      }
      const total = (requestedQty.get(id) || 0) + qty;
      if (!Number.isSafeInteger(total)) throw new BadRequestException("Số lượng sản phẩm không hợp lệ.");
      requestedQty.set(id, total);
    }
    return items.map((item) => {
      const variant = byId.get(String(item.variantId || ""));
      const qty = Math.max(1, Math.floor(Number(item.qty || 1)));
      if (!variant) throw new BadRequestException("Có sản phẩm trong giỏ không còn hợp lệ.");

      const available = variant.inventoryItems.reduce(
        (sum, x) =>
          sum + Math.max(0, Number(x.availableQty || 0) - Number(x.reservedQty || 0)),
        0,
      );
      if (available < (requestedQty.get(String(item.variantId)) || qty)) {
        throw new BadRequestException(
          `${variant.product.name} ${variant.color || ""} ${variant.size || ""} không đủ tồn trên toàn hệ thống.`,
        );
      }

      const unitPrice = Number(variant.price || 0);
      return {
        variant,
        qty,
        unitPrice,
        lineTotal: unitPrice * qty,
      };
    });
  }

  private async usCheckoutPrices(items: CheckoutItem[]) {
    const config = await this.settings.get("INTERNATIONAL");
    const payment = await this.settings.getPaymentOptions("INTERNATIONAL");
    if (process.env.WEBSITE_US_CHECKOUT_ENABLED !== "true" || !config.cartEnabled || !config.checkoutEnabled || !payment.codEnabled) {
      throw new BadRequestException("US checkout is not enabled.");
    }
    let usdPrices: Record<string,unknown>;
    try { usdPrices = JSON.parse(process.env.WEBSITE_US_PRICES_BY_SKU || "{}"); }
    catch { throw new BadRequestException("US pricing is unavailable."); }
    if (!usdPrices || typeof usdPrices !== "object" || Array.isArray(usdPrices)) throw new BadRequestException("US pricing is unavailable.");
    const priced = await this.priceItems(items);
    const published = await this.prisma.websiteProduct.findMany({
      where:{productId:{in:[...new Set(priced.map(item=>item.variant.product.id))]},status:"PUBLISHED",marketInternational:true},
      select:{productId:true,colorKey:true},
    });
    return priced.map(item=>{
      const color=`color:${(item.variant.color||"").trim().normalize("NFC").toLowerCase()}`;
      const eligible=published.some(row=>row.productId===item.variant.product.id && (!row.colorKey || row.colorKey.trim().toLowerCase()===color));
      const sku=item.variant.sku||"";
      const usd=Object.prototype.hasOwnProperty.call(usdPrices,sku)?usdPrices[sku]:undefined;
      if(!eligible || typeof usd!=="number" || !Number.isFinite(usd) || usd<=0 || usd>100000 || Math.abs(usd*100-Math.round(usd*100))>0.000001) {
        throw new BadRequestException("An item is unavailable for US checkout.");
      }
      return {...item,unitPrice:usd,lineTotal:Math.round(usd*100)*item.qty/100};
    });
  }

  async quoteUs(body: any) {
    const items = await this.usCheckoutPrices(body?.items);
    return { currency:"USD", items:items.map(item=>({variantId:item.variant.id,unitPrice:item.unitPrice})),
      subtotal:Math.round(items.reduce((total,item)=>total+item.lineTotal,0)*100)/100 };
  }

  async createOrder(body: any, accountCustomerId?: string) {
    const market = String(body?.market || "VN").trim().toUpperCase();
    if (String(body?.market || "VN").trim().toUpperCase() === "INTERNATIONAL") throw new BadRequestException("Use the dedicated US checkout.");
    if (!["VN", "INTERNATIONAL"].includes(market)) throw new BadRequestException("Thị trường không hợp lệ.");
    const cfg = await this.settings.get(market);
    if (!cfg.cartEnabled || !cfg.checkoutEnabled) {
      throw new BadRequestException("Checkout website đang tắt.");
    }

    const paymentMethod = String(body?.paymentMethod || "COD").trim().toUpperCase();
    if (!["COD", "VIETQR"].includes(paymentMethod)) throw new BadRequestException("Phương thức thanh toán không hợp lệ.");
    const payment = await this.settings.getPaymentOptions(market);
    if (paymentMethod === "COD" && !payment.codEnabled) throw new BadRequestException("Thanh toán COD đang tắt.");
    if (paymentMethod === "VIETQR" && (!payment.qrEnabled || !payment.account || !payment.source)) throw new BadRequestException("Chuyển khoản VietQR chưa được bật hoặc tài khoản không còn hợp lệ.");
    const phone = String(body?.phone || "").trim();
    const fullName = String(body?.fullName || "").trim();
    const addressLine1 = String(body?.addressLine1 || "").trim();
    if (!phone || !fullName || !addressLine1) {
      throw new BadRequestException("Thiếu họ tên, số điện thoại hoặc địa chỉ.");
    }

    const international = market === "INTERNATIONAL";
    const usAddress = international && body?.country === "US" ? readUsAddress(body) : null;
    const phoneDigits=phone.replace(/\D/g,"");
    if(international && (!usAddress || !/^\+?[0-9(). -]+$/.test(phone) || !/^(?:1)?[2-9]\d{9}$/.test(phoneDigits) || paymentMethod!=="COD")) {
      throw new BadRequestException("A valid US address, US phone number and configured payment are required.");
    }
    const address = international ? null : await this.validateShippingAddress(body);
    const branchId = await this.getWebsiteBranchId();
    const priced = international ? await this.usCheckoutPrices(body?.items) : await this.priceItems(body?.items || []);
    const status = await this.customerStatus(phone, market);
    const rawSubtotal = priced.reduce((sum, x) => sum + x.lineTotal, 0);
    const subtotal = international ? Math.round(rawSubtotal*100)/100 : rawSubtotal;
    if(international && body?.expectedSubtotal!==subtotal) throw new BadRequestException("US prices have changed. Refresh your quote.");

    const discountPercent = international ? 0 : status.discountPercent;
    const discountAmount = Math.round((subtotal * discountPercent) / 100);
    const finalAmount = Math.max(0, subtotal - discountAmount);

    if (paymentMethod === "VIETQR" && (!Number.isSafeInteger(finalAmount) || finalAmount <= 0)) throw new BadRequestException("Số tiền VietQR không hợp lệ. Vui lòng liên hệ shop.");
    const payosIntent = paymentMethod === "VIETQR" && market === "VN" && this.payos.enabled ? this.payos.prepare() : null;
    const customer = accountCustomerId ? await this.prisma.customer.findUniqueOrThrow({where:{id:accountCustomerId}}) :
      (status.customer &&
        (await this.prisma.customer.findUnique({ where: { id: status.customer.id } }))) ||
      (await this.prisma.customer.create({
        data: {
          fullName,
          phone,
          source: "WEBSITE",
        },
      }));

    const orderCode = `WEB-${Date.now().toString(36).toUpperCase()}-${Math.random()
      .toString(36)
      .slice(2, 6)
      .toUpperCase()}`;

    const account = paymentMethod === "VIETQR" ? payment.account : null;
    const source = paymentMethod === "VIETQR" ? payment.source : null;
    const transferNote = orderCode.replace(/[^A-Z0-9 ]/g, " ").slice(0, 25);
    const bankAlias = account ? String(account.bankCode).trim() : "";
    const bankId = VIETQR_BANK_BIN_FALLBACK[bankAlias.toLowerCase()] || bankAlias;
    const transfer = account && source && !payosIntent ? {
      bankName: account.bankName || account.bankCode, accountNumber: account.accountNumber, accountName: account.accountName,
      amount: finalAmount, transferNote,
      qrUrl: `https://img.vietqr.io/image/${encodeURIComponent(bankId)}-${encodeURIComponent(account.accountNumber)}-qr_only.png?amount=${finalAmount}&addInfo=${encodeURIComponent(transferNote)}`,
    } : null;
    const order = await this.prisma.$transaction(async tx => {
      const created = await tx.order.create({
      data: {
        orderCode,
        salesChannel: market === "INTERNATIONAL" ? "INTL_WEB" : "VN_WEB",
        customerId: customer.id,
        customerName: fullName,
        customerPhone: phone,
        branchId,
        currency: market === "INTERNATIONAL" ? "USD" : "VND",
        totalAmount: subtotal,
        discountAmount,
        shippingFee: 0,
        finalAmount,
        paymentStatus: "UNPAID",
        fulfillmentStatus: "UNFULFILLED",
        status: "NEW",
        source: accountCustomerId ? "WEBSITE_ACCOUNT" : "WEBSITE",
        note: [payosIntent ? `Thanh toán payOS · ${payosIntent.code} · ${finalAmount} VND` : null, transfer ? `Thanh toán VietQR trước khi giao · ${transfer.transferNote} · ${transfer.amount} VND · ${transfer.bankName} ${transfer.accountNumber}` : null, String(body?.note || "").trim()].filter(Boolean).join(" | ") || null,
        // A pending intent carries zero received money; older reports sum payment amounts.
        // The expected amount and order code are server-generated and kept in transactionRef.
        ...((transfer || payosIntent) && source ? { payments: { create: {
          method: source.name, paymentSourceId: source.id, amount: 0, status: "UNPAID" as const,
          transactionRef: `WEB_QR:${finalAmount}:${orderCode}${payosIntent ? `:PAYOS:${payosIntent.code}` : ""}`,
          note: payosIntent ? `payOS ${payosIntent.code} · Cần thu ${finalAmount} VND` : `VietQR ${transfer!.transferNote} · Cần thu ${finalAmount} VND · ${transfer!.bankName} ${transfer!.accountNumber} · ${transfer!.accountName}`,
        } } } : {}),
        shippingRecipientName: fullName,
        shippingPhone: phone,
        shippingEmail: String(body?.email || "").trim() || null,
        shippingAddressLine1: addressLine1,
        shippingAddressLine2: String(body?.addressLine2 || "").trim() || null,
        shippingWard: usAddress?.postalCode ?? address?.ward ?? null,
        shippingDistrict: usAddress?.city ?? address?.district ?? null,
        shippingProvince: usAddress?.state ?? address?.province ?? null,
        shippingGhnDistrictId: address?.districtId ?? null,
        shippingGhnWardCode: address?.wardCode ?? null,
        shippingCountry: usAddress ? "United States" : "Vietnam",
        items: {
          create: priced.map(({ variant, qty, unitPrice, lineTotal }) => ({
            variantId: variant.id,
            sku: variant.sku,
            productName: variant.product.name,
            color: variant.color,
            size: variant.size,
            qty,
            unitPrice,
            lineTotal,
          })),
        },
      },
      include: { items: true },
      });
      if (payosIntent && source) await this.payos.persist(tx, payosIntent, created.id, finalAmount, source.id);
      return created;
    });
    // The order is already committed. Keep its receipt even when the provider is unavailable.
    const payosStatus = payosIntent ? await this.payos.initial(payosIntent.code).catch(() => ({state:"LINK_UNAVAILABLE", amount:finalAmount, amountPaid:0, transfer:null, checkoutUrl:null})) : null;

    return {
      id: order.id,
      orderCode: order.orderCode,
      subtotal,
      discountPercent,
      discountAmount,
      finalAmount,
      currency: order.currency,
      paymentMethod,
      transfer: payosIntent ? payosStatus?.transfer || null : transfer,
      ...(payosIntent ? { payos: { code:payosIntent.code, token:payosIntent.token, ...payosStatus } } : {}),
      messengerUrl: cfg.messengerEnabled ? cfg.messengerUrl : null,
      zaloUrl: cfg.zaloEnabled ? cfg.zaloUrl : null,
    };
  }
}
