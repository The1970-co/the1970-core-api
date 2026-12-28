import { BadRequestException, Injectable, UnauthorizedException, ServiceUnavailableException, HttpException, HttpStatus, NotFoundException } from "@nestjs/common";
import { FulfillmentStatus, OrderStatus, PaymentStatus, ProductStatus, SalesChannel, VariantStatus, Prisma } from "@prisma/client";
import { PrismaService } from "../prisma/prisma.service";
import { WebsiteCatalogService } from "../website-catalog/website-catalog.service";
import * as bcrypt from "bcrypt";
import * as jwt from "jsonwebtoken";
import { createHash, randomInt } from "crypto";

@Injectable()
export class StorefrontService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly websiteCatalog: WebsiteCatalogService,
  ) {}

  private accessSecret = process.env.CUSTOMER_JWT_SECRET || process.env.JWT_SECRET || (process.env.NODE_ENV === "production" ? "" : "dev-customer-secret");
  private refreshSecret = process.env.CUSTOMER_JWT_REFRESH_SECRET || process.env.CUSTOMER_JWT_SECRET || process.env.JWT_REFRESH_SECRET || this.accessSecret;

  private normalizePhone(value: unknown) {
    let digits = String(value || "").replace(/\D/g, "");
    if (digits.startsWith("84") && digits.length >= 11) digits = `0${digits.slice(2)}`;
    return digits;
  }
  private normalizeEmail(value: unknown) { return String(value || "").trim().toLowerCase(); }
  private hashToken(value: string) { return createHash("sha256").update(value).digest("hex"); }
  private money(value: unknown) { const n = Number(value || 0); return Number.isFinite(n) ? Math.round(n) : 0; }

  async listProducts(market: "VN"|"INTERNATIONAL" = "VN") {
    return this.websiteCatalog.publicList(market);
  }

  async getProduct(slug: string, market: "VN"|"INTERNATIONAL" = "VN") {
    return this.websiteCatalog.publicGet(slug, market);
  }

  private assertSecrets() {
    if (!this.accessSecret || !this.refreshSecret) throw new ServiceUnavailableException("Chưa cấu hình bảo mật tài khoản khách hàng.");
  }
  private async issueTokens(account: any, meta?: { userAgent?: string; ipAddress?: string }) {
    this.assertSecrets();
    const session = await this.prisma.customerSession.create({
      data: {
        accountId: account.id,
        refreshTokenHash: "pending",
        deviceInfo: String(meta?.userAgent || "").slice(0, 500) || null,
        ipAddress: String(meta?.ipAddress || "").slice(0, 80) || null,
        sessionVersion: account.sessionVersion || 1,
        expiresAt: new Date(Date.now() + 30 * 24 * 60 * 60 * 1000),
      },
    });
    const accessToken = jwt.sign({ sub: account.id, sid: session.id, sv: account.sessionVersion || 1, customerId: account.customerId, type: "customer" }, this.accessSecret, { expiresIn: "15m" });
    const refreshToken = jwt.sign({ sub: account.id, sid: session.id, sv: account.sessionVersion || 1, type: "customer-refresh" }, this.refreshSecret, { expiresIn: "30d" });
    await this.prisma.customerSession.update({ where: { id: session.id }, data: { refreshTokenHash: this.hashToken(refreshToken) } });
    return { accessToken, refreshToken };
  }

  private publicAccount(account: any) {
    return { id: account.id, customerId: account.customerId, phone: account.phone, email: account.email, fullName: account.customer?.fullName || "", phoneVerified: !!account.phoneVerifiedAt };
  }

  private validPhone(value: unknown) {
    const phone = this.normalizePhone(value);
    if (!/^0[35789]\d{8}$/.test(phone)) throw new BadRequestException("Số điện thoại Việt Nam không hợp lệ.");
    return phone;
  }
  private phoneAliases(phone: string) { return [phone, `84${phone.slice(1)}`, `+84${phone.slice(1)}`]; }
  private validatePassword(password: string) {
    if (password.length < 8 || Buffer.byteLength(password, "utf8") > 72) throw new BadRequestException("Mật khẩu từ 8 ký tự, tối đa 72 byte UTF-8.");
  }
  private otpConfig() {
    const sid = process.env.TWILIO_ACCOUNT_SID, token = process.env.TWILIO_AUTH_TOKEN, service = process.env.TWILIO_VERIFY_SERVICE_SID;
    if (!sid || !token || !service) throw new ServiceUnavailableException("Xác thực SMS chưa được cấu hình. Vui lòng liên hệ THE 1970.");
    return { sid, token, service };
  }
  private async verifyProvider(path: "Verifications" | "VerificationCheck", fields: Record<string,string>) {
    const {sid,token,service} = this.otpConfig();
    try {
      const r = await fetch(`https://verify.twilio.com/v2/Services/${encodeURIComponent(service)}/${path}`, {
        method: "POST", headers: {Authorization: `Basic ${Buffer.from(`${sid}:${token}`).toString("base64")}`, "Content-Type":"application/x-www-form-urlencoded"},
        body: new URLSearchParams(fields), signal: AbortSignal.timeout(15000),
      });
      if (!r.ok) {
        if (path === "VerificationCheck" && [400,404].includes(r.status)) throw new BadRequestException("Mã OTP không đúng hoặc đã hết hạn.");
        throw new ServiceUnavailableException("Không thực hiện được xác thực SMS. Vui lòng thử lại sau.");
      }
      return await r.json() as {status?:string};
    } catch(e) { if (e instanceof BadRequestException || e instanceof ServiceUnavailableException) throw e; throw new ServiceUnavailableException("Không kết nối được dịch vụ SMS."); }
  }
  async requestOtp(body: any, verifiedAccountPhone?: string) {
    const purpose = String(body?.purpose || "");
    if (!["REGISTER","RESET","VERIFY"].includes(purpose) || (purpose === "VERIFY" && !verifiedAccountPhone)) throw new BadRequestException("Yêu cầu OTP không hợp lệ.");
    const phone = this.validPhone(verifiedAccountPhone || body?.phone);
    this.otpConfig();
    // Database-backed per-phone and global throttles; provider also enforces its own quotas.
    const now = new Date();
    const row = await this.prisma.$transaction(async tx => {
      await tx.$queryRaw`SELECT pg_advisory_xact_lock(19702911)::text`;
      const recent = await tx.customerOtp.count({where:{phone,createdAt:{gte:new Date(now.getTime()-3600000)}}});
      const last = await tx.customerOtp.findFirst({where:{phone},orderBy:{createdAt:"desc"}});
      const global = await tx.customerOtp.count({where:{createdAt:{gte:new Date(now.getTime()-3600000)}}});
      const daily = await tx.customerOtp.count({where:{createdAt:{gte:new Date(now.getTime()-86400000)}}});
      if (recent>=5 || global>=100 || daily>=300 || (last && now.getTime()-last.createdAt.getTime()<60000)) throw new HttpException("Vui lòng đợi trước khi yêu cầu mã mới.",HttpStatus.TOO_MANY_REQUESTS);
      await tx.customerOtp.updateMany({where:{phone,purpose,verifiedAt:null},data:{expiresAt:now}});
      return tx.customerOtp.create({data:{phone,purpose,codeHash:"provider-managed",expiresAt:new Date(now.getTime()+600000)}});
    });
    try { await this.verifyProvider("Verifications",{To:`+84${phone.slice(1)}`,Channel:"sms"}); }
    catch(e) { await this.prisma.customerOtp.update({where:{id:row.id},data:{expiresAt:new Date()}});throw e; }
    return {success:true};
  }
  private async consumeOtp(phone: string, purpose: string, code: unknown) {
    const value=String(code||"").trim();
    if (!/^\d{4,10}$/.test(value)) throw new BadRequestException("Nhập mã OTP hợp lệ.");
    const row=await this.prisma.customerOtp.findFirst({where:{phone,purpose,verifiedAt:null,expiresAt:{gt:new Date()}},orderBy:{createdAt:"desc"}});
    if (!row) throw new BadRequestException("Mã OTP đã hết hạn. Vui lòng yêu cầu mã mới.");
    const attempt=await this.prisma.customerOtp.updateMany({where:{id:row.id,attempts:{lt:5},verifiedAt:null,expiresAt:{gt:new Date()}},data:{attempts:{increment:1}}});
    if (!attempt.count) throw new BadRequestException("Quá số lần thử OTP. Vui lòng yêu cầu mã mới.");
    const result=await this.verifyProvider("VerificationCheck",{To:`+84${phone.slice(1)}`,Code:value});
    if(result.status!=="approved") throw new BadRequestException("Mã OTP không đúng hoặc đã hết hạn.");
    const used=await this.prisma.customerOtp.updateMany({where:{id:row.id,verifiedAt:null,expiresAt:{gt:new Date()}},data:{verifiedAt:new Date()}});
    if(!used.count) throw new BadRequestException("Mã OTP đã được sử dụng.");
  }
  async register(body: any, meta?: { userAgent?: string; ipAddress?: string }) {
    this.assertSecrets();
    const fullName = String(body?.fullName || "").trim();
    const phone = this.validPhone(body?.phone);
    const email = this.normalizeEmail(body?.email) || null;
    const password = String(body?.password || "");
    this.validatePassword(password);
    if (!fullName || fullName.length > 150 || (email && (email.length>254 || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)))) throw new BadRequestException("Họ tên hoặc email không hợp lệ.");
    const duplicate=await this.prisma.customerAccount.findFirst({where:{OR:[{phone:{in:this.phoneAliases(phone)}},...(email?[{email}]:[])]}});
    if(duplicate) throw new BadRequestException("Số điện thoại hoặc email đã có tài khoản. Vui lòng đăng nhập hoặc khôi phục mật khẩu.");
    const matches=await this.prisma.customer.findMany({where:{phone:{in:this.phoneAliases(phone)}},take:2});
    if(matches.length>1) throw new BadRequestException("Có nhiều hồ sơ cùng số điện thoại. Vui lòng liên hệ shop để xác minh.");
    const existing=matches[0];
    const verified=Boolean(String(body?.otp||"").trim());
    if(existing&&!verified) throw new BadRequestException("CLAIM_VERIFICATION_REQUIRED");
    if(!verified && process.env.TWILIO_ACCOUNT_SID && process.env.TWILIO_AUTH_TOKEN && process.env.TWILIO_VERIFY_SERVICE_SID) throw new BadRequestException("OTP_REQUIRED");
    if(verified) await this.consumeOtp(phone,"REGISTER",body.otp);
    if(email && await this.prisma.customer.findFirst({where:{email:{equals:email,mode:"insensitive"},...(existing?{id:{not:existing.id}}:{})}})) throw new BadRequestException("Email đã được sử dụng. Vui lòng nhập email khác hoặc liên hệ shop.");
    const passwordHash=await bcrypt.hash(password,12);
    const account=await this.prisma.$transaction(async tx=>{
      const customer=existing ? await tx.customer.findUniqueOrThrow({where:{id:existing.id}}) : await tx.customer.create({data:{fullName,phone,email,source:"VN_WEB"}});
      // Do not overwrite the old CRM profile or use unverified email to claim it.
      return tx.customerAccount.create({data:{customerId:customer.id,phone,email,passwordHash,phoneVerifiedAt:verified?new Date():null},include:{customer:true}});
    }).catch(e=>{if(e?.code==="P2002")throw new BadRequestException("Tài khoản đã tồn tại. Vui lòng đăng nhập.");throw e;});
    return {...await this.issueTokens(account,meta),user:this.publicAccount(account)};
  }
  async resetPassword(body:any) {
    const phone=this.validPhone(body?.phone), password=String(body?.password||"");this.validatePassword(password);
    await this.consumeOtp(phone,"RESET",body?.otp);
    const account=await this.prisma.customerAccount.findUnique({where:{phone}});
    if(!account?.isActive || !account.phoneVerifiedAt) throw new BadRequestException("Tài khoản chưa được xác thực số điện thoại hoặc không khả dụng. Vui lòng liên hệ shop để khôi phục an toàn.");
    await this.replacePassword(account.id,password,true);
    return {success:true};
  }
  private async replacePassword(id:string,password:string,verifyPhone=false,expectedHash?:string) {
    const passwordHash=await bcrypt.hash(password,12);
    await this.prisma.$transaction(async tx=>{
      const changed=await tx.customerAccount.updateMany({where:{id,isActive:true,...(expectedHash?{passwordHash:expectedHash}:{})},data:{passwordHash,sessionVersion:{increment:1},...(verifyPhone?{phoneVerifiedAt:new Date()}:{})}});
      if(!changed.count) throw new UnauthorizedException("Phiên đăng nhập đã thay đổi. Vui lòng đăng nhập lại.");
      await tx.customerSession.updateMany({where:{accountId:id,revokedAt:null},data:{revokedAt:new Date()}});
    });
  }
  async changePassword(accountId:string,body:any) {
    const current=String(body?.currentPassword||""),password=String(body?.password||"");this.validatePassword(password);
    const account=await this.prisma.customerAccount.findUnique({where:{id:accountId}});
    if(!account?.isActive||!account.passwordHash||!await bcrypt.compare(current,account.passwordHash))throw new BadRequestException("Mật khẩu hiện tại không đúng.");
    await this.replacePassword(accountId,password,false,account.passwordHash);return {success:true};
  }
  async verifyPhone(accountId:string,phone:string,code:unknown) {
    const normalized=this.validPhone(phone);await this.consumeOtp(normalized,"VERIFY",code);
    await this.prisma.customerAccount.update({where:{id:accountId},data:{phoneVerifiedAt:new Date()}});return {success:true};
  }

  async login(body: any, meta?: { userAgent?: string; ipAddress?: string }) {
    const identifier = String(body?.identifier || body?.phone || body?.email || "").trim();
    const password = String(body?.password || "");
    if (!identifier || !password) throw new UnauthorizedException("Thiếu thông tin đăng nhập.");
    this.assertSecrets();
    const phone = this.normalizePhone(identifier);
    const email = this.normalizeEmail(identifier);
    const account = await this.prisma.customerAccount.findFirst({
      where: identifier.includes("@") ? { email } : { phone }, include: { customer: true },
    });
    if (!account?.isActive || !account.passwordHash || !(await bcrypt.compare(password, account.passwordHash))) {
      throw new UnauthorizedException("Số điện thoại/email hoặc mật khẩu không đúng.");
    }
    await this.prisma.customerAccount.update({ where: { id: account.id }, data: { lastLoginAt: new Date() } });
    return { ...(await this.issueTokens(account, meta)), user: this.publicAccount(account) };
  }

  async refresh(refreshToken: string) {
    this.assertSecrets();
    if (!refreshToken) throw new UnauthorizedException("Missing refresh token");
    let payload: any;
    try { payload = jwt.verify(refreshToken, this.refreshSecret); } catch { throw new UnauthorizedException("Phiên đăng nhập đã hết hạn."); }
    if (payload?.type !== "customer-refresh" || !payload.sid) throw new UnauthorizedException("Refresh token không hợp lệ.");
    const session = await this.prisma.customerSession.findUnique({ where: { id: String(payload.sid) }, include: { account: { include: { customer: true } } } });
    if (!session || session.revokedAt || session.expiresAt <= new Date() || session.refreshTokenHash !== this.hashToken(refreshToken) || !session.account?.isActive || payload.sub !== session.accountId || Number(payload.sv)!==session.account.sessionVersion || session.sessionVersion!==session.account.sessionVersion) throw new UnauthorizedException("Phiên đăng nhập không hợp lệ.");
    // Fixed 30-day session; reissue access token without rotating refresh on concurrent browser requests.
    const accessToken=jwt.sign({sub:session.accountId,sid:session.id,sv:session.account.sessionVersion,customerId:session.account.customerId,type:"customer"},this.accessSecret,{expiresIn:"15m"});
    return {accessToken,refreshToken,user:this.publicAccount(session.account)};
  }

  async logout(refreshToken?: string) {
    if (!refreshToken) return { success: true };
    let payload: any;
    try { payload = jwt.verify(refreshToken, this.refreshSecret); } catch { return {success:true}; }
    if (payload?.type === "customer-refresh" && payload?.sid) await this.prisma.customerSession.updateMany({ where: { id: String(payload.sid), refreshTokenHash: this.hashToken(refreshToken), revokedAt: null }, data: { revokedAt: new Date() } });
    return { success: true };
  }

  async me(customerId: string) {
    const account = await this.prisma.customerAccount.findUnique({ where: { customerId }, include: { customer: true } });
    if (!account) throw new UnauthorizedException();
    return this.publicAccount(account);
  }

  async createOrder(body: any, customerId?: string | null) {
    const branchId = String(process.env.STOREFRONT_VN_BRANCH_ID || "").trim();
    if (!branchId) throw new BadRequestException("STOREFRONT_VN_BRANCH_ID chưa được cấu hình.");
    const items = Array.isArray(body?.items) ? body.items : [];
    if (!items.length) throw new BadRequestException("Giỏ hàng trống.");

    const ids: string[] = Array.from(
      new Set<string>(
        items
          .map((i: any) => String(i?.variantId || "").trim())
          .filter((id: string) => id.length > 0),
      ),
    );

    const variants = await this.prisma.productVariant.findMany({
      where: {
        id: { in: ids },
        status: VariantStatus.ACTIVE,
        product: { status: ProductStatus.ACTIVE },
      },
      include: {
        product: true,
        inventoryItems: { where: { branchId } },
      },
    });

    type CheckoutVariant = (typeof variants)[number];
    const map = new Map<string, CheckoutVariant>(
      variants.map((v) => [v.id, v]),
    );
    const prepared = items.map((i: any) => {
      const v = map.get(String(i.variantId || ""));
      const qty = Math.max(1, Math.floor(Number(i.qty ?? i.quantity ?? 1)));
      if (!v) throw new BadRequestException("Có sản phẩm không còn bán.");
      const stock = v.inventoryItems.reduce((s, x) => s + Math.max(0, Number(x.availableQty || 0) - Number(x.reservedQty || 0)), 0);
      if (stock < qty) throw new BadRequestException(`${v.product.name} không đủ tồn kho.`);
      const unitPrice = this.money(v.price);
      return { variant: v, qty, unitPrice, lineTotal: unitPrice * qty };
    });

    const customerName = String(body?.customerName || body?.shippingRecipientName || "").trim();
    const phone = this.normalizePhone(body?.customerPhone || body?.shippingPhone);
    if (!customerName || !phone) throw new BadRequestException("Thiếu tên hoặc số điện thoại nhận hàng.");

    const totalAmount = prepared.reduce((s, i) => s + i.lineTotal, 0);
    const shippingFee = Math.max(0, this.money(body?.shippingFee));
    const discountAmount = 0;
    const finalAmount = totalAmount + shippingFee - discountAmount;

    return this.prisma.$transaction(async (tx) => {
      let resolvedCustomerId = customerId || null;
      if (!resolvedCustomerId) {
        const existing = await tx.customer.findFirst({ where: { phone } });
        const customer = existing
          ? await tx.customer.update({ where: { id: existing.id }, data: { fullName: customerName, email: this.normalizeEmail(body?.shippingEmail) || existing.email, source: "VN_WEB" } })
          : await tx.customer.create({ data: { fullName: customerName, phone, email: this.normalizeEmail(body?.shippingEmail) || null, source: "VN_WEB" } });
        resolvedCustomerId = customer.id;
      }

      const order = await tx.order.create({
        data: {
          orderCode: `WEB-${Date.now()}-${randomInt(100, 999)}`,
          salesChannel: SalesChannel.VN_WEB,
          customerId: resolvedCustomerId,
          customerName, customerPhone: phone, branchId, currency: "VND",
          totalAmount: new Prisma.Decimal(totalAmount), discountAmount: new Prisma.Decimal(discountAmount), shippingFee: new Prisma.Decimal(shippingFee), finalAmount: new Prisma.Decimal(finalAmount),
          paymentStatus: PaymentStatus.UNPAID, fulfillmentStatus: FulfillmentStatus.UNFULFILLED, status: OrderStatus.NEW,
          source: customerId ? "WEBSITE_ACCOUNT" : "STOREFRONT_VN",
          shippingRecipientName: customerName,
          shippingPhone: phone,
          shippingEmail: this.normalizeEmail(body?.shippingEmail) || null,
          shippingAddressLine1: String(body?.shippingAddressLine1 || "").trim() || null,
          shippingAddressLine2: String(body?.shippingAddressLine2 || "").trim() || null,
          shippingWard: String(body?.shippingWard || "").trim() || null,
          shippingDistrict: String(body?.shippingDistrict || "").trim() || null,
          shippingProvince: String(body?.shippingProvince || "").trim() || null,
          shippingCountry: "Vietnam",
          shippingGhnDistrictId: Number(body?.shippingGhnDistrictId || 0) || null,
          shippingGhnWardCode: String(body?.shippingGhnWardCode || "").trim() || null,
          note: String(body?.note || "").trim() || null,
          items: { create: prepared.map((i) => ({ variantId: i.variant.id, sku: i.variant.sku, productName: i.variant.product.name, color: i.variant.color, size: i.variant.size, qty: i.qty, unitPrice: new Prisma.Decimal(i.unitPrice), lineTotal: new Prisma.Decimal(i.lineTotal) })) },
        },
        include: { items: true, shipment: true },
      });
      await tx.customer.update({ where: { id: resolvedCustomerId! }, data: { totalOrders: { increment: 1 }, totalSpent: { increment: new Prisma.Decimal(finalAmount) }, lastOrderAt: new Date() } });
      return this.publicOrder(order);
    });
  }

  private async myOrderScope(customerId:string): Promise<Prisma.OrderWhereInput> {
    const account=await this.prisma.customerAccount.findUnique({where:{customerId},include:{customer:true}});
    if(!account?.isActive)throw new UnauthorizedException();
    const samePhone=!!account.phone && this.normalizePhone(account.phone)===this.normalizePhone(account.customer?.phone);
    return account.phoneVerifiedAt && samePhone ? {customerId} : {customerId,source:"WEBSITE_ACCOUNT"};
  }
  async listMyOrders(customerId: string) {
    const rows = await this.prisma.order.findMany({ where: await this.myOrderScope(customerId), orderBy: { createdAt: "desc" }, include: { items: true, shipment: true } });
    return rows.map((x) => this.publicOrder(x));
  }
  async getMyOrder(customerId: string, idOrCode: string) {
    const row = await this.prisma.order.findFirst({ where: { ...await this.myOrderScope(customerId), OR: [{ id: idOrCode }, { orderCode: idOrCode }] }, include: { items: true, shipment: { include: { trackingEvents: { orderBy: { eventTime: "desc" }, take: 30 } } } } });
    if (!row) throw new NotFoundException("Không tìm thấy đơn hàng.");
    return this.publicOrder(row);
  }

  private publicOrder(order: any) {
    const carrier = String(order.shipment?.carrier || "").toUpperCase();
    const trackingCode = String(order.shipment?.trackingCode || "").trim();
    const trackingUrl = carrier.includes("GHN") && trackingCode
      ? `https://donhang.ghn.vn/?order_code=${encodeURIComponent(trackingCode)}`
      : carrier.includes("AHAMOVE") ? String(order.shipment?.ahamoveTrackingUrl || "") : "";
    return {
      id: order.id, orderCode: order.orderCode, createdAt: order.createdAt, status: order.status, currency: order.currency,
      paymentStatus: order.paymentStatus, fulfillmentStatus: order.fulfillmentStatus,
      totalAmount: this.money(order.totalAmount), discountAmount: this.money(order.discountAmount), shippingFee: this.money(order.shippingFee), finalAmount: this.money(order.finalAmount),
      shippingRecipientName: order.shippingRecipientName, shippingPhone: order.shippingPhone,
      shippingAddressLine1: order.shippingAddressLine1, shippingWard: order.shippingWard, shippingDistrict: order.shippingDistrict, shippingProvince: order.shippingProvince,
      items: (order.items || []).map((i: any) => ({ id: i.id, variantId: i.variantId, sku: i.sku, productName: i.productName, color: i.color, size: i.size, qty: i.qty, unitPrice: this.money(i.unitPrice), lineTotal: this.money(i.lineTotal) })),
      shipment: order.shipment ? { carrier: order.shipment.carrier, trackingCode, shippingStatus: order.shipment.shippingStatus, partnerStatus: order.shipment.partnerStatus, trackingUrl, trackingEvents: order.shipment.trackingEvents || [] } : null,
    };
  }
}
