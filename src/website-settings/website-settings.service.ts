import { BadRequestException, Injectable } from "@nestjs/common";
import { PrismaService } from "../prisma/prisma.service";

@Injectable()
export class WebsiteSettingsService {
  constructor(private readonly prisma: PrismaService) {}

  private market(value?: string) {
    return String(value || "VN").trim().toUpperCase() || "VN";
  }

  private nullable(value: unknown) {
    const text = String(value ?? "").trim();
    return text || null;
  }

  private percent(value: unknown) {
    const number = Number(value || 0);
    if (!Number.isFinite(number)) return 0;
    return Math.min(100, Math.max(0, number));
  }

  private async getBase(market?: string) {
    const key = this.market(market);

    return this.prisma.websiteSettings.upsert({
      where: { market: key },
      create: { market: key },
      update: {},
    });
  }

  private paymentKey(market?: string) { return `WEBSITE_PAYMENT_${this.market(market)}`; }

  private async paymentConfig(market?: string) {
    const row = await this.prisma.systemSetting.findUnique({ where: { key: this.paymentKey(market) } });
    const value = (row?.value || {}) as Record<string, unknown>;
    return { codEnabled: value.codEnabled !== false, qrEnabled: value.qrEnabled === true,
      qrAccountId: String(value.qrAccountId || ""), qrPaymentSourceId: String(value.qrPaymentSourceId || "") };
  }

  private async bankAccounts() {
    // POS initializes its own table. Do not create another bank-account table.
    const exists = await this.prisma.$queryRaw<{ present: boolean }[]>`SELECT to_regclass('"PosBankAccount"') IS NOT NULL AS present`;
    if (!exists[0]?.present) return [];
    return this.prisma.$queryRaw<{id:string;label:string;bankCode:string;bankName:string|null;accountNumber:string;accountName:string}[]>`
      SELECT "id", "label", "bankCode", "bankName", "accountNumber", "accountName"
      FROM "PosBankAccount" WHERE "isActive" = TRUE ORDER BY "sortOrder", "slot"`;
  }

  private async transferSources() {
    const rows = await this.prisma.paymentSource.findMany({
      where: { isActive: true, OR: [{ branchId: null }, { branchId: "" }, { branchId: "QO" }] },
      select: { id: true, name: true, code: true, type: true, branchId: true }, orderBy: { sortOrder: "asc" },
    });
    const norm = (v: string) => v.normalize("NFD").replace(/[\u0300-\u036f]/g, "").toUpperCase();
    return rows.filter(row => {
      const type = norm(row.type || "");
      if (/COD|CASH|TIEN MAT/.test(type)) return false;
      return /BANK|TRANSFER|CHUYEN.KHOAN|^CK$/.test(type) ||
        /CHUYEN.KHOAN|(?:^|[^A-Z0-9])CK(?:$|[^A-Z0-9])/.test(norm(`${row.code} ${row.name}`));
    });
  }

  private validAccount(account: {bankCode:string;accountNumber:string;accountName:string} | undefined) {
    return !!account && /^[A-Za-z0-9]+$/.test(account.bankCode) && /^\d{5,30}$/.test(account.accountNumber) && !!account.accountName.trim();
  }

  async getPaymentOptions(market?: string) {
    const config = await this.paymentConfig(market);
    // VietQR is a VND transfer method only. No implicit currency conversion.
    if (!config.qrEnabled || this.market(market) !== "VN") return { ...config, qrEnabled: false, account: null, source: null };
    const [accounts, sources] = await Promise.all([this.bankAccounts(), this.transferSources()]);
    const account = accounts.find(row => row.id === config.qrAccountId);
    const source = sources.find(row => row.id === config.qrPaymentSourceId);
    return { ...config, qrEnabled: this.validAccount(account) && !!source, account: account || null, source: source || null };
  }

  async getAdmin(market?: string) {
    const [row, config, qrAccounts, qrPaymentSources] = await Promise.all([
      this.getBase(market), this.paymentConfig(market), this.bankAccounts(), this.transferSources(),
    ]);
    return { ...row, ...config, qrAccounts, qrPaymentSources };
  }

  // Backward compatibility với website-commerce cũ.
  async get(market?: string) {
    return this.getBase(market);
  }

  async update(market: string | undefined, body: any) {
    const key = this.market(market);

    const config = await this.paymentConfig(key);
    const next = {
      codEnabled: typeof body?.codEnabled === "boolean" ? body.codEnabled : config.codEnabled,
      qrEnabled: typeof body?.qrEnabled === "boolean" ? body.qrEnabled : config.qrEnabled,
      qrAccountId: body?.qrAccountId === undefined ? config.qrAccountId : String(body.qrAccountId || "").trim(),
      qrPaymentSourceId: body?.qrPaymentSourceId === undefined ? config.qrPaymentSourceId : String(body.qrPaymentSourceId || "").trim(),
    };
    if (next.qrEnabled) {
      const [accounts, sources] = await Promise.all([this.bankAccounts(), this.transferSources()]);
      if (key !== "VN" || !this.validAccount(accounts.find(row => row.id === next.qrAccountId)) || !sources.some(row => row.id === next.qrPaymentSourceId)) {
        throw new BadRequestException("Chọn tài khoản QR hợp lệ và nguồn tiền chuyển khoản của QO / toàn hệ thống trước khi bật VietQR.");
      }
    }
    return this.prisma.$transaction(async tx => {
      const row = await tx.websiteSettings.upsert({
      where: { market: key },
      create: {
        market: key,
        cartEnabled: Boolean(body?.cartEnabled),
        checkoutEnabled: Boolean(body?.checkoutEnabled),
        newCustomerDiscountEnabled: Boolean(
          body?.newCustomerDiscountEnabled,
        ),
        newCustomerDiscountPercent: this.percent(
          body?.newCustomerDiscountPercent,
        ),
        messengerEnabled: Boolean(body?.messengerEnabled),
        messengerUrl: this.nullable(body?.messengerUrl),
        zaloEnabled: Boolean(body?.zaloEnabled),
        zaloUrl: this.nullable(body?.zaloUrl),
        defaultBranchId: this.nullable(body?.defaultBranchId),
      },
      update: {
        ...(typeof body?.cartEnabled === "boolean"
          ? { cartEnabled: body.cartEnabled }
          : {}),
        ...(typeof body?.checkoutEnabled === "boolean"
          ? { checkoutEnabled: body.checkoutEnabled }
          : {}),
        ...(typeof body?.newCustomerDiscountEnabled === "boolean"
          ? {
              newCustomerDiscountEnabled:
                body.newCustomerDiscountEnabled,
            }
          : {}),
        ...(body?.newCustomerDiscountPercent !== undefined
          ? {
              newCustomerDiscountPercent: this.percent(
                body.newCustomerDiscountPercent,
              ),
            }
          : {}),
        ...(typeof body?.messengerEnabled === "boolean"
          ? { messengerEnabled: body.messengerEnabled }
          : {}),
        ...(body?.messengerUrl !== undefined
          ? {
              messengerUrl: this.nullable(body.messengerUrl),
            }
          : {}),
        ...(typeof body?.zaloEnabled === "boolean"
          ? { zaloEnabled: body.zaloEnabled }
          : {}),
        ...(body?.zaloUrl !== undefined
          ? { zaloUrl: this.nullable(body.zaloUrl) }
          : {}),
        ...(body?.defaultBranchId !== undefined
          ? {
              defaultBranchId: this.nullable(
                body.defaultBranchId,
              ),
            }
          : {}),
      },
      });
      await tx.systemSetting.upsert({ where: { key: this.paymentKey(key) },
        create: { key: this.paymentKey(key), value: next }, update: { value: next } });
      return { ...row, ...next };
    });
  }

  async publicSettings(market?: string) {
    const [row, payment] = await Promise.all([this.getBase(market), this.getPaymentOptions(market)]);

    return {
      market: row.market,
      cartEnabled: row.cartEnabled,
      checkoutEnabled: row.checkoutEnabled,
      codEnabled: payment.codEnabled,
      qrEnabled: payment.qrEnabled,
      newCustomerDiscountEnabled:
        row.newCustomerDiscountEnabled,
      newCustomerDiscountPercent: Number(
        row.newCustomerDiscountPercent || 0,
      ),
      messengerEnabled: row.messengerEnabled,
      messengerUrl: row.messengerUrl,
      zaloEnabled: row.zaloEnabled,
      zaloUrl: row.zaloUrl,
    };
  }

  // Backward compatibility với controller cũ.
  async getPublic(market?: string) {
    return this.publicSettings(market);
  }
}
