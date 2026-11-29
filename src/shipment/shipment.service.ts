import { BadRequestException, Injectable, Logger, OnModuleDestroy, OnModuleInit } from "@nestjs/common";
import { createHmac, timingSafeEqual } from "crypto";
import { PrismaService } from "../prisma/prisma.service";
import { GhnClient } from "./ghn.client";
import { AhamoveClient } from "./ahamove.client";
import { ViettelPostClient } from "./viettelpost.client";
import { SpxService } from "./spx.service";
import { QuoteShipmentDto } from "./dto/quote-shipment.dto";
import { CreateGhnShipmentDto } from "./dto/create-ghn-shipment.dto";
import { TrackShipmentDto } from "./dto/track-shipment.dto";
import { AuthTotpService } from "../auth-totp/auth-totp.service";
import { CarrierInventoryService } from "./carrier-inventory.service";

const SHIPMENT_PICKUP_LOCATION_SETTINGS_KEY = "SHIPMENT_PICKUP_LOCATION_SETTINGS";

type AhamovePaymentMethod = "BALANCE" | "CASH" | "CASH_BY_RECIPIENT";

type CarrierPickupMappingValue = {
  ghn?: string;
  viettelpost?: string;
  ahamove?: string;
  spx?: string;
};

type PickupLocationSettingsValue = {
  carrierPickupMapping: Record<string, CarrierPickupMappingValue>;
  customAhamovePickups: any[];
  ahamovePaymentMethod: AhamovePaymentMethod;
};

@Injectable()
export class ShipmentService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(ShipmentService.name);
  private readonly trackingCacheMinutes = Number(
    process.env.SHIPMENT_TRACKING_CACHE_MINUTES || 12
  );

  private ghnTrackingSyncTimer: NodeJS.Timeout | null = null;
  private ghnTrackingSyncRunning = false;
  private readonly ghnTrackingSyncCronEnabled = !["0", "false", "off", "no"].includes(
    String(process.env.SHIPMENT_GHN_SYNC_CRON_ENABLED || "true").toLowerCase(),
  );
  private readonly ghnTrackingSyncIntervalMs = Math.max(
    60_000,
    Number(process.env.SHIPMENT_GHN_SYNC_INTERVAL_SECONDS || 300) * 1000,
  );
  private readonly ghnTrackingSyncLimit = Math.min(
    Math.max(Number(process.env.SHIPMENT_GHN_SYNC_LIMIT || 80), 1),
    300,
  );
  private readonly ghnTrackingSyncDays = Math.min(
    Math.max(Number(process.env.SHIPMENT_GHN_SYNC_DAYS || 90), 1),
    365,
  );

  private ahamoveTrackingSyncTimer: NodeJS.Timeout | null = null;
  private ahamoveTrackingSyncRunning = false;
  private readonly ahamoveTrackingSyncCronEnabled = !["0", "false", "off", "no"].includes(
    String(process.env.SHIPMENT_AHAMOVE_SYNC_CRON_ENABLED || "true").toLowerCase(),
  );
  private readonly ahamoveTrackingSyncIntervalMs = Math.max(
    60_000,
    Number(process.env.SHIPMENT_AHAMOVE_SYNC_INTERVAL_SECONDS || 900) * 1000,
  );
  private readonly ahamoveTrackingSyncLimit = Math.min(
    Math.max(Number(process.env.SHIPMENT_AHAMOVE_SYNC_LIMIT || 30), 1),
    100,
  );
  private readonly ahamoveTrackingSyncLookbackHours = Math.min(
    Math.max(Number(process.env.SHIPMENT_AHAMOVE_SYNC_LOOKBACK_HOURS || 48), 1),
    168,
  );
  private readonly ahamoveTrackingDisableNotFound = !["0", "false", "off", "no"].includes(
    String(process.env.SHIPMENT_AHAMOVE_DISABLE_NOT_FOUND || "true").toLowerCase(),
  );

  private viettelPostTrackingSyncTimer: NodeJS.Timeout | null = null;
  private viettelPostTrackingSyncRunning = false;
  private readonly viettelPostTrackingSyncCronEnabled = !["0", "false", "off", "no"].includes(
    String(process.env.SHIPMENT_VIETTELPOST_SYNC_CRON_ENABLED || "false").toLowerCase(),
  );
  private readonly viettelPostTrackingSyncIntervalMs = Math.max(
    60_000,
    Number(process.env.SHIPMENT_VIETTELPOST_SYNC_INTERVAL_SECONDS || 900) * 1000,
  );
  private readonly viettelPostTrackingSyncLimit = Math.min(
    Math.max(Number(process.env.SHIPMENT_VIETTELPOST_SYNC_LIMIT || 30), 1),
    100,
  );

  onModuleInit() {
    this.startGhnTrackingSyncCron();
    this.startAhamoveTrackingSyncCron();
    this.startViettelPostTrackingSyncCron();
  }

  onModuleDestroy() {
    if (this.ghnTrackingSyncTimer) {
      clearInterval(this.ghnTrackingSyncTimer);
      this.ghnTrackingSyncTimer = null;
    }

    if (this.ahamoveTrackingSyncTimer) {
      clearInterval(this.ahamoveTrackingSyncTimer);
      this.ahamoveTrackingSyncTimer = null;
    }

    if (this.viettelPostTrackingSyncTimer) {
      clearInterval(this.viettelPostTrackingSyncTimer);
      this.viettelPostTrackingSyncTimer = null;
    }
  }

  private startGhnTrackingSyncCron() {
    if (!this.ghnTrackingSyncCronEnabled) {
      this.logger.log("[GHN_SYNC_CRON] disabled by SHIPMENT_GHN_SYNC_CRON_ENABLED");
      return;
    }

    if (this.ghnTrackingSyncTimer) return;

    this.logger.log(
      `[GHN_SYNC_CRON] enabled interval=${Math.round(this.ghnTrackingSyncIntervalMs / 1000)}s limit=${this.ghnTrackingSyncLimit} days=${this.ghnTrackingSyncDays}`,
    );

    const firstDelayMs = Math.max(
      20_000,
      Number(process.env.SHIPMENT_GHN_SYNC_FIRST_DELAY_SECONDS || 45) * 1000,
    );

    setTimeout(() => {
      void this.runGhnTrackingSyncCron("startup");
    }, firstDelayMs).unref?.();

    this.ghnTrackingSyncTimer = setInterval(() => {
      void this.runGhnTrackingSyncCron("interval");
    }, this.ghnTrackingSyncIntervalMs);

    this.ghnTrackingSyncTimer.unref?.();
  }

  private async runGhnTrackingSyncCron(trigger: "startup" | "interval" | "manual" = "interval") {
    if (this.ghnTrackingSyncRunning) {
      this.logger.warn(`[GHN_SYNC_CRON] skip ${trigger}: previous run is still running`);
      return { ok: false, skipped: true, reason: "previous_run_still_running" };
    }

    this.ghnTrackingSyncRunning = true;
    const startedAt = Date.now();

    try {
      const result = await this.refreshGhnTrackingBackfill({
        days: this.ghnTrackingSyncDays,
        limit: this.ghnTrackingSyncLimit,
        includeFinal: false,
        dryRun: false,
        onlyDelivered: false,
        source: `cron:${trigger}`,
        preferOldest: true,
      });

      this.logger.log(
        `[GHN_SYNC_CRON] ${trigger} done success=${result.success} correctedOrder=${result.correctedOrderStatus} shipmentChanged=${result.shipmentStatusChanged} skipped=${result.skippedNotDelivered} failed=${result.failedCount} elapsed=${result.elapsedSeconds}s`,
      );

      return result;
    } catch (error) {
      this.logger.error(
        `[GHN_SYNC_CRON] ${trigger} failed after ${Number(((Date.now() - startedAt) / 1000).toFixed(1))}s: ${error instanceof Error ? error.message : String(error)}`,
      );
      return { ok: false, skipped: false, reason: error instanceof Error ? error.message : String(error) };
    } finally {
      this.ghnTrackingSyncRunning = false;
    }
  }

  async runGhnTrackingSyncCronNow() {
    return this.runGhnTrackingSyncCron("manual");
  }

  getGhnTrackingSyncCronStatus() {
    return {
      enabled: this.ghnTrackingSyncCronEnabled,
      running: this.ghnTrackingSyncRunning,
      intervalSeconds: Math.round(this.ghnTrackingSyncIntervalMs / 1000),
      limit: this.ghnTrackingSyncLimit,
      days: this.ghnTrackingSyncDays,
      mode: "sync_all_safe_statuses",
      note: "Cron cập nhật trạng thái vận đơn GHN; không tự huỷ đơn nội bộ và không tự xác nhận shop đã nhận hàng hoàn.",
    };
  }

  private isAhamoveOrderNotFoundError(error: unknown) {
    const text = String(error instanceof Error ? error.message : error || "")
      .toUpperCase();

    return (
      text.includes("ORDER_NOT_FOUND") ||
      text.includes("STATUS=404") ||
      text.includes("STATUS 404") ||
      text.includes("KHÔNG TÌM THẤY MÃ ĐƠN HÀNG") ||
      text.includes("KHONG TIM THAY MA DON HANG")
    );
  }

  private async markAhamoveTrackingNotFound(shipment: any, error: unknown, source: string) {
    const currentMetadata =
      shipment?.metadata && typeof shipment.metadata === "object" && !Array.isArray(shipment.metadata)
        ? shipment.metadata
        : {};

    return this.prisma.shipment.update({
      where: { id: shipment.id },
      data: {
        partnerStatus: "ORDER_NOT_FOUND",
        ahamoveStatus: "ORDER_NOT_FOUND",
        metadata: {
          ...(currentMetadata as any),
          ahamoveSync: {
            disabled: true,
            reason: "ORDER_NOT_FOUND",
            source,
            lastError: String(error instanceof Error ? error.message : error || ""),
            updatedAt: new Date().toISOString(),
          },
        },
        lastSyncedAt: new Date(),
      },
    });
  }

  private startAhamoveTrackingSyncCron() {
    if (!this.ahamoveTrackingSyncCronEnabled) {
      this.logger.log("[AHAMOVE_SYNC_CRON] disabled by SHIPMENT_AHAMOVE_SYNC_CRON_ENABLED");
      return;
    }

    if (this.ahamoveTrackingSyncTimer) return;

    this.logger.log(
      `[AHAMOVE_SYNC_CRON] enabled interval=${Math.round(this.ahamoveTrackingSyncIntervalMs / 1000)}s limit=${this.ahamoveTrackingSyncLimit}`,
    );

    const firstDelayMs = Math.max(
      10_000,
      Number(process.env.SHIPMENT_AHAMOVE_SYNC_FIRST_DELAY_SECONDS || 30) * 1000,
    );

    setTimeout(() => {
      void this.runAhamoveTrackingSyncCron("startup");
    }, firstDelayMs).unref?.();

    this.ahamoveTrackingSyncTimer = setInterval(() => {
      void this.runAhamoveTrackingSyncCron("interval");
    }, this.ahamoveTrackingSyncIntervalMs);

    this.ahamoveTrackingSyncTimer.unref?.();
  }

  private async runAhamoveTrackingSyncCron(trigger: "startup" | "interval" | "manual" = "interval") {
    if (this.ahamoveTrackingSyncRunning) {
      this.logger.warn(`[AHAMOVE_SYNC_CRON] skip ${trigger}: previous run is still running`);
      return { ok: false, skipped: true, reason: "previous_run_still_running" };
    }

    this.ahamoveTrackingSyncRunning = true;
    const startedAt = Date.now();

    try {
      const activeStatuses = ["CREATED", "PICKING", "DELIVERING", "IN_TRANSIT", "PROCESSING"];
      const lookbackFrom = new Date(
        Date.now() - this.ahamoveTrackingSyncLookbackHours * 60 * 60 * 1000,
      );
      const ignoredNotFoundStatuses = ["ORDER_NOT_FOUND", "NOT_FOUND", "TRACKING_NOT_FOUND"];
      const shipments = await this.prisma.shipment.findMany({
        where: {
          carrier: "AHAMOVE",
          trackingCode: { not: "" },
          createdAt: { gte: lookbackFrom },
          NOT: [
            { partnerStatus: { in: ignoredNotFoundStatuses } },
            { ahamoveStatus: { in: ignoredNotFoundStatuses } },
          ],
          OR: [
            { shippingStatus: { in: activeStatuses } },
            { shippingStatus: "" },
          ],
        },
        orderBy: [
          { lastSyncedAt: "asc" },
          { createdAt: "asc" },
        ],
        take: this.ahamoveTrackingSyncLimit,
      });

      let synced = 0;
      let delivered = 0;
      let statusChanged = 0;
      let failed = 0;
      let markedNotFound = 0;

      for (const shipment of shipments) {
        try {
          const beforeStatus = String(shipment.shippingStatus || "").toUpperCase();
          const result = await this.trackAhamoveByShipmentId(shipment.id, `cron:${trigger}`);
          synced += 1;

          const afterStatus = String(result?.shipment?.shippingStatus || "").toUpperCase();
          if (afterStatus && afterStatus !== beforeStatus) statusChanged += 1;
          if (afterStatus === "DELIVERED") delivered += 1;
        } catch (error) {
          if (this.ahamoveTrackingDisableNotFound && this.isAhamoveOrderNotFoundError(error)) {
            markedNotFound += 1;
            await this.markAhamoveTrackingNotFound(shipment, error, `cron:${trigger}`);
            this.logger.warn(
              `[AHAMOVE_SYNC_CRON] shipment=${shipment.id} marked ORDER_NOT_FOUND and will be skipped next runs`,
            );
            continue;
          }

          failed += 1;
          this.logger.warn(
            `[AHAMOVE_SYNC_CRON] shipment=${shipment.id} failed: ${error instanceof Error ? error.message : String(error)}`,
          );
        }
      }

      const elapsedSeconds = Number(((Date.now() - startedAt) / 1000).toFixed(1));
      this.logger.log(
        `[AHAMOVE_SYNC_CRON] ${trigger} done checked=${shipments.length} synced=${synced} changed=${statusChanged} delivered=${delivered} markedNotFound=${markedNotFound} failed=${failed} elapsed=${elapsedSeconds}s`,
      );

      return {
        ok: true,
        trigger,
        checked: shipments.length,
        synced,
        statusChanged,
        delivered,
        markedNotFound,
        failed,
        elapsedSeconds,
      };
    } catch (error) {
      this.logger.error(
        `[AHAMOVE_SYNC_CRON] ${trigger} failed after ${Number(((Date.now() - startedAt) / 1000).toFixed(1))}s: ${error instanceof Error ? error.message : String(error)}`,
      );
      return { ok: false, skipped: false, reason: error instanceof Error ? error.message : String(error) };
    } finally {
      this.ahamoveTrackingSyncRunning = false;
    }
  }

  async runAhamoveTrackingSyncCronNow() {
    return this.runAhamoveTrackingSyncCron("manual");
  }

  getAhamoveTrackingSyncCronStatus() {
    return {
      enabled: this.ahamoveTrackingSyncCronEnabled,
      running: this.ahamoveTrackingSyncRunning,
      intervalSeconds: Math.round(this.ahamoveTrackingSyncIntervalMs / 1000),
      limit: this.ahamoveTrackingSyncLimit,
      lookbackHours: this.ahamoveTrackingSyncLookbackHours,
      disableNotFound: this.ahamoveTrackingDisableNotFound,
      mode: "sync_recent_active_ahamove_shipments",
      note: "Cron chỉ quét vận đơn AhaMove đang active; mặc định 15 phút/lần, không ghi timeline nếu trạng thái không đổi.",
    };
  }

  private startViettelPostTrackingSyncCron() {
    if (!this.viettelPostTrackingSyncCronEnabled) {
      this.logger.log("[VIETTELPOST_SYNC_CRON] disabled by SHIPMENT_VIETTELPOST_SYNC_CRON_ENABLED");
      return;
    }

    if (this.viettelPostTrackingSyncTimer) return;

    this.logger.log(
      `[VIETTELPOST_SYNC_CRON] enabled interval=${Math.round(this.viettelPostTrackingSyncIntervalMs / 1000)}s limit=${this.viettelPostTrackingSyncLimit}`,
    );

    const firstDelayMs = Math.max(
      10_000,
      Number(process.env.SHIPMENT_VIETTELPOST_SYNC_FIRST_DELAY_SECONDS || 45) * 1000,
    );

    setTimeout(() => {
      void this.runViettelPostTrackingSyncCron("startup");
    }, firstDelayMs).unref?.();

    this.viettelPostTrackingSyncTimer = setInterval(() => {
      void this.runViettelPostTrackingSyncCron("interval");
    }, this.viettelPostTrackingSyncIntervalMs);

    this.viettelPostTrackingSyncTimer.unref?.();
  }

  private async runViettelPostTrackingSyncCron(trigger: "startup" | "interval" | "manual" = "interval") {
    if (this.viettelPostTrackingSyncRunning) {
      this.logger.warn(`[VIETTELPOST_SYNC_CRON] skip ${trigger}: previous run is still running`);
      return { ok: false, skipped: true, reason: "previous_run_still_running" };
    }

    this.viettelPostTrackingSyncRunning = true;
    const startedAt = Date.now();

    try {
      const activeStatuses = ["CREATED", "PICKING", "DELIVERING", "IN_TRANSIT", "PROCESSING", "SHIPPED"];
      const shipments = await this.prisma.shipment.findMany({
        where: {
          carrier: "VIETTELPOST",
          trackingCode: { not: "" },
          OR: [
            { shippingStatus: { in: activeStatuses } },
            { shippingStatus: "" },
          ],
        },
        orderBy: [
          { lastSyncedAt: "asc" },
          { createdAt: "asc" },
        ],
        take: this.viettelPostTrackingSyncLimit,
      });

      let synced = 0;
      let delivered = 0;
      let statusChanged = 0;
      let failed = 0;

      for (const shipment of shipments) {
        try {
          const beforeStatus = String(shipment.shippingStatus || "").toUpperCase();
          const result = await this.trackViettelPostByShipmentId(shipment.id, `cron:${trigger}`);
          synced += 1;

          const afterStatus = String(result?.shipment?.shippingStatus || "").toUpperCase();
          if (afterStatus && afterStatus !== beforeStatus) statusChanged += 1;
          if (afterStatus === "DELIVERED") delivered += 1;
        } catch (error) {
          failed += 1;
          this.logger.warn(
            `[VIETTELPOST_SYNC_CRON] shipment=${shipment.id} failed: ${error instanceof Error ? error.message : String(error)}`,
          );
        }
      }

      const elapsedSeconds = Number(((Date.now() - startedAt) / 1000).toFixed(1));
      this.logger.log(
        `[VIETTELPOST_SYNC_CRON] ${trigger} done checked=${shipments.length} synced=${synced} changed=${statusChanged} delivered=${delivered} failed=${failed} elapsed=${elapsedSeconds}s`,
      );

      return {
        ok: true,
        trigger,
        checked: shipments.length,
        synced,
        statusChanged,
        delivered,
        failed,
        elapsedSeconds,
      };
    } catch (error) {
      this.logger.error(
        `[VIETTELPOST_SYNC_CRON] ${trigger} failed after ${Number(((Date.now() - startedAt) / 1000).toFixed(1))}s: ${error instanceof Error ? error.message : String(error)}`,
      );
      return { ok: false, skipped: false, reason: error instanceof Error ? error.message : String(error) };
    } finally {
      this.viettelPostTrackingSyncRunning = false;
    }
  }

  async runViettelPostTrackingSyncCronNow() {
    return this.runViettelPostTrackingSyncCron("manual");
  }

  getViettelPostTrackingSyncCronStatus() {
    return {
      enabled: this.viettelPostTrackingSyncCronEnabled,
      running: this.viettelPostTrackingSyncRunning,
      intervalSeconds: Math.round(this.viettelPostTrackingSyncIntervalMs / 1000),
      limit: this.viettelPostTrackingSyncLimit,
      mode: "sync_active_viettelpost_shipments",
      note: "Cron chỉ quét vận đơn ViettelPost đang active; mặc định 15 phút/lần, không ghi timeline nếu trạng thái không đổi.",
    };
  }

  constructor(
    private readonly prisma: PrismaService,
    private readonly ghnClient: GhnClient,
    private readonly ahamoveClient: AhamoveClient,
    private readonly viettelPostClient: ViettelPostClient,
    private readonly spxService: SpxService,
    private readonly authTotpService: AuthTotpService,
    private readonly carrierInventoryService: CarrierInventoryService
  ) { }

  private readonly fromDistrictId = Number(process.env.GHN_FROM_DISTRICT_ID || 0);
  private readonly fromWardCode = process.env.GHN_FROM_WARD_CODE || "";
  private readonly returnPhone = process.env.GHN_RETURN_PHONE || "";
  private readonly returnAddress = process.env.GHN_RETURN_ADDRESS || "";
  private readonly returnName = process.env.GHN_RETURN_NAME || "The 1970";

  private normalizeCarrierStatusText(input?: string | null) {
    return String(input || "")
      .trim()
      .toLowerCase()
      .normalize("NFD")
      .replace(/[\u0300-\u036f]/g, "")
      .replace(/đ/g, "d")
      .replace(/Đ/g, "D")
      .replace(/[_-]+/g, " ")
      .replace(/\s+/g, " ")
      .trim();
  }

  private mapShippingStatus(input?: string | null) {
    const value = this.normalizeCarrierStatusText(input);
    if (!value) return "NOT_CREATED";

    // GHN return codes MUST precede generic fail, cancel, transit and delivery.
    // Preserve each return stage to allow daily operational filters.
    if (/\breturn fail\b|\breturn failed\b|hoan (hang )?that bai|hoan khong thanh cong/.test(value)) return "RETURN_FAILED";
    if (/\breturned\b|return completed|return success|da hoan (hang)?|hoan (hang )?thanh cong|hoan tat chuyen hoan/.test(value)) return "RETURNED";
    if (/waiting to return|waiting return|waiting_to_return|cho (chuyen )?hoan|cho tra hang/.test(value)) return "WAITING_TO_RETURN";
    if (/return transporting|return_transporting|dang trung chuyen hoan|van chuyen hoan|trung chuyen hang hoan/.test(value)) return "RETURN_TRANSPORTING";
    if (/return sorting|return_sorting|phan loai hang hoan|phan loai hoan/.test(value)) return "RETURN_SORTING";
    if (/\breturning\b|dang hoan|dang chuyen hoan|hoan ve|\breturn\b|tra hang|chuyen hoan|hoan hang/.test(value)) return "RETURNING";

    if (/delivery fail|delivery failed|delivery_fail|giao (hang )?(that bai|khong thanh cong)|khong lien lac|khong nghe may|tu choi nhan|doi y khong mua/.test(value)) return "DELIVERY_FAILED";
    if (/lost|damage|exception|that bai|\bfail\b|\bfailed\b/.test(value)) return "FAILED";
    if (/giao hang thanh cong|phat thanh cong|da giao hang|da giao|\bdelivered\b|delivery success|\bcompleted\b|\bsuccess\b/.test(value)) return "DELIVERED";
    if (/\bcancel\b|\bcancelled\b|huy van don|da huy don|^huy$/.test(value)) return "CANCELLED";
    if (/ready to deliver|waiting to deliver|dang giao|dang phat|\bdelivering\b|\bdelivery\b|in process/.test(value)) return "DELIVERING";
    if (/lay hang|\bpicking\b|\bpicked\b|\baccepted\b/.test(value)) return "PICKING";
    if (/trung chuyen|phan loai|transporting|\btransport\b|\btransit\b|sorting|storing/.test(value)) return "IN_TRANSIT";
    if (/tao don|cho lay|san sang|\bcreate\b|\bcreated\b|\bready\b|\bpending\b/.test(value)) return "CREATED";
    return value.toUpperCase().replace(/\s+/g, "_");
  }

  private normalizeGhnRequiredNote(input?: string | null) {
    const value = String(input || "")
      .trim()
      .toUpperCase()
      .replace(/[\s_\-]/g, "");

    if (value === "CHOXEMHANGKHONGTHU" || value === "CHOXEMHANGKHONGCHOTHU") {
      return "CHOXEMHANGKHONGTHU";
    }

    if (value === "CHOXEMHANG" || value === "CHOXEMHANGCHOTHU" || value === "CHOTHUHANG") {
      return "CHOTHUHANG";
    }

    return "KHONGCHOXEMHANG";
  }

  private normalizeAhamoveSpecialRequests(input: any) {
    const source = input?.ahamoveSpecialRequests || input?.specialRequests || {};
    const rawList = Array.isArray(input?.requests) ? input.requests : [];
    const rawIds = new Set<string>(
      rawList
        .map((item: any) => String(item?._id || item?.id || item || "").toUpperCase())
        .filter(Boolean),
    );

    const hasRaw = (key: string) =>
      Array.from(rawIds).some((id) => id === key || id.endsWith(`-${key}`));

    return {
      returnToPickup: Boolean(
        source?.returnToPickup || source?.roundTrip || source?.round_trip || hasRaw("ROUND-TRIP"),
      ),
      thermalBag: Boolean(source?.thermalBag || source?.thermal_bag),
      insurance: Boolean(source?.insurance || source?.insured || hasRaw("INSURANCE")),
      bulky: Boolean(source?.bulky || source?.isBulky || hasRaw("BULKY")),
      fragile: Boolean(source?.fragile || source?.isFragile || hasRaw("FRAGILE")),
    };
  }

  private getAhamoveRequestId(serviceId: string, groupId: string) {
    const normalizedServiceId = String(serviceId || "").trim().toUpperCase();
    const normalizedGroupId = String(groupId || "").trim().toUpperCase();
    if (!normalizedServiceId || !normalizedGroupId) return "";

    // AhaMove docs: request _id = service_id + group request, e.g. HAN-BIKE-FRAGILE.
    // Với service SAAS/VNM-PARTNER, API có thể dùng trực tiếp group id riêng.
    if (normalizedServiceId.startsWith("VNM-PARTNER-")) {
      return normalizedGroupId.startsWith("VNM-PARTNER-")
        ? normalizedGroupId
        : `${normalizedServiceId}-${normalizedGroupId}`;
    }

    return `${normalizedServiceId}-${normalizedGroupId}`;
  }

  private buildAhamoveRequestPayloads(serviceId: string, input: any) {
    const selected = this.normalizeAhamoveSpecialRequests(input);
    const requests: any[] = [];

    if (selected.returnToPickup) {
      requests.push({ _id: this.getAhamoveRequestId(serviceId, "ROUND-TRIP") });
    }

    if (selected.insurance) {
      requests.push({ _id: this.getAhamoveRequestId(serviceId, "INSURANCE") });
    }

    if (selected.bulky) {
      requests.push({
        _id: this.getAhamoveRequestId(serviceId, "BULKY"),
        tier_code: String(input?.bulkyTierCode || input?.tier_code || "TIER_2"),
      });
    }

    if (selected.fragile) {
      requests.push({ _id: this.getAhamoveRequestId(serviceId, "FRAGILE") });
    }

    // Giữ lại request hợp lệ do frontend/cấu hình truyền thẳng, tránh mất các option AhaMove mới.
    if (Array.isArray(input?.requests)) {
      for (const item of input.requests) {
        const requestId = String(item?._id || item?.id || item || "").trim();
        if (!requestId) continue;
        if (requests.some((row) => String(row._id) === requestId)) continue;
        requests.push(typeof item === "object" ? { ...item, _id: requestId } : { _id: requestId });
      }
    }

    return requests.filter((item) => item._id);
  }

  private buildAhamoveRemarks(baseRemark: any, input: any) {
    const selected = this.normalizeAhamoveSpecialRequests(input);
    const parts = [String(baseRemark || "").trim()];

    // AhaMove public docs chưa có request code riêng cho túi giữ nhiệt; remarks là field hợp lệ của API.
    if (selected.thermalBag) parts.push("Yêu cầu túi giữ nhiệt nếu dịch vụ hỗ trợ");

    return parts.filter(Boolean).join(" | ");
  }

  private normalizeTimelineStatus(status?: string | null) {
    const s = String(status || "").toUpperCase();

    if (!s) return "UNKNOWN";
    const normalized = this.mapShippingStatus(status);
    if (normalized !== "NOT_CREATED") return normalized;

    return s;
  }

  private timelineTitle(status?: string | null, carrier?: string | null) {
    const s = this.normalizeTimelineStatus(status);
    const c = String(carrier || "").toUpperCase();

    if (s === "DELIVERED") return "Giao hàng thành công";
    if (s === "DELIVERING") return "Đang giao hàng";
    if (s === "PICKING") return c.includes("AHAMOVE") ? "Tài xế đã nhận / đang lấy hàng" : "Đang lấy hàng";
    if (s === "CREATED") return c.includes("AHAMOVE") ? "Đã tạo đơn / đang tìm tài xế" : "Đã tạo vận đơn";
    if (s === "CANCELLED") return "Đã huỷ vận đơn";
    if (s === "FAILED") return "Giao hàng thất bại";
    if (s === "WAITING_TO_RETURN") return "Chờ xử lý chuyển hoàn";
    if (s === "RETURN_TRANSPORTING") return "Đang trung chuyển hoàn";
    if (s === "RETURN_SORTING") return "Đang phân loại hàng hoàn";
    if (s === "RETURNING") return "Đang hoàn về shop";
    if (s === "RETURN_FAILED") return "Hoàn hàng thất bại";
    if (s === "RETURNED") return "GHN đã hoàn về shop";
    if (s === "DELIVERY_FAILED") return "Giao khách thất bại";
    if (s === "IN_TRANSIT") return "Đang trung chuyển";

    return status || "Cập nhật vận chuyển";
  }

  private extractAhamoveDriver(raw: any) {
    const data = raw?.data || raw?.order || raw || {};
    const supplier = data?.supplier || data?.driver || data?.shared_link_data?.supplier || {};

    return {
      driverName:
        supplier?.name ||
        supplier?.display_name ||
        data?.driver_name ||
        data?.driverName ||
        null,
      driverPhone:
        supplier?.mobile ||
        supplier?.phone ||
        data?.driver_phone ||
        data?.driverPhone ||
        null,
      driverPlate:
        supplier?.vehicle_plate ||
        supplier?.plate ||
        data?.vehicle_plate ||
        data?.driver_plate ||
        null,
      eta:
        data?.eta ||
        data?.duration ||
        data?.estimated_time ||
        null,
      locationText:
        data?.location?.address ||
        data?.supplier?.location?.address ||
        data?.path?.[1]?.address ||
        null,
    };
  }

  private async appendShipmentTimelineEvent(client: any, input: {
    shipmentId: string;
    orderId?: string | null;
    carrier?: string | null;
    trackingCode?: string | null;
    status: string;
    partnerStatus?: string | null;
    title?: string;
    description?: string | null;
    raw?: any;
    source?: string;
    driverName?: string | null;
    driverPhone?: string | null;
    driverPlate?: string | null;
    eta?: string | null;
    locationText?: string | null;
    eventTime?: string | Date | null;
  }) {
    const status = this.normalizeTimelineStatus(input.status);
    const eventTime = input.eventTime ? new Date(input.eventTime) : new Date();
    const safeEventTime = Number.isNaN(eventTime.getTime()) ? new Date() : eventTime;

    const existing = await (client as any).shipmentTimelineEvent.findFirst({
      where: {
        shipmentId: input.shipmentId,
        status,
        partnerStatus: input.partnerStatus || null,
        eventTime: safeEventTime,
      },
    });

    if (existing) return existing;

    const latest = await (client as any).shipmentTimelineEvent.findFirst({
      where: { shipmentId: input.shipmentId },
      orderBy: { eventTime: "desc" },
    });

    const sameStatus = latest?.status === status;
    const samePartnerStatus =
      String(latest?.partnerStatus || "") === String(input.partnerStatus || "");
    const isSyntheticNow = !input.eventTime;

    if (isSyntheticNow && sameStatus && samePartnerStatus) {
      return latest;
    }

    return (client as any).shipmentTimelineEvent.create({
      data: {
        shipmentId: input.shipmentId,
        orderId: input.orderId || null,
        carrier: input.carrier || null,
        trackingCode: input.trackingCode || null,
        status,
        partnerStatus: input.partnerStatus || null,
        title: input.title || this.timelineTitle(status, input.carrier),
        description: input.description || null,
        raw: input.raw || undefined,
        source: input.source || "system",
        driverName: input.driverName || null,
        driverPhone: input.driverPhone || null,
        driverPlate: input.driverPlate || null,
        eta: input.eta ? String(input.eta) : null,
        locationText: input.locationText || null,
        eventTime: safeEventTime,
      },
    });
  }

  private mapStatusLabel(status: string) {
    const s = this.mapShippingStatus(status);

    if (s === "DELIVERED") return "Giao hàng thành công";
    if (s === "DELIVERING") return "Đang giao hàng";
    if (s === "IN_TRANSIT") return "Đang trung chuyển";
    if (s === "PICKING") return "Đang lấy hàng";
    if (s === "CREATED") return "Chờ lấy hàng";
    if (s === "CANCELLED") return "Đã hủy đơn";
    if (s === "RETURNING") return "Đang hoàn hàng";
    if (s === "FAILED") return "Giao thất bại";

    return "Cập nhật vận đơn";
  }

  private pickFirstText(row: any, keys: string[]) {
    for (const key of keys) {
      const value = row?.[key];
      if (value !== undefined && value !== null && String(value).trim()) {
        return String(value).trim();
      }
    }
    return "";
  }


  private normalizeGhnStatusKey(input?: string | null) {
    return String(input || "")
      .trim()
      .toLowerCase()
      .normalize("NFD")
      .replace(/[\u0300-\u036f]/g, "")
      .replace(/đ/g, "d")
      .replace(/Đ/g, "D")
      .replace(/[\s\-]+/g, "_")
      .replace(/[^a-z0-9_]+/g, "")
      .replace(/_+/g, "_")
      .replace(/^_|_$/g, "");
  }

  private ghnStatusLabel(input?: string | null) {
    const key = this.normalizeGhnStatusKey(input);
    const labels: Record<string, string> = {
      ready_to_pick: "Sẵn sàng lấy hàng",
      picking: "Đang lấy hàng",
      money_collect_picking: "Đang lấy hàng COD",
      picked: "Lấy hàng thành công",
      storing: "Nhập hàng vào kho/bưu cục",
      storing_order: "Nhập hàng vào kho/bưu cục",
      sorting: "Đang phân loại hàng",
      transporting: "Đang trung chuyển hàng",
      transport: "Đang trung chuyển hàng",
      transporting_return: "Đang trung chuyển hàng hoàn",
      transport_return: "Đang trung chuyển hàng hoàn",
      return_transporting: "Đang trung chuyển hàng hoàn",
      return_transport: "Đang trung chuyển hàng hoàn",
      chuyen_hoan: "Chuyển hoàn",
      cho_hoan: "Chờ hoàn hàng",
      dang_hoan_hang: "Đang hoàn hàng",
      dang_trung_chuyen_hang_hoan: "Đang trung chuyển hàng hoàn",
      ready_to_deliver: "Sẵn sàng giao hàng",
      waiting_to_deliver: "Sẵn sàng giao hàng",
      delivering: "Đang giao hàng",
      money_collect_delivering: "Đang giao hàng COD",
      delivered: "Giao hàng thành công",
      delivery_success: "Giao hàng thành công",
      completed: "Giao hàng thành công",
      delivery_fail: "Giao thất bại",
      deliver_fail: "Giao thất bại",
      waiting_to_return: "Chờ xử lý chuyển hoàn",
      return: "Đang hoàn hàng",
      returning: "Đang hoàn hàng",
      returned: "Đã hoàn hàng",
      cancel: "Đã huỷ vận đơn",
      cancelled: "Đã huỷ vận đơn",
      lost: "Thất lạc hàng",
      damage: "Hàng hư hỏng",
    };

    if (labels[key]) return labels[key];

    const text = this.normalizeCarrierStatusText(input);
    if (
      text.includes("that bai") ||
      text.includes("fail") ||
      text.includes("khong lien lac duoc") ||
      text.includes("khong nghe may") ||
      text.includes("chan so") ||
      text.includes("tu choi nhan") ||
      text.includes("doi y khong mua")
    ) return "Giao thất bại";
    if (
      text.includes("chuyen hoan") ||
      text.includes("cho hoan") ||
      text.includes("dang hoan") ||
      text.includes("hoan hang") ||
      text.includes("hang hoan") ||
      text.includes("return")
    ) return text.includes("trung chuyen") ? "Đang trung chuyển hàng hoàn" : "Đang hoàn hàng";
    if (text.includes("giao hang thanh cong") || text.includes("delivered") || text.includes("success")) return "Giao hàng thành công";
    if (text.includes("dang giao") || text.includes("delivering")) return "Đang giao hàng";
    if (text.includes("trung chuyen") || text.includes("transport")) return "Đang trung chuyển hàng";
    if (text.includes("phan loai") || text.includes("sort")) return "Đang phân loại hàng";
    if (text.includes("nhap") || text.includes("luu") || text.includes("storing")) return "Nhập hàng vào kho/bưu cục";
    if (text.includes("lay hang") || text.includes("pick")) return "Đang lấy hàng";
    if (text.includes("huy") || text.includes("cancel")) return "Đã huỷ vận đơn";

    return String(input || "Cập nhật vận đơn").trim();
  }

  private collectGhnTimelineCandidates(raw: any) {
    const candidates = [
      raw?.log,
      raw?.logs,
      raw?.tracking_logs,
      raw?.trackingLogs,
      raw?.timeline,
      raw?.histories,
      raw?.history,
      raw?.status_logs,
      raw?.sorting_logs,
      raw?.order_logs,
      raw?.data?.log,
      raw?.data?.logs,
      raw?.data?.tracking_logs,
      raw?.data?.trackingLogs,
      raw?.data?.timeline,
      raw?.data?.histories,
      raw?.data?.history,
      raw?.data?.status_logs,
      raw?.data?.sorting_logs,
      raw?.data?.order_logs,
      raw?.publicTracking?.timelines,
      raw?.publicTracking?.raw?.timelines,
      raw?.publicTracking?.raw?.log,
      raw?.publicTracking?.raw?.logs,
      raw?.publicTracking?.raw?.timeline,
      raw?.publicTracking?.raw?.history,
    ];

    const rows: any[] = [];
    for (const item of candidates) {
      if (Array.isArray(item)) rows.push(...item);
    }

    // Public GHN fallback may return nested Next/Nuxt data. Walk it softly.
    const walk = (node: any, depth = 0) => {
      if (!node || depth > 7) return;
      if (Array.isArray(node)) {
        const looksLikeTimeline = node.some((row) => {
          if (!row || typeof row !== "object") return false;
          const keys = Object.keys(row).map((key) => key.toLowerCase());
          const hasStatus = keys.some((key) =>
            ["status", "status_name", "action", "action_name", "current_status"].includes(key)
          );
          const hasTimeOrDetail = keys.some((key) =>
            ["time", "updated_date", "created_date", "updated_at", "created_at", "action_at", "event_time", "description", "detail", "message", "location", "hub_name", "warehouse", "area"].includes(key)
          );
          return hasStatus && hasTimeOrDetail;
        });
        if (looksLikeTimeline) rows.push(...node);
        node.slice(0, 80).forEach((child) => walk(child, depth + 1));
        return;
      }
      if (typeof node === "object") {
        for (const value of Object.values(node)) walk(value, depth + 1);
      }
    };

    walk(raw?.publicTracking?.raw?.jsonObjects);

    const seen = new Set<string>();
    return rows.filter((row) => {
      if (!row || typeof row !== "object") return false;
      const key = JSON.stringify({
        status: row.status || row.status_name || row.action || row.action_name || row.current_status || "",
        time: row.updated_date || row.created_date || row.updated_at || row.created_at || row.action_at || row.event_time || row.time || "",
        detail: row.description || row.detail || row.message || row.reason || row.content || "",
        location: row.location || row.location_text || row.hub_name || row.warehouse || row.area || row.address || "",
      });
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    });
  }

  private pickGhnLocation(item: any, shipment?: any) {
    const location = this.pickFirstText(item, [
      "location",
      "location_text",
      "locationText",
      "hub_name",
      "hubName",
      "hub",
      "warehouse",
      "warehouse_name",
      "warehouseName",
      "current_warehouse",
      "currentWarehouse",
      "current_location",
      "currentLocation",
      "area",
      "station_name",
      "stationName",
      "post_office",
      "postOffice",
      "from_location",
      "to_location",
      "address",
    ]);

    if (location) return location;

    const statusKey = this.normalizeGhnStatusKey(
      this.pickFirstText(item, ["status", "status_name", "action", "action_name", "current_status"])
    );

    if (["delivered", "delivery_success", "delivering", "money_collect_delivering"].includes(statusKey)) {
      return String(shipment?.toAddress || shipment?.order?.shippingAddressLine1 || "").trim();
    }

    return "";
  }

  private buildGhnTimelineDescription(input: {
    rawStatus?: string | null;
    title?: string | null;
    explicitDescription?: string | null;
    location?: string | null;
    shipment?: any;
    item?: any;
  }) {
    const key = this.normalizeGhnStatusKey(input.rawStatus || input.title || "");
    const explicit = String(input.explicitDescription || "").trim();
    const location = String(input.location || "").replace(/\s+/g, " ").trim();

    const code = this.pickFirstText(input.item, [
      "order_code",
      "client_order_code",
      "tracking_code",
      "trackingCode",
      "orderCode",
    ]);
    const partialText = /_PR|partial|giao\s*1\s*phan|giao\s*mot\s*phan/i.test(
      [code, input.item?.description, input.item?.reason, input.item?.note, input.item?.message]
        .filter(Boolean)
        .join(" ")
    )
      ? `${code || "Đơn"} - Đơn giao 1 phần`
      : "";

    const normalizedExplicit = this.normalizeGhnStatusKey(explicit);
    const looksRawOnly = explicit && (normalizedExplicit === key || normalizedExplicit === this.normalizeGhnStatusKey(input.rawStatus));
    if (explicit && !looksRawOnly && !/^(delivered|delivering|storing|transporting|picking|picked|sorting|money_collect)/i.test(explicit)) {
      return [explicit, partialText].filter(Boolean).join("\n");
    }

    let detail = "";
    if (["delivered", "delivery_success", "completed"].includes(key)) {
      detail = `Đơn hàng được giao thành công${location ? ` tại ${location}` : ""}.`;
    } else if (["delivering", "money_collect_delivering"].includes(key)) {
      detail = `Đơn hàng đang giao${location ? ` đến ${location}` : ""}.`;
    } else if (["ready_to_deliver", "waiting_to_deliver"].includes(key)) {
      detail = `Đơn hàng sẵn sàng được giao${location ? ` tại ${location}` : ""}.`;
    } else if (["storing", "storing_order"].includes(key)) {
      detail = `Đơn hàng lưu tại ${location || "bưu cục/kho"}.`;
    } else if (key === "sorting") {
      detail = `Đơn hàng đang phân loại${location ? ` tại ${location}` : ""}.`;
    } else if (["transporting_return", "transport_return", "return_transporting", "return_transport", "chuyen_hoan", "dang_trung_chuyen_hang_hoan"].includes(key)) {
      detail = `Đơn hàng đang trung chuyển hàng hoàn${location ? ` tại ${location}` : ""}.`;
    } else if (["transporting", "transport"].includes(key)) {
      const text = this.normalizeCarrierStatusText([input.rawStatus, input.title, explicit, location].filter(Boolean).join(" | "));
      detail = text.includes("hoan") || text.includes("return")
        ? `Đơn hàng đang trung chuyển hàng hoàn${location ? ` tại ${location}` : ""}.`
        : `Đơn hàng đang trung chuyển${location ? ` đến ${location}` : ""}.`;
    } else if (key === "picked") {
      detail = `Đơn hàng lấy thành công${location ? ` tại ${location}` : ""}.`;
    } else if (["picking", "money_collect_picking"].includes(key)) {
      detail = `Nhân viên đang lấy hàng${location ? ` tại ${location}` : ""}.`;
    } else if (key === "ready_to_pick") {
      detail = `Đơn hàng chờ lấy${location ? ` tại ${location}` : ""}.`;
    } else if (["delivery_fail", "deliver_fail"].includes(key)) {
      detail = `Đơn hàng giao thất bại${location ? ` tại ${location}` : ""}.`;
    } else if (["waiting_to_return", "cho_hoan"].includes(key)) {
      detail = "Đơn hàng đang chờ người gửi xác nhận giao lại hoặc quyết định chuyển hoàn.";
    } else if (["return", "returning", "dang_hoan_hang"].includes(key)) {
      detail = `Đơn hàng đang hoàn${location ? ` tại ${location}` : ""}.`;
    } else if (key === "returned") {
      detail = `Đơn hàng đã hoàn${location ? ` về ${location}` : ""}.`;
    } else if (["cancel", "cancelled"].includes(key)) {
      detail = "Vận đơn đã huỷ.";
    } else {
      detail = `${this.ghnStatusLabel(input.rawStatus || input.title)}${location ? ` tại ${location}` : ""}.`;
    }

    return [detail, partialText].filter(Boolean).join("\n");
  }

  private normalizeGhnTimelineEvent(item: any, index: number, shipment?: any) {
    const rawStatus = this.pickFirstText(item, [
      "status",
      "current_status",
      "log_status",
      "order_status",
      "action",
      "action_name",
      "status_name",
    ]);

    const explicitDescription = this.pickFirstText(item, [
      "description",
      "desc",
      "detail",
      "message",
      "reason",
      "note",
      "content",
    ]);

    const location = this.pickGhnLocation(item, shipment);

    const eventCode = this.pickFirstText(item, [
      "code",
      "status_code",
      "action_code",
      "event_code",
      "log_code",
    ]);

    const time = this.pickFirstText(item, [
      "updated_date",
      "action_at",
      "created_date",
      "event_time",
      "time",
      "created_at",
      "updated_at",
      "update_time",
    ]);

    const rawTitle =
      this.pickFirstText(item, ["status_name", "action_name", "title", "name"]) ||
      rawStatus ||
      explicitDescription;

    const title = this.ghnStatusLabel(rawTitle || rawStatus);
    const description = this.buildGhnTimelineDescription({
      rawStatus,
      title: rawTitle,
      explicitDescription,
      location,
      shipment,
      item,
    });

    // Only a carrier status/code can determine state. Descriptions may mention
    // old delivery/return attempts and must never override the event status.
    const mappedStatus = this.mapShippingStatus(rawStatus || rawTitle || "");

    return {
      id: `${index}-${eventCode || rawStatus || "log"}-${time || "time"}`,
      status: mappedStatus === "NOT_CREATED" ? rawStatus : mappedStatus,
      rawStatus,
      eventCode,
      title,
      description,
      location,
      locationText: location,
      time,
      eventTime: time,
      raw: {
        ...(item || {}),
        rawStatus,
        eventCode,
        description,
        location,
        title,
      },
    };
  }

  private normalizeTimeline(raw: any, shipment?: any) {
    const logs = this.collectGhnTimelineCandidates(raw);

    const sorted = [...logs].sort((a, b) => {
      const ta = new Date(
        this.pickFirstText(a, [
          "updated_date",
          "action_at",
          "created_date",
          "event_time",
          "time",
          "created_at",
          "updated_at",
          "update_time",
        ]) || 0
      ).getTime();
      const tb = new Date(
        this.pickFirstText(b, [
          "updated_date",
          "action_at",
          "created_date",
          "event_time",
          "time",
          "created_at",
          "updated_at",
          "update_time",
        ]) || 0
      ).getTime();
      return tb - ta;
    });

    return sorted.map((item: any, index: number) =>
      this.normalizeGhnTimelineEvent(item, index, shipment)
    );
  }

  private normalizeTracking(raw: any, shipment: any) {
    const timeline = this.normalizeTimeline(raw, shipment);

    // GHN detail's current machine-readable status is authoritative. Never
    // concatenate several fields or scan a timeline description to determine
    // the current status: those fields can contain previous return attempts.
    const currentCode = this.pickFirstText(raw, [
      "status", "current_status", "order_status", "status_code", "status_name",
    ]) || this.pickFirstText(raw?.data, [
      "status", "current_status", "order_status", "status_code", "status_name",
    ]);
    const currentStatus = currentCode ? this.mapShippingStatus(currentCode) : "NOT_CREATED";

    // Timeline is a fallback ONLY if detail contains no current status.
    // Use event status, never description/title assembled from free-form text.
    const mostRecentEvent = timeline.find((event: any) =>
      event?.rawStatus && Number.isFinite(Date.parse(String(event.time || event.eventTime || "")))
    );
    const timelineStatus = mostRecentEvent
      ? this.mapShippingStatus(String(mostRecentEvent.rawStatus))
      : "NOT_CREATED";
    const storedStatus = this.mapShippingStatus(shipment?.shippingStatus || "");
    const shippingStatus = currentStatus !== "NOT_CREATED"
      ? currentStatus
      : timelineStatus !== "NOT_CREATED"
        ? timelineStatus
        : storedStatus;

    // Keep the raw GHN status for audit and for future status changes.
    const partnerStatus = currentCode ||
      mostRecentEvent?.rawStatus ||
      shipment?.partnerStatus ||
      "UNKNOWN";

    return {
      trackingCode: shipment?.trackingCode || raw?.order_code || "",
      carrier: shipment?.carrier || "GHN",
      shippingStatus,
      partnerStatus: partnerStatus || this.mapStatusLabel(shippingStatus),
      codAmount: Number(raw?.cod_amount ?? shipment?.codAmount ?? 0),
      shippingFee: Number(raw?.total_fee ?? shipment?.shippingFee ?? 0),
      serviceType: raw?.service_type_id ?? null,
      leadtime: raw?.leadtime ?? null,
      updatedAt:
        raw?.updated_date ||
        raw?.updated_at ||
        timeline[0]?.time ||
        shipment?.updatedAt ||
        null,
      from: {
        name: raw?.from_name || shipment?.fromName || "",
        phone: raw?.from_phone || shipment?.fromPhone || "",
        address: raw?.from_address || shipment?.fromAddress || "",
      },
      to: {
        name: raw?.to_name || shipment?.toName || "",
        phone: raw?.to_phone || shipment?.toPhone || "",
        address: raw?.to_address || shipment?.toAddress || "",
      },
      timeline,
      rawSummary: {
        shopId: raw?.shop_id ?? null,
        clientOrderCode: raw?.client_order_code ?? null,
      },
    };
  }

  private assertCanEditCod(order: any) {
    if (!order) {
      throw new BadRequestException("Không tìm thấy order");
    }

    if (!order.shipment?.trackingCode) {
      throw new BadRequestException("Đơn chưa có vận đơn GHN");
    }

    const orderStatus = String(order.status || "").toUpperCase();
    if (orderStatus === "CANCELLED" || orderStatus === "COMPLETED") {
      throw new BadRequestException("Đơn này không được sửa COD");
    }

    const shipmentStatus = String(order.shipment?.shippingStatus || "").toUpperCase();
    if (shipmentStatus.includes("DELIVERED") || shipmentStatus.includes("SUCCESS")) {
      throw new BadRequestException("Đơn đã giao thành công, không thể sửa COD");
    }
  }

  private async appendCarrierTimelineEvents(client: any, input: {
    shipmentId: string;
    orderId?: string | null;
    carrier?: string | null;
    trackingCode?: string | null;
    timeline?: any[];
    source?: string;
  }) {
    const rows = Array.isArray(input.timeline) ? input.timeline : [];

    for (const row of rows) {
      await this.appendShipmentTimelineEvent(client, {
        shipmentId: input.shipmentId,
        orderId: input.orderId,
        carrier: input.carrier,
        trackingCode: input.trackingCode,
        status: row.status || row.rawStatus || row.title || "UNKNOWN",
        partnerStatus: row.rawStatus || row.title || row.status || null,
        title: row.title || this.timelineTitle(row.status, input.carrier),
        description: [row.description, row.location ? `Vị trí/Bưu cục: ${row.location}` : ""]
          .filter(Boolean)
          .join(" · ") || null,
        raw: row.raw || row,
        source: input.source || "carrier_timeline",
        locationText: row.locationText || row.location || null,
        eventTime: row.eventTime || row.time || null,
      });
    }
  }

  async getShipmentDetail(id: string) {
    const shipment = await this.prisma.shipment.findUnique({
      where: { id },
      include: {
        order: {
          include: {
            items: true,
          },
        },
      },
    });

    if (!shipment) {
      throw new BadRequestException("Không tìm thấy phiếu giao hàng");
    }

    return shipment;
  }

  async getShipmentTracking(id: string, force = false) {
    const shipment = await this.prisma.shipment.findUnique({
      where: { id },
      include: {
        trackingCaches: {
          orderBy: { fetchedAt: "desc" },
          take: 1,
        },
      },
    });

    if (!shipment) {
      throw new BadRequestException("Không tìm thấy phiếu giao hàng");
    }

    if (!shipment.trackingCode && !shipment.ahamoveOrderId) {
      return {
        source: "pending",
        cached: false,
        shipment: {
          id: shipment.id,
          carrier: shipment.carrier,
          shippingStatus: "PENDING_SYNC",
          partnerStatus: "Đang đồng bộ vận đơn",
        },
        tracking: null,
        timeline: [],
      };
    }

    const latestCache = shipment.trackingCaches?.[0];
    const now = new Date();

    if (
      !force &&
      latestCache &&
      latestCache.expiresAt &&
      new Date(latestCache.expiresAt).getTime() > now.getTime()
    ) {
      return {
        source: "cache",
        cached: true,
        fetchedAt: latestCache.fetchedAt,
        expiresAt: latestCache.expiresAt,
        shipment: {
          id: shipment.id,
          trackingCode: shipment.trackingCode,
          carrier: shipment.carrier,
          shippingStatus: shipment.shippingStatus,
          partnerStatus: shipment.partnerStatus,
          ahamoveTrackingUrl: shipment.ahamoveTrackingUrl,
        },
        tracking: latestCache.normalizedJson,
        timeline: [],
      };
    }

    const carrierUpper = String(shipment.carrier || "").toUpperCase();
    const isViettelPost = carrierUpper.includes("VIETTEL");

    if (isViettelPost) {
      // Once Partner webhook is configured, API polling is not an authoritative
      // source and currently returns WAF 403. Show the persisted webhook state.
      if (!process.env.VIETTELPOST_WEBHOOK_SECRET) {
        try {
          await this.trackViettelPostByShipmentId(shipment.id);
        } catch (error) {
          this.logger.warn(`[TRACKING_PENDING] ${shipment.id} | ${error instanceof Error ? error.message : String(error)}`);
        }
      }

      const updated = await this.prisma.shipment.findUnique({ where: { id: shipment.id } });
      const timeline = await (this.prisma as any).shipmentTimelineEvent.findMany({
        where: { shipmentId: shipment.id },
        orderBy: { eventTime: "desc" },
        take: 50,
      });

      const trackingUrl = this.buildViettelPostTrackingUrl(updated?.trackingCode || shipment.trackingCode || "");
      const expiresAt = new Date(now.getTime() + this.trackingCacheMinutes * 60 * 1000);

      return {
        source: process.env.VIETTELPOST_WEBHOOK_SECRET ? "viettelpost_webhook_cache" : "viettelpost_live",
        cached: false,
        fetchedAt: now,
        expiresAt,
        shipment: {
          id: shipment.id,
          trackingCode: updated?.trackingCode || shipment.trackingCode,
          carrier: "VIETTELPOST",
          shippingStatus: updated?.shippingStatus || shipment.shippingStatus,
          partnerStatus: updated?.partnerStatus || shipment.partnerStatus,
          trackingUrl,
        },
        tracking: {
          carrier: "VIETTELPOST",
          trackingCode: updated?.trackingCode || shipment.trackingCode,
          shippingStatus: updated?.shippingStatus || shipment.shippingStatus,
          partnerStatus: updated?.partnerStatus || shipment.partnerStatus,
          codAmount: Number(updated?.codAmount || shipment.codAmount || 0),
          shippingFee: Number(updated?.shippingFee || shipment.shippingFee || 0),
          updatedAt: updated?.lastSyncedAt || updated?.updatedAt || now,
          from: {
            name: updated?.fromName || shipment.fromName || "",
            phone: updated?.fromPhone || shipment.fromPhone || "",
            address: updated?.fromAddress || shipment.fromAddress || "",
          },
          to: {
            name: updated?.toName || shipment.toName || "",
            phone: updated?.toPhone || shipment.toPhone || "",
            address: updated?.toAddress || shipment.toAddress || "",
          },
          timeline: this.mapTimelineEventsForTracking(timeline),
          trackingUrl,
          raw: (updated as any)?.metadata || (shipment as any)?.metadata || {},
        },
        timeline,
      };
    }

    const isAhamove = carrierUpper.includes("AHAMOVE");

    if (isAhamove) {
      const ahamoveOrderId = shipment.ahamoveOrderId || shipment.trackingCode || "";
      const raw = await this.ahamoveClient.getOrderDetail(ahamoveOrderId);
      const ahamoveStatus = this.getAhamoveStatus(raw);
      const trackingUrl = this.getAhamoveTrackingUrl(raw);
      const shippingStatus = this.mapAhamoveShippingStatus(ahamoveStatus);
      const driver = this.extractAhamoveDriver(raw);

      const expiresAt = new Date(
        now.getTime() + this.trackingCacheMinutes * 60 * 1000
      );

      await this.prisma.$transaction(
        async (tx) => {
        await tx.shipmentTrackingCache.create({
          data: {
            shipmentId: shipment.id,
            carrier: "AHAMOVE",
            trackingCode: ahamoveOrderId,
            payloadJson: raw,
            normalizedJson: {
              carrier: "AHAMOVE",
              trackingCode: ahamoveOrderId,
              shippingStatus,
              partnerStatus: ahamoveStatus,
              trackingUrl,
              driver,
            },
            fetchedAt: now,
            expiresAt,
          },
        });

        await tx.shipment.update({
          where: { id: shipment.id },
          data: {
            shippingStatus,
            partnerStatus: ahamoveStatus,
            ahamoveStatus,
            ahamoveSubStatus: raw?.sub_status || raw?.data?.sub_status || null,
            ahamoveTrackingUrl: trackingUrl,
            shippingFee: this.getAhamoveShippingFee(raw) || shipment.shippingFee || null,
            ahamoveRaw: raw,
            metadata: raw,
            lastSyncedAt: now,
          },
        });

        await this.appendShipmentTimelineEvent(tx, {
          shipmentId: shipment.id,
          orderId: shipment.orderId,
          carrier: "AHAMOVE",
          trackingCode: ahamoveOrderId,
          status: shippingStatus,
          partnerStatus: ahamoveStatus,
          title: this.timelineTitle(shippingStatus, "AHAMOVE"),
          description: trackingUrl ? `Tracking: ${trackingUrl}` : null,
          raw,
          source: force ? "manual_refresh" : "polling",
          ...driver,
        });
      },
        {
          maxWait: Number(process.env.PRISMA_TRANSACTION_MAX_WAIT_MS || 10000),
          timeout: Number(process.env.PRISMA_TRANSACTION_TIMEOUT_MS || 30000),
        },
      );

      const orderForSync = await this.prisma.order.findUnique({
        where: { id: shipment.orderId },
        select: { paymentStatus: true },
      });
      const orderSyncData = this.buildAhamoveOrderSyncData(shippingStatus, {
        codAmount: Number(shipment.codAmount || 0),
        paymentStatus: orderForSync?.paymentStatus,
        codReconciliationStatus: (shipment as any).codReconciliationStatus,
      });
      if (Object.keys(orderSyncData).length > 0) {
        await this.prisma.order.update({
          where: { id: shipment.orderId },
          data: orderSyncData as any,
        });
      }

      const timeline = await (this.prisma as any).shipmentTimelineEvent.findMany({
        where: { shipmentId: shipment.id },
        orderBy: { eventTime: "desc" },
        take: 50,
      });

      return {
        source: "ahamove_live",
        cached: false,
        fetchedAt: now,
        expiresAt,
        shipment: {
          id: shipment.id,
          trackingCode: ahamoveOrderId,
          carrier: "AHAMOVE",
          shippingStatus,
          partnerStatus: ahamoveStatus,
          ahamoveTrackingUrl: trackingUrl,
          driver,
        },
        tracking: {
          carrier: "AHAMOVE",
          trackingCode: ahamoveOrderId,
          shippingStatus,
          partnerStatus: ahamoveStatus,
          codAmount: Number(shipment.codAmount || raw?.cod || raw?.data?.cod || 0),
          shippingFee: Number(this.getAhamoveShippingFee(raw) || shipment.shippingFee || 0),
          updatedAt:
            raw?.updated_at ||
            raw?.updatedAt ||
            raw?.data?.updated_at ||
            raw?.data?.updatedAt ||
            now,
          from: {
            name: shipment.fromName || raw?.path?.[0]?.name || "",
            phone: shipment.fromPhone || raw?.path?.[0]?.mobile || "",
            address: shipment.fromAddress || raw?.path?.[0]?.address || "",
          },
          to: {
            name: shipment.toName || raw?.path?.[1]?.name || "",
            phone: shipment.toPhone || raw?.path?.[1]?.mobile || "",
            address: shipment.toAddress || raw?.path?.[1]?.address || "",
          },
          timeline: this.mapTimelineEventsForTracking(timeline),
          trackingUrl,
          driver,
          raw,
        },
        timeline,
      };
    }

    const raw = await (this.ghnClient as any).getOrderDetailWithPublicTracking
      ? await (this.ghnClient as any).getOrderDetailWithPublicTracking(shipment.trackingCode || "")
      : await this.ghnClient.getOrderDetail(shipment.trackingCode || "");
    const normalized = this.normalizeTracking(raw, shipment);

    const expiresAt = new Date(
      now.getTime() + this.trackingCacheMinutes * 60 * 1000
    );

    await this.prisma.$transaction(
        async (tx) => {
      await tx.shipmentTrackingCache.create({
        data: {
          shipmentId: shipment.id,
          carrier: shipment.carrier,
          trackingCode: shipment.trackingCode || "",
          payloadJson: raw,
          normalizedJson: normalized,
          fetchedAt: now,
          expiresAt,
        },
      });

      await tx.shipment.update({
        where: { id: shipment.id },
        data: {
          shippingStatus: normalized.shippingStatus,
          partnerStatus: normalized.partnerStatus,
          codAmount: normalized.codAmount,
          shippingFee: normalized.shippingFee,
          fromName: normalized.from.name || null,
          fromPhone: normalized.from.phone || null,
          fromAddress: normalized.from.address || null,
          toName: normalized.to.name || null,
          toPhone: normalized.to.phone || null,
          toAddress: normalized.to.address || null,
          lastSyncedAt: now,
          metadata: this.buildShipmentMetadata(raw, shipment, normalized.shippingStatus),
        },
      });

      await this.appendShipmentTimelineEvent(tx, {
        shipmentId: shipment.id,
        orderId: shipment.orderId,
        carrier: shipment.carrier,
        trackingCode: shipment.trackingCode || "",
        status: normalized.shippingStatus,
        partnerStatus: normalized.partnerStatus,
        title: this.timelineTitle(normalized.shippingStatus, shipment.carrier),
        description:
          normalized.timeline?.[0]?.description ||
          normalized.timeline?.[0]?.location ||
          null,
        raw,
        source: force ? "manual_refresh" : "polling",
      });

      await this.appendCarrierTimelineEvents(tx, {
        shipmentId: shipment.id,
        orderId: shipment.orderId,
        carrier: shipment.carrier,
        trackingCode: shipment.trackingCode || "",
        timeline: normalized.timeline,
        source: force ? "ghn_manual_refresh" : "ghn_polling",
      });

      const orderForSync = await tx.order.findUnique({
        where: { id: shipment.orderId },
        select: { paymentStatus: true, status: true },
      });
      const orderSyncData = orderForSync?.status === "CANCELLED"
        ? {} // GHN tracking is updated; internal cancellation is not reversed.
        : this.buildCarrierOrderSyncData(normalized.shippingStatus, {
        codAmount: normalized.codAmount ?? shipment.codAmount,
        paymentStatus: orderForSync?.paymentStatus,
        codReconciliationStatus: (shipment as any).codReconciliationStatus,
      });
      if (Object.keys(orderSyncData).length > 0) {
        await tx.order.update({
          where: { id: shipment.orderId },
          data: orderSyncData as any,
        });
      }
    },
        {
          maxWait: Number(process.env.PRISMA_TRANSACTION_MAX_WAIT_MS || 10000),
          timeout: Number(process.env.PRISMA_TRANSACTION_TIMEOUT_MS || 30000),
        },
      );

    const timeline = await (this.prisma as any).shipmentTimelineEvent.findMany({
      where: { shipmentId: shipment.id },
      orderBy: { eventTime: "desc" },
      take: 50,
    });

    return {
      source: "ghn_live",
      cached: false,
      fetchedAt: now,
      expiresAt,
      shipment: {
        id: shipment.id,
        trackingCode: shipment.trackingCode,
        carrier: shipment.carrier,
        shippingStatus: normalized.shippingStatus,
        partnerStatus: normalized.partnerStatus,
      },
      tracking: normalized,
      timeline,
    };
  }

  async getGhnTrackingByCode(trackingCode: string) {
    const code = String(trackingCode || "").trim();

    if (!code) {
      throw new BadRequestException("Thiếu mã vận đơn GHN");
    }

    const raw = await ((this.ghnClient as any).getOrderDetailWithPublicTracking
      ? (this.ghnClient as any).getOrderDetailWithPublicTracking(code)
      : this.ghnClient.getOrderDetail(code));

    const syntheticShipment = {
      id: `external-${code}`,
      orderId: null,
      carrier: "GHN",
      trackingCode: code,
      shippingStatus: raw?.status || raw?.status_name || raw?.current_status || "UNKNOWN",
      partnerStatus: raw?.status_name || raw?.current_status || raw?.status || null,
      codAmount: raw?.cod_amount || 0,
      shippingFee: raw?.total_fee || 0,
      fromName: raw?.from_name || "",
      fromPhone: raw?.from_phone || "",
      fromAddress: raw?.from_address || "",
      toName: raw?.to_name || "",
      toPhone: raw?.to_phone || "",
      toAddress: raw?.to_address || "",
      updatedAt: raw?.updated_date || raw?.updated_at || new Date(),
    };

    const normalized = this.normalizeTracking(raw, syntheticShipment);

    return {
      source: "ghn_live_by_code",
      cached: false,
      shipment: {
        id: syntheticShipment.id,
        trackingCode: code,
        carrier: "GHN",
        shippingStatus: normalized.shippingStatus,
        partnerStatus: normalized.partnerStatus,
      },
      tracking: normalized,
      timeline: normalized.timeline || [],
      raw,
    };
  }



  private buildShipmentMetadata(raw: any, shipment: any, shippingStatus?: string | null) {
    const previous = (shipment as any)?.metadata;
    const previousMeta = previous && typeof previous === "object" && !Array.isArray(previous) ? previous : {};
    const rawMeta = raw && typeof raw === "object" && !Array.isArray(raw) ? raw : { raw };

    const previousReturnReceiveStatus = String(
      previousMeta.returnReceiveStatus ||
        previousMeta.return_receive_status ||
        "",
    ).toUpperCase();

    const previousReceivedAt = previousMeta.returnReceivedAt || previousMeta.return_received_at || null;
    const previousReceivedById = previousMeta.returnReceivedById || previousMeta.return_received_by_id || null;
    const previousReceivedByName = previousMeta.returnReceivedByName || previousMeta.return_received_by_name || null;

    const status = String(shippingStatus || "").toUpperCase();

    if (status === "WAITING_TO_RETURN") {
      return {
        ...rawMeta,
        returnReceiveStatus: previousReturnReceiveStatus === "RECEIVED" ? "RECEIVED" : "PENDING_DECISION",
        returnReceivedAt: previousReceivedAt,
        returnReceivedById: previousReceivedById,
        returnReceivedByName: previousReceivedByName,
      };
    }

    if (status === "RETURNED") {
      return {
        ...rawMeta,
        returnReceiveStatus: previousReturnReceiveStatus === "RECEIVED" ? "RECEIVED" : "WAITING_CONFIRM",
        returnReceivedAt: previousReceivedAt,
        returnReceivedById: previousReceivedById,
        returnReceivedByName: previousReceivedByName,
      };
    }

    if (["RETURN_TRANSPORTING", "RETURN_SORTING", "RETURNING", "RETURN_FAILED"].includes(status)) {
      return {
        ...rawMeta,
        returnReceiveStatus: previousReturnReceiveStatus === "RECEIVED" ? "RECEIVED" : "RETURNING",
        returnReceivedAt: previousReceivedAt,
        returnReceivedById: previousReceivedById,
        returnReceivedByName: previousReceivedByName,
      };
    }

    return {
      ...rawMeta,
      ...(previousReturnReceiveStatus ? { returnReceiveStatus: previousReturnReceiveStatus } : {}),
      ...(previousReceivedAt ? { returnReceivedAt: previousReceivedAt } : {}),
      ...(previousReceivedById ? { returnReceivedById: previousReceivedById } : {}),
      ...(previousReceivedByName ? { returnReceivedByName: previousReceivedByName } : {}),
    };
  }

  private getReturnReceiveStatusFromShipment(shipment?: any) {
    const status = String(
      shipment?.metadata?.returnReceiveStatus ||
        shipment?.metadata?.return_receive_status ||
        "",
    ).toUpperCase();

    const shippingStatus = String(shipment?.shippingStatus || "").toUpperCase();
    // Canonical carrier state overrides stale metadata written by an older mapper.
    if (shippingStatus === "WAITING_TO_RETURN" && status !== "RECEIVED") return "PENDING_DECISION";
    if (status) return status;

    if (shippingStatus === "RETURNED") return "WAITING_CONFIRM";
    if (shippingStatus === "WAITING_TO_RETURN") return "PENDING_DECISION";
    if (["RETURN_TRANSPORTING", "RETURN_SORTING", "RETURNING", "RETURN_FAILED"].includes(shippingStatus)) return "RETURNING";
    return "";
  }

  private getReturnReceiveLabel(status?: string | null) {
    const value = String(status || "").toUpperCase();
    if (value === "RECEIVED") return "Đã nhận hàng hoàn";
    if (value === "WAITING_CONFIRM") return "Chờ xác nhận hàng hoàn";
    if (value === "RETURNING") return "Đang hoàn hàng";
    if (value === "PENDING_DECISION") return "Chờ xử lý chuyển hoàn";
    return "";
  }

  private getSafeShipmentMetadata(shipment?: any) {
    const metadata = shipment?.metadata;
    return metadata && typeof metadata === "object" && !Array.isArray(metadata) ? metadata : {};
  }

  private isGhnSyncIgnoredShipment(shipment?: any) {
    const metadata = this.getSafeShipmentMetadata(shipment);
    return metadata.ghnSyncIgnored === true || metadata.ghnOrderNotFound === true;
  }

  private isGhnOrderNotFoundError(error: any) {
    const raw = [
      error?.message,
      error?.response?.message,
      error?.response?.data?.message,
      error?.cause?.message,
      typeof error === "string" ? error : "",
    ]
      .filter(Boolean)
      .join(" | ");

    const normalized = this.normalizeCarrierStatusText(raw);

    return (
      normalized.includes("don hang khong ton tai") ||
      normalized.includes("order not found") ||
      normalized.includes("corev2 tenant order detail")
    );
  }

  private async markGhnSyncIgnored(shipment: any, reason: string) {
    const currentMetadata = this.getSafeShipmentMetadata(shipment);
    const ignoredAt = new Date().toISOString();

    try {
      await this.prisma.shipment.update({
        where: { id: shipment.id },
        data: {
          metadata: {
            ...currentMetadata,
            ghnSyncIgnored: true,
            ghnSyncIgnoredReason: reason,
            ghnSyncIgnoredAt: ignoredAt,
          } as any,
          lastSyncedAt: new Date(),
        } as any,
      });
    } catch (markError) {
      this.logger.warn(
        `[GHN_SYNC_CRON] cannot mark ignored shipment=${shipment?.id || "unknown"} code=${shipment?.trackingCode || ""}: ${
          markError instanceof Error ? markError.message : String(markError)
        }`,
      );
    }
  }

  private async applyGhnTrackingPreviewToShipment(
    shipment: any,
    preview: { raw: any; normalized: any; orderSyncData?: any },
    source: string,
  ) {
    const now = new Date();
    const raw = preview.raw;
    const normalized = preview.normalized;
    const expiresAt = new Date(now.getTime() + this.trackingCacheMinutes * 60 * 1000);

    await this.prisma.$transaction(
      async (tx) => {
        await tx.shipmentTrackingCache.create({
          data: {
            shipmentId: shipment.id,
            carrier: shipment.carrier,
            trackingCode: shipment.trackingCode || "",
            payloadJson: raw,
            normalizedJson: normalized,
            fetchedAt: now,
            expiresAt,
          },
        });

        await tx.shipment.update({
          where: { id: shipment.id },
          data: {
            shippingStatus: normalized.shippingStatus,
            partnerStatus: normalized.partnerStatus,
            codAmount: normalized.codAmount,
            shippingFee: normalized.shippingFee,
            fromName: normalized.from.name || null,
            fromPhone: normalized.from.phone || null,
            fromAddress: normalized.from.address || null,
            toName: normalized.to.name || null,
            toPhone: normalized.to.phone || null,
            toAddress: normalized.to.address || null,
            lastSyncedAt: now,
            metadata: this.buildShipmentMetadata(raw, shipment, normalized.shippingStatus),
          },
        });

        await this.appendShipmentTimelineEvent(tx, {
          shipmentId: shipment.id,
          orderId: shipment.orderId,
          carrier: shipment.carrier,
          trackingCode: shipment.trackingCode || "",
          status: normalized.shippingStatus,
          partnerStatus: normalized.partnerStatus,
          title: this.timelineTitle(normalized.shippingStatus, shipment.carrier),
          description:
            normalized.timeline?.[0]?.description ||
            normalized.timeline?.[0]?.location ||
            null,
          raw,
          source,
        });

        await this.appendCarrierTimelineEvents(tx, {
          shipmentId: shipment.id,
          orderId: shipment.orderId,
          carrier: shipment.carrier,
          trackingCode: shipment.trackingCode || "",
          timeline: normalized.timeline,
          source,
        });

        const orderSyncData = (preview.orderSyncData || {}) as any;
        if (Object.keys(orderSyncData).length > 0) {
          await tx.order.update({
            where: { id: shipment.orderId },
            data: orderSyncData as any,
          });
        }
      },
      {
        maxWait: Number(process.env.PRISMA_TRANSACTION_MAX_WAIT_MS || 10000),
        timeout: Number(process.env.PRISMA_TRANSACTION_TIMEOUT_MS || 30000),
      },
    );

    return this.prisma.shipment.findUnique({
      where: { id: shipment.id },
      select: {
        shippingStatus: true,
        partnerStatus: true,
        metadata: true,
        order: { select: { status: true, fulfillmentStatus: true, paymentStatus: true } },
      },
    });
  }


  async confirmGhnReturnReceivedByOrderId(orderId: string, user?: any) {
    const order = await this.prisma.order.findUnique({
      where: { id: orderId },
      include: { shipment: true },
    });

    if (!order?.shipment) {
      throw new BadRequestException("Đơn chưa có vận đơn để xác nhận hàng hoàn.");
    }

    const shipment = order.shipment as any;
    const carrier = String(shipment.carrier || "").toUpperCase();
    if (!carrier.includes("GHN")) {
      throw new BadRequestException("Chỉ hỗ trợ xác nhận hàng hoàn cho vận đơn GHN ở bước này.");
    }

    const shippingStatus = String(shipment.shippingStatus || "").toUpperCase();
    const partnerStatus = String(shipment.partnerStatus || "").toUpperCase();
    const statusText = `${shippingStatus} ${partnerStatus}`;

    if (!statusText.includes("RETURNED") && !statusText.includes("DA HOAN") && !statusText.includes("ĐÃ HOÀN")) {
      throw new BadRequestException("GHN chưa báo đơn đã hoàn hàng, chưa thể xác nhận đã nhận hoàn.");
    }

    const branchId = String((order as any).branchId || "").trim();
    if (!branchId) {
      throw new BadRequestException("Đơn chưa có chi nhánh, không thể nhập lại tồn hàng hoàn.");
    }

    const actorId = user?.id || user?.sub || null;
    let actorName = user?.name || user?.fullName || user?.username || user?.email || "";
    if (actorId) {
      const [adminActor, staffActor] = await Promise.all([
        this.prisma.adminUser.findUnique({
          where: { id: actorId },
          select: { fullName: true, email: true },
        }).catch(() => null),
        this.prisma.staffUser.findUnique({
          where: { id: actorId },
          select: { name: true, email: true },
        }).catch(() => null),
      ]);
      actorName =
        adminActor?.fullName ||
        adminActor?.email ||
        staffActor?.name ||
        staffActor?.email ||
        actorName ||
        String(actorId);
    }
    if (!actorName) actorName = "system";
    const receivedAt = new Date();
    const currentMetadata = shipment.metadata && typeof shipment.metadata === "object" && !Array.isArray(shipment.metadata)
      ? shipment.metadata
      : {};

    const nextMetadata = {
      ...currentMetadata,
      returnReceiveStatus: "RECEIVED",
      returnReceivedAt: currentMetadata.returnReceivedAt || receivedAt.toISOString(),
      returnReceivedById: currentMetadata.returnReceivedById || actorId,
      returnReceivedByName: currentMetadata.returnReceivedByName || actorName,
    };

    const result = await this.prisma.$transaction(
      async (tx) => {
        const orderWithItems = await tx.order.findUnique({
          where: { id: order.id },
          include: { items: true, shipment: true },
        });

        if (!orderWithItems?.shipment) {
          throw new BadRequestException("Đơn chưa có vận đơn để xác nhận hàng hoàn.");
        }

        const lockedShipment = orderWithItems.shipment as any;
        const lockedMetadata = lockedShipment.metadata && typeof lockedShipment.metadata === "object" && !Array.isArray(lockedShipment.metadata)
          ? lockedShipment.metadata
          : {};

        const lockedNextMetadata = {
          ...lockedMetadata,
          returnReceiveStatus: "RECEIVED",
          returnReceivedAt: lockedMetadata.returnReceivedAt || receivedAt.toISOString(),
          returnReceivedById: lockedMetadata.returnReceivedById || actorId,
          returnReceivedByName: lockedMetadata.returnReceivedByName || actorName,
        };

        const existingReturnMovements = await (tx as any).inventoryMovement.findMany({
          where: {
            refType: "GHN_RETURN_RECEIVED",
            refId: order.id,
          },
          select: { id: true },
          take: 1,
        });

        const inventoryAlreadyApplied = existingReturnMovements.length > 0;
        const restoredItems: Array<{ sku: string; qty: number; beforeQty: number; afterQty: number }> = [];
        const returnMovementNote = `Nhập lại hàng hoàn GHN từ đơn ${order.orderCode}${shipment.trackingCode ? ` - MVD ${shipment.trackingCode}` : ""} | Người xác nhận: ${actorName}`;

        if (inventoryAlreadyApplied) {
          await (tx as any).inventoryMovement.updateMany({
            where: {
              refType: "GHN_RETURN_RECEIVED",
              refId: order.id,
            },
            data: {
              note: returnMovementNote,
            },
          });
        }

        if (!inventoryAlreadyApplied) {
          const items = Array.isArray(orderWithItems.items) ? orderWithItems.items : [];
          if (!items.length) {
            throw new BadRequestException("Đơn không có sản phẩm để nhập lại tồn hàng hoàn.");
          }

          for (const item of items as any[]) {
            const qty = Math.max(0, Math.trunc(Number(item?.qty || item?.quantity || 0)));
            if (!qty) continue;

            let variantId = String(item?.variantId || "").trim();
            if (!variantId && item?.sku) {
              const variant = await (tx as any).productVariant.findFirst({
                where: { sku: String(item.sku).trim() },
                select: { id: true },
              });
              variantId = String(variant?.id || "").trim();
            }

            if (!variantId) {
              throw new BadRequestException(`Không tìm thấy variant cho SKU ${item?.sku || item?.productName || item?.id}.`);
            }

            const inventoryItem = await (tx as any).inventoryItem.findUnique({
              where: {
                variantId_branchId: {
                  variantId,
                  branchId,
                },
              },
            });

            const beforeQty = Number(inventoryItem?.availableQty || 0);
            const afterQty = beforeQty + qty;

            if (inventoryItem) {
              await (tx as any).inventoryItem.update({
                where: { id: inventoryItem.id },
                data: { availableQty: afterQty },
              });
            } else {
              await (tx as any).inventoryItem.create({
                data: {
                  variantId,
                  branchId,
                  availableQty: afterQty,
                  reservedQty: 0,
                  incomingQty: 0,
                },
              });
            }

            await (tx as any).inventoryMovement.create({
              data: {
                variantId,
                branchId,
                type: "RETURN",
                qty,
                beforeQty,
                afterQty,
                note: returnMovementNote,
                refType: "GHN_RETURN_RECEIVED",
                refId: order.id,
                createdById: null,
                createdAt: receivedAt,
              },
            });

            restoredItems.push({
              sku: String(item?.sku || ""),
              qty,
              beforeQty,
              afterQty,
            });
          }
        }

        const [updatedShipment, updatedOrder] = await Promise.all([
          tx.shipment.update({
            where: { id: lockedShipment.id },
            data: { metadata: lockedNextMetadata as any },
          }),
          // Không ghi "RETURNED" vào FulfillmentStatus: trạng thái nhận hoàn là
          // nghiệp vụ kho, được lưu trong shipment.metadata.returnReceiveStatus.
          // Cập nhật updatedAt để refresh báo cáo nhưng không thay enum fulfillment.
          tx.order.update({
            where: { id: orderWithItems.id },
            data: { updatedAt: receivedAt },
          }),
        ]);

        await this.appendShipmentTimelineEvent(tx, {
          shipmentId: lockedShipment.id,
          orderId: orderWithItems.id,
          carrier: lockedShipment.carrier,
          trackingCode: lockedShipment.trackingCode || "",
          status: "RETURNED",
          partnerStatus: lockedShipment.partnerStatus || null,
          title: inventoryAlreadyApplied ? "Đã xác nhận nhận hàng hoàn" : "Đã xác nhận nhận hàng hoàn và nhập lại kho",
          description: inventoryAlreadyApplied
            ? `Nhân viên ${actorName} đã xác nhận shop nhận hàng hoàn. Kho đã được ghi nhận trước đó, không cộng lại lần 2.`
            : `Nhân viên ${actorName} đã xác nhận shop nhận hàng hoàn và nhập lại ${restoredItems.reduce((sum, item) => sum + item.qty, 0)} sản phẩm vào kho.`,
          raw: {
            ...lockedNextMetadata,
            inventoryAlreadyApplied,
            restoredItems,
          },
          source: "return_receive_confirm",
          eventTime: receivedAt,
        });

        return {
          updatedShipment,
          updatedOrder,
          inventoryAlreadyApplied,
          restoredItems,
        };
      },
      {
        maxWait: Number(process.env.PRISMA_TRANSACTION_MAX_WAIT_MS || 10000),
        timeout: Number(process.env.PRISMA_TRANSACTION_TIMEOUT_MS || 30000),
      },
    );

    const totalRestoredQty = result.restoredItems.reduce((sum, item) => sum + item.qty, 0);

    return {
      ok: true,
      message: result.inventoryAlreadyApplied
        ? `Đã xác nhận nhận hàng hoàn. Kho đã được ghi nhận trước đó, không cộng lại lần 2. Người xác nhận: ${nextMetadata.returnReceivedByName}.`
        : `Đã xác nhận nhận hàng hoàn và nhập lại ${totalRestoredQty} sản phẩm vào kho. Người xác nhận: ${nextMetadata.returnReceivedByName}.`,
      returnReceiveStatus: "RECEIVED",
      returnReceiveLabel: "Đã nhận hàng hoàn",
      returnReceivedAt: nextMetadata.returnReceivedAt,
      returnReceivedByName: nextMetadata.returnReceivedByName,
      inventoryRestored: !result.inventoryAlreadyApplied,
      restoredItems: result.restoredItems,
      shipment: result.updatedShipment,
      order: result.updatedOrder,
    };
  }


  private async previewGhnTrackingForShipment(shipment: any) {
    const raw = await ((this.ghnClient as any).getOrderDetailWithPublicTracking
      ? (this.ghnClient as any).getOrderDetailWithPublicTracking(shipment.trackingCode || "")
      : this.ghnClient.getOrderDetail(shipment.trackingCode || ""));

    const normalized = this.normalizeTracking(raw, shipment);

    const orderSyncData = this.buildCarrierOrderSyncData(normalized.shippingStatus, {
      codAmount: normalized.codAmount ?? shipment.codAmount,
      paymentStatus: shipment.order?.paymentStatus,
      codReconciliationStatus: (shipment as any).codReconciliationStatus,
    });

    return { raw, normalized, orderSyncData };
  }

  async refreshGhnTrackingBackfill(options?: {
    days?: number;
    limit?: number;
    includeFinal?: boolean;
    dryRun?: boolean;
    onlyDelivered?: boolean;
    source?: string;
    preferOldest?: boolean;
  }) {
    const startedAt = Date.now();
    const days = Math.min(Math.max(Number(options?.days || 90), 1), 3650);
    const limit = Math.min(Math.max(Number(options?.limit || 5000), 1), 10000);
    const includeFinal = options?.includeFinal === true;
    const dryRun = options?.dryRun === true;
    const onlyDelivered = options?.onlyDelivered !== false;
    const source = String(options?.source || "manual_refresh_all");
    const preferOldest = options?.preferOldest === true;
    const since = new Date(Date.now() - days * 24 * 60 * 60 * 1000);

    const baseArgs = {
      where: {
        carrier: { contains: "GHN", mode: "insensitive" },
        trackingCode: { not: "" },
        order: { createdAt: { gte: since } },
        ...(includeFinal
          ? {}
          : {
              NOT: [
                { shippingStatus: "DELIVERED" },
                { shippingStatus: "RETURNED" },
              ],
              // A cancelled internal order can still have a GHN return in transit.
              // Do not exclude it until the carrier has actually returned the parcel.
              order: { createdAt: { gte: since } },
            }),
      } as any,
      select: {
        id: true,
        orderId: true,
        trackingCode: true,
        shippingStatus: true,
        partnerStatus: true,
        codAmount: true,
        codReconciliationStatus: true,
        metadata: true,
        fromName: true,
        fromPhone: true,
        fromAddress: true,
        toName: true,
        toPhone: true,
        toAddress: true,
        updatedAt: true,
        order: {
          select: {
            id: true,
            orderCode: true,
            status: true,
            fulfillmentStatus: true,
            paymentStatus: true,
            createdAt: true,
            shippingAddressLine1: true,
          },
        },
      },
      orderBy: preferOldest ? { updatedAt: "asc" } : { updatedAt: "desc" },
      take: limit,
    } as const;

    const priorityStatuses = ["DELIVERY_FAILED", "WAITING_TO_RETURN", "RETURN_TRANSPORTING", "RETURN_SORTING", "RETURNING", "RETURN_FAILED"];
    // Do not constrain existing return parcels by their original sale date.
    const { order: _priorityDateWindow, ...priorityWhere } = baseArgs.where;
    const priorityShipments = await this.prisma.shipment.findMany({
      ...baseArgs,
      where: { ...priorityWhere, shippingStatus: { in: priorityStatuses } },
    } as any);
    const priorityIds = priorityShipments.map((item: any) => String(item.id));
    const remaining = Math.max(0, limit - priorityShipments.length);
    const otherShipments = remaining ? await this.prisma.shipment.findMany({
      ...baseArgs,
      where: { ...baseArgs.where, ...(priorityIds.length ? { id: { notIn: priorityIds } } : {}) },
      take: remaining,
    } as any) : [];
    const shipments = [...priorityShipments, ...otherShipments] as any[];

    const skippedIgnored = shipments.filter(
      (shipment) => String(shipment.trackingCode || "").trim() && this.isGhnSyncIgnoredShipment(shipment),
    ).length;
    const targets = shipments.filter(
      (shipment) => String(shipment.trackingCode || "").trim() && !this.isGhnSyncIgnoredShipment(shipment),
    );

    let refreshed = 0;
    let unchanged = 0;
    let shipmentStatusChangedCount = 0;
    let orderStatusChangedCount = 0;
    let paymentStatusChangedCount = 0;
    let skippedNotDelivered = 0;
    let skippedGhnIgnored = skippedIgnored;
    let skippedGhnNotFound = 0;

    const failed: Array<{ orderId: string | null; orderCode: string | null; trackingCode: string | null; reason: string }> = [];
    const changed: Array<{
      orderId: string | null;
      orderCode: string | null;
      trackingCode: string | null;
      beforeShipmentStatus: string | null;
      afterShipmentStatus: string | null;
      beforeOrderStatus: string | null;
      afterOrderStatus: string | null;
      beforeFulfillmentStatus?: string | null;
      afterFulfillmentStatus?: string | null;
      beforePaymentStatus?: string | null;
      afterPaymentStatus?: string | null;
      partnerStatus?: string | null;
      returnReceiveStatus?: string | null;
      dryRun?: boolean;
      applied?: boolean;
      skippedReason?: string | null;
    }> = [];

    for (const shipment of targets) {
      const beforeShipmentStatus = String(shipment.shippingStatus || "");
      const beforePartnerStatus = String(shipment.partnerStatus || "");
      const beforeOrderStatus = String(shipment.order?.status || "");
      const beforeFulfillmentStatus = String(shipment.order?.fulfillmentStatus || "");
      const beforePaymentStatus = String(shipment.order?.paymentStatus || "");

      try {
        const preview = await this.previewGhnTrackingForShipment(shipment);
        const predictedShipmentStatus = String(preview.normalized?.shippingStatus || "");
        const predictedPartnerStatus = String(preview.normalized?.partnerStatus || "");
        const orderSyncData = (preview.orderSyncData || {}) as any;
        const predictedOrderStatus = String(orderSyncData.status || beforeOrderStatus);
        const predictedFulfillmentStatus = String(orderSyncData.fulfillmentStatus || beforeFulfillmentStatus);
        const predictedPaymentStatus = String(orderSyncData.paymentStatus || beforePaymentStatus);
        const predictedReturnReceiveStatus = predictedShipmentStatus === "RETURNED"
          ? this.getReturnReceiveStatusFromShipment({ ...shipment, shippingStatus: predictedShipmentStatus }) || "WAITING_CONFIRM"
          : ["RETURN_TRANSPORTING", "RETURN_SORTING", "RETURNING", "RETURN_FAILED"].includes(predictedShipmentStatus)
            ? "RETURNING"
            : predictedShipmentStatus === "WAITING_TO_RETURN"
              ? "PENDING_DECISION"
            : this.getReturnReceiveStatusFromShipment(shipment);

        const canApply = !onlyDelivered || predictedShipmentStatus === "DELIVERED";

        let afterShipmentStatus = predictedShipmentStatus;
        let afterPartnerStatus = predictedPartnerStatus;
        let afterOrderStatus = predictedOrderStatus;
        let afterFulfillmentStatus = predictedFulfillmentStatus;
        let afterPaymentStatus = predictedPaymentStatus;
        let applied = false;

        if (!dryRun && canApply) {
          // FIX: dùng lại write path cũ đã ổn định của getShipmentTracking().
          // Bản safe cron trước đó dùng applyGhnTrackingPreviewToShipment()
          // làm dry-run vẫn báo sẽ sửa đơn, nhưng write thật fail ở nhóm DELIVERED.
          // getShipmentTracking(force=true) sẽ tự fetch GHN, ghi cache, shipment,
          // timeline và order status theo flow cũ đang chạy ổn định.
          const result: any = await this.getShipmentTracking(shipment.id, true);
          const afterRow = await this.prisma.shipment.findUnique({
            where: { id: shipment.id },
            select: {
              shippingStatus: true,
              partnerStatus: true,
              metadata: true,
              order: { select: { status: true, fulfillmentStatus: true, paymentStatus: true } },
            },
          });

          afterShipmentStatus = String(afterRow?.shippingStatus || result?.shipment?.shippingStatus || "");
          afterPartnerStatus = String(afterRow?.partnerStatus || result?.shipment?.partnerStatus || "");
          afterOrderStatus = String(afterRow?.order?.status || "");
          afterFulfillmentStatus = String(afterRow?.order?.fulfillmentStatus || "");
          afterPaymentStatus = String(afterRow?.order?.paymentStatus || "");
          applied = true;
        } else if (!canApply) {
          skippedNotDelivered += 1;
        }

        refreshed += 1;

        const shipmentChanged = beforeShipmentStatus !== afterShipmentStatus || beforePartnerStatus !== afterPartnerStatus;
        const orderChanged = beforeOrderStatus !== afterOrderStatus || beforeFulfillmentStatus !== afterFulfillmentStatus;
        const paymentChanged = beforePaymentStatus !== afterPaymentStatus;

        if (shipmentChanged) shipmentStatusChangedCount += 1;
        if (orderChanged) orderStatusChangedCount += 1;
        if (paymentChanged) paymentStatusChangedCount += 1;

        if (shipmentChanged || orderChanged || paymentChanged || !canApply) {
          changed.push({
            orderId: shipment.orderId,
            orderCode: shipment.order?.orderCode || null,
            trackingCode: shipment.trackingCode || null,
            beforeShipmentStatus: beforeShipmentStatus || null,
            afterShipmentStatus: afterShipmentStatus || null,
            beforeOrderStatus: beforeOrderStatus || null,
            afterOrderStatus: afterOrderStatus || null,
            beforeFulfillmentStatus: beforeFulfillmentStatus || null,
            afterFulfillmentStatus: afterFulfillmentStatus || null,
            beforePaymentStatus: beforePaymentStatus || null,
            afterPaymentStatus: afterPaymentStatus || null,
            partnerStatus: afterPartnerStatus || null,
            returnReceiveStatus: predictedReturnReceiveStatus || null,
            dryRun,
            applied,
            skippedReason: canApply ? null : "Bỏ qua vì refresh toàn bộ mặc định chỉ tự cập nhật đơn GHN đã DELIVERED.",
          });
        } else {
          unchanged += 1;
        }
      } catch (error) {
        const reason = error instanceof Error ? error.message : String(error);

        if (this.isGhnOrderNotFoundError(error)) {
          skippedGhnNotFound += 1;
          skippedGhnIgnored += 1;

          if (!dryRun) {
            await this.markGhnSyncIgnored(shipment, "GHN_ORDER_NOT_FOUND");
          }

          changed.push({
            orderId: shipment.orderId,
            orderCode: shipment.order?.orderCode || null,
            trackingCode: shipment.trackingCode || null,
            beforeShipmentStatus: beforeShipmentStatus || null,
            afterShipmentStatus: beforeShipmentStatus || null,
            beforeOrderStatus: beforeOrderStatus || null,
            afterOrderStatus: beforeOrderStatus || null,
            beforeFulfillmentStatus: beforeFulfillmentStatus || null,
            afterFulfillmentStatus: beforeFulfillmentStatus || null,
            beforePaymentStatus: beforePaymentStatus || null,
            afterPaymentStatus: beforePaymentStatus || null,
            partnerStatus: beforePartnerStatus || null,
            dryRun,
            applied: false,
            skippedReason: "GHN báo đơn không tồn tại; đã đánh dấu bỏ qua để cron không gọi lại.",
          });
          continue;
        }

        failed.push({
          orderId: shipment.orderId,
          orderCode: shipment.order?.orderCode || null,
          trackingCode: shipment.trackingCode || null,
          reason,
        });
      }
    }

    const elapsedSeconds = Number(((Date.now() - startedAt) / 1000).toFixed(1));
    const progressPercent = targets.length
      ? Number((((refreshed + failed.length) / targets.length) * 100).toFixed(1))
      : 100;

    return {
      ok: failed.length === 0,
      dryRun,
      onlyDelivered,
      source,
      preferOldest,
      rangeDays: days,
      scanned: shipments.length,
      total: targets.length,
      targets: targets.length,
      success: refreshed,
      refreshed,
      unchanged,
      skippedNotDelivered,
      skippedGhnIgnored,
      skippedGhnNotFound,
      corrected: orderStatusChangedCount,
      correctedOrderStatus: orderStatusChangedCount,
      shipmentStatusChanged: shipmentStatusChangedCount,
      paymentStatusChanged: paymentStatusChangedCount,
      changedCount: changed.length,
      failed: failed.length,
      failedCount: failed.length,
      progressPercent,
      elapsedSeconds,
      changed: changed.slice(0, 200),
      failedItems: failed.slice(0, 200),
      message: dryRun
        ? `GHN dry-run xong: kiểm tra ${refreshed}/${targets.length} vận đơn (${progressPercent}%). Sẽ sửa trạng thái đơn ${orderStatusChangedCount}, đổi trạng thái vận đơn ${shipmentStatusChangedCount}, đổi thanh toán ${paymentStatusChangedCount}, bỏ qua chưa delivered ${skippedNotDelivered}, bỏ qua GHN lỗi/đã chặn ${skippedGhnIgnored}, lỗi ${failed.length}. Chưa ghi DB.`
        : `GHN chạy xong: ${refreshed}/${targets.length} vận đơn (${progressPercent}%). Đúng trạng thái ${unchanged}, sửa trạng thái đơn ${orderStatusChangedCount}, đổi trạng thái vận đơn ${shipmentStatusChangedCount}, đổi thanh toán ${paymentStatusChangedCount}, bỏ qua chưa delivered ${skippedNotDelivered}, bỏ qua GHN lỗi/đã chặn ${skippedGhnIgnored}, lỗi ${failed.length}. Thời gian chuẩn hoá ${elapsedSeconds}s.`,
    };
  }


  async getShipmentTrackingByOrder(orderId: string, force = false) {
    const shipment = await this.prisma.shipment.findUnique({
      where: { orderId },
    });

    if (!shipment) {
      throw new BadRequestException("Đơn chưa có vận đơn");
    }

    return this.getShipmentTracking(shipment.id, force);
  }

  async getShipmentTimelineByOrder(orderId: string) {
    const shipment = await this.prisma.shipment.findUnique({
      where: { orderId },
    });

    if (!shipment) {
      return {
        shipment: null,
        timeline: [],
      };
    }

    const timeline = await (this.prisma as any).shipmentTimelineEvent.findMany({
      where: { shipmentId: shipment.id },
      orderBy: { eventTime: "desc" },
      take: 50,
    });

    return {
      shipment: {
        id: shipment.id,
        carrier: shipment.carrier,
        trackingCode: shipment.trackingCode,
        shippingStatus: shipment.shippingStatus,
        partnerStatus: shipment.partnerStatus,
        ahamoveTrackingUrl: shipment.ahamoveTrackingUrl,
      },
      timeline,
    };
  }


  async quote(dto: QuoteShipmentDto) {
    const fromDistrictId = Number((dto as any).fromDistrictId || this.fromDistrictId || 0);
    const fromWardCode = String((dto as any).fromWardCode || this.fromWardCode || "");

    if (!fromDistrictId) {
      throw new BadRequestException("Thiếu GHN_FROM_DISTRICT_ID");
    }

    if (!fromWardCode) {
      throw new BadRequestException("Thiếu GHN_FROM_WARD_CODE");
    }

    const services = await this.ghnClient.getAvailableServices(
      fromDistrictId,
      dto.toDistrictId
    );

    if (!Array.isArray(services) || services.length === 0) {
      throw new BadRequestException("GHN không trả về service khả dụng");
    }

    const quotes = await Promise.all(
      services.map(async (service: any) => {
        const serviceId = Number(service.service_id);
        const serviceTypeId = Number(service.service_type_id);

        const feePayload: any = {
          service_id: serviceId,
          service_type_id: serviceTypeId,
          insurance_value: dto.insuranceValue || 0,
          coupon: String((dto as any).coupon || (dto as any).couponCode || "").trim() || undefined,
          from_district_id: fromDistrictId,
          from_ward_code: fromWardCode,
          to_district_id: dto.toDistrictId,
          to_ward_code: dto.toWardCode,
          length: dto.length,
          width: dto.width,
          height: dto.height,
          weight: dto.weight,
        };

        if (serviceTypeId === 5) {
          feePayload.items =
            dto.items && dto.items.length > 0
              ? dto.items
              : [
                {
                  name: "Default item",
                  quantity: 1,
                  length: dto.length,
                  width: dto.width,
                  height: dto.height,
                  weight: dto.weight,
                },
              ];
        }

        const fee = await this.ghnClient.calculateFee(feePayload);

        const leadtime = await this.ghnClient.getLeadTime({
          service_id: serviceId,
          from_district_id: fromDistrictId,
          from_ward_code: fromWardCode,
          to_district_id: dto.toDistrictId,
          to_ward_code: dto.toWardCode,
        });

        return {
          serviceId,
          serviceTypeId,
          shortName: service.short_name,
          fee,
          leadtime,
        };
      })
    );

    return quotes;
  }


  private getShipmentActorName(user?: any) {
    return String(
      user?.name ||
        user?.fullName ||
        user?.username ||
        user?.email ||
        user?.code ||
        "system"
    ).trim() || "system";
  }

  private async ensureOrderStockOutForShipment(tx: any, order: any, input?: {
    carrier?: string | null;
    trackingCode?: string | null;
    actorName?: string | null;
  }) {
    return this.carrierInventoryService.ensureOrderStockOutForShipment(tx, order, {
      carrier: input?.carrier || "GHN",
      trackingCode: input?.trackingCode,
      actorName: input?.actorName,
    });
  }

  private async restoreOrderStockForShipmentCancel(tx: any, order: any, shipment: any, input?: {
    carrier?: string | null;
    actorName?: string | null;
    restoreRefType?: string | null;
  }) {
    return this.carrierInventoryService.restoreOrderStockForShipmentCancel(tx, order, shipment, {
      carrier: input?.carrier || shipment?.carrier || "CARRIER",
      actorName: input?.actorName,
      restoreRefType: input?.restoreRefType,
    });
  }

  private async requirePaidWebsiteQr(order: any, db: any = this.prisma): Promise<boolean> {
    if (!["VN_WEB", "INTL_WEB"].includes(String(order.salesChannel))) return false;
    const qr = await db.payment.findFirst({ where: { orderId: order.id, transactionRef: { startsWith: "WEB_QR:" } } });
    if (!qr) return false;
    if (order.status === "CANCELLED" || qr.status !== "PAID" || order.paymentStatus !== "PAID" || Number(qr.amount) !== Number(order.finalAmount)) {
      throw new BadRequestException("Đơn VietQR chưa được xác nhận đủ tiền. Không thể tạo vận đơn.");
    }
    return true;
  }

  async createGhnShipment(orderId: string, dto: CreateGhnShipmentDto, user?: any) {
    return this.prisma.$transaction(async (tx) => {
      const order = await tx.order.findUnique({
        where: { id: orderId },
        include: { items: true, payments: true },
      });

      if (!order) {
        throw new BadRequestException("Không tìm thấy order");
      }

      const prepaidWebsiteQr = await this.requirePaidWebsiteQr(order, tx);

      const existingShipment = await tx.shipment.findFirst({
        where: { orderId },
      });

      if (existingShipment?.trackingCode) {
        return {
          duplicated: true,
          ghn: existingShipment.metadata || null,
          shipment: existingShipment,
        };
      }

      const fromDistrictId = Number((dto as any).fromDistrictId || this.fromDistrictId || 0);
      const fromWardCode = String((dto as any).fromWardCode || this.fromWardCode || "");
      const fromName = String((dto as any).fromName || this.returnName || "The 1970");
      const fromPhone = String((dto as any).fromPhone || this.returnPhone || "");
      const fromAddress = String((dto as any).fromAddress || this.returnAddress || "");

      if (!fromDistrictId || !fromWardCode || !fromPhone || !fromAddress) {
        throw new BadRequestException("Thiếu cấu hình GHN đầu gửi");
      }

      const services = await this.ghnClient.getAvailableServices(
        fromDistrictId,
        dto.toDistrictId
      );

      if (!services.length) {
        throw new BadRequestException("Không có service GHN");
      }

      const selected =
        services.find((s: any) => Number(s.service_type_id) === 2) ||
        services[0];

      const serviceId = Number(selected.service_id);
      const serviceTypeId = Number(selected.service_type_id);

      const paidAmount = (order.payments || []).reduce(
        (sum: number, payment: any) => sum + Number(payment.amount || 0),
        0
      );
      const remainingCodAmount = Math.max(
        0,
        Math.round(Number(order.finalAmount || 0) - paidAmount)
      );
      const requestedCodAmount = Math.max(
        0,
        Math.round(Number(dto.codAmount || 0))
      );
      const codAmount = prepaidWebsiteQr ? 0 : Math.min(requestedCodAmount, remainingCodAmount);
      const requestedCodFailedAmount = Math.max(
        0,
        Math.round(
          Number(
            (dto as any).cod_failed_amount ??
            (dto as any).codFailedAmount ??
            (dto as any).failedDeliveryCodAmount ??
            0,
          ),
        ),
      );
      const codFailedAmount = requestedCodFailedAmount > 0 ? requestedCodFailedAmount : 0;
      const requiredNote = this.normalizeGhnRequiredNote((dto as any).requiredNote);
      // API tạo vận đơn GHN không có cờ partial-delivery được công bố.
      // GHN yêu cầu gửi chỉ dẫn qua note, với điều kiện Shop ID đã được GHN kích hoạt dịch vụ.
      const rawShipmentNote = String(dto.note || "").trim();
      const hasPartialInstruction =
        /giao\s*(?:hàng\s*)?1\s*phần\s*[-–]\s*trả\s*1\s*phần/i.test(rawShipmentNote);
      const ghnPartialDelivery = (dto as any).ghnPartialDelivery === true || hasPartialInstruction;
      const partialNote = "Giao 1 phần - Trả 1 phần";
      const shipmentNote = ghnPartialDelivery && !hasPartialInstruction
        ? [partialNote, "Thu hồi sản phẩm cũ của khách về shop khi đổi hàng", rawShipmentNote].filter(Boolean).join(" | ")
        : rawShipmentNote;
      const actorName = this.getShipmentActorName(user);
      const created = await this.ghnClient.createOrder({
        payment_type_id: 1,
        note: shipmentNote,
        required_note: requiredNote,
        cod_failed_amount: codFailedAmount,
        return_phone: fromPhone,
        return_address: fromAddress,
        return_district_id: fromDistrictId,
        return_ward_code: fromWardCode,
        client_order_code: dto.clientOrderCode,
        from_name: fromName,
        from_phone: fromPhone,
        from_address: fromAddress,
        from_district_id: fromDistrictId,
        from_ward_code: fromWardCode,
        to_name: dto.toName,
        to_phone: dto.toPhone,
        to_address: dto.toAddress,
        to_ward_code: dto.toWardCode,
        to_district_id: dto.toDistrictId,
        cod_amount: codAmount,
        insurance_value: Math.min(5000000, Math.max(0, Math.round(Number(dto.insuranceValue || 0)))),
        coupon: String((dto as any).coupon || (dto as any).couponCode || "").trim() || undefined,
        content: `Đơn ${dto.clientOrderCode}`,
        weight: dto.weight,
        length: dto.length,
        width: dto.width,
        height: dto.height,
        service_id: serviceId,
        service_type_id: serviceTypeId,
        items: dto.items.map((i) => ({
          name: i.name,
          quantity: i.quantity,
          price: i.price,
          length: i.length,
          width: i.width,
          height: i.height,
          weight: i.weight,
          category: { level1: "Hàng hóa" },
        })),
      });

      const shipmentMetadata = {
        ...(created || {}),
        note: shipmentNote,
        ghnPartialDelivery,
        required_note: requiredNote,
        requiredNote,
        cod_failed_amount: codFailedAmount,
        codFailedAmount,
        failedDeliveryCodAmount: codFailedAmount,
        insurance_value: Math.min(5000000, Math.max(0, Math.round(Number(dto.insuranceValue || 0)))),
        coupon: String((dto as any).coupon || (dto as any).couponCode || "").trim() || null,
      };

      const shipment = await tx.shipment.upsert({
        where: { orderId },
        update: {
          carrier: "GHN",
          trackingCode: created.order_code,
          shippingStatus: this.mapShippingStatus(created.status || "CREATED"),
          partnerStatus: created.status || "CREATED",
          codAmount,
          shippingFee: created.total_fee ?? null,
          weight: dto.weight,
          fromName: this.returnName,
          fromPhone: this.returnPhone,
          fromAddress: this.returnAddress,
          toName: dto.toName,
          toPhone: dto.toPhone,
          toAddress: dto.toAddress,
          metadata: shipmentMetadata,
        },
        create: {
          orderId,
          carrier: "GHN",
          trackingCode: created.order_code,
          shippingStatus: this.mapShippingStatus(created.status || "CREATED"),
          partnerStatus: created.status || "CREATED",
          codAmount,
          shippingFee: created.total_fee ?? null,
          weight: dto.weight,
          fromName: this.returnName,
          fromPhone: this.returnPhone,
          fromAddress: this.returnAddress,
          toName: dto.toName,
          toPhone: dto.toPhone,
          toAddress: dto.toAddress,
          metadata: shipmentMetadata,
        },
      });

      const stockOutResult = await this.ensureOrderStockOutForShipment(tx, order, {
        carrier: "GHN",
        trackingCode: created.order_code,
        actorName,
      });

      await tx.order.update({
        where: { id: orderId },
        data: this.withPendingCodPayment(
          {
            fulfillmentStatus: "PROCESSING",
            status: "SHIPPED",
          },
          {
            codAmount,
            paymentStatus: order.paymentStatus,
          }
        ) as any,
      });

      return {
        duplicated: false,
        ghn: created,
        shipment,
        stockOut: stockOutResult,
      };
    }, {
      maxWait: Number(process.env.PRISMA_TRANSACTION_MAX_WAIT_MS || 10000),
      timeout: Number(process.env.PRISMA_TRANSACTION_TIMEOUT_MS || 30000),
    });
  }

  async createShipmentFromOrder(orderId: string, user: any) {
    const order = await this.prisma.order.findUnique({
      where: { id: orderId },
      include: {
        items: true,
        shipment: true,
        payments: true,
      },
    });

    if (!order) {
      throw new BadRequestException("Không tìm thấy order");
    }

    const prepaidWebsiteQr = await this.requirePaidWebsiteQr(order);

    if (order.shipment?.trackingCode) {
      throw new BadRequestException("Đơn đã có vận đơn GHN rồi");
    }

    if (!order.shippingRecipientName && !order.customerName) {
      throw new BadRequestException("Thiếu người nhận");
    }

    if (!order.shippingPhone && !order.customerPhone) {
      throw new BadRequestException("Thiếu số điện thoại giao hàng");
    }

    if (!order.shippingAddressLine1) {
      throw new BadRequestException("Thiếu địa chỉ giao hàng");
    }

    const toDistrictId = Number((order as any).shippingGhnDistrictId || 0);
    const toWardCode = String((order as any).shippingGhnWardCode || "");

    if (!toDistrictId || !toWardCode) {
      throw new BadRequestException(
        "Đơn chưa có mã GHN quận/huyện hoặc phường/xã"
      );
    }

    const weight = Math.max(200, Number((order as any).shippingWeight || 500));
    const length = Math.max(10, Number((order as any).shippingLength || 20));
    const width = Math.max(10, Number((order as any).shippingWidth || 20));
    const height = Math.max(1, Number((order as any).shippingHeight || 10));

    const itemCount = Math.max((order.items || []).length, 1);
    const itemWeight = Math.max(50, Math.floor(weight / itemCount));

    const paidAmount = (order.payments || []).reduce(
      (sum: number, payment: any) => sum + Number(payment.amount || 0),
      0
    );
    const remainingCodAmount = Math.max(
      0,
      Math.round(Number(order.finalAmount || 0) - paidAmount)
    );

    const orderShippingSnapshot = (order as any).shippingSnapshot || {};
    const orderMetadata = (order as any).metadata || {};
    const orderNoteText = String((order as any).note || "");
    const inferredCodFailedAmount = Math.max(
      0,
      Math.round(
        Number(
          orderShippingSnapshot?.cod_failed_amount ??
          orderShippingSnapshot?.codFailedAmount ??
          orderShippingSnapshot?.failedDeliveryCodAmount ??
          orderMetadata?.cod_failed_amount ??
          orderMetadata?.codFailedAmount ??
          orderMetadata?.failedDeliveryCodAmount ??
          (orderNoteText.toLowerCase().includes("giao hàng k thành công thu 30k") ||
          orderNoteText.toLowerCase().includes("giao hang k thanh cong thu 30k") ||
          orderNoteText.toLowerCase().includes("giao hàng không thành công thu 30k") ||
          orderNoteText.toLowerCase().includes("giao hang khong thanh cong thu 30k")
            ? 30000
            : 0),
        ),
      ),
    );

    const dto: CreateGhnShipmentDto = {
      toName: order.shippingRecipientName || order.customerName || "",
      toPhone: order.shippingPhone || order.customerPhone || "",
      toAddress: [
        order.shippingAddressLine1,
        order.shippingAddressLine2,
        order.shippingWard,
        order.shippingDistrict,
        order.shippingProvince,
      ]
        .filter(Boolean)
        .join(", "),
      toDistrictId,
      toWardCode,
      codAmount:
        prepaidWebsiteQr || order.paymentStatus === "PAID" || order.paymentStatus === "REFUNDED"
          ? 0
          : remainingCodAmount,
      insuranceValue: Number(order.finalAmount || 0),
      // Khi tạo vận đơn sau (từ đơn đã lưu), đọc lại dấu Giao 1 phần trong Order.note.
      // Không gửi metadata nội bộ như giảm giá/CustomerId cho GHN.
      note: /giao\s*(?:hàng\s*)?1\s*phần\s*[-–]\s*trả\s*1\s*phần/i.test(orderNoteText)
        ? "Giao 1 phần - Trả 1 phần | Thu hồi sản phẩm cũ của khách về shop khi đổi hàng"
        : "",
      requiredNote: /cho xem hàng, không cho thử/i.test(orderNoteText)
        ? "CHOXEMHANGKHONGTHU"
        : /cho xem hàng, cho thử/i.test(orderNoteText)
          ? "CHOTHUHANG"
          : "KHONGCHOXEMHANG",
      clientOrderCode: order.orderCode,
      content: `Đơn ${order.orderCode}`,
      ...(inferredCodFailedAmount > 0
        ? ({
            failedDeliveryCodAmount: inferredCodFailedAmount,
            codFailedAmount: inferredCodFailedAmount,
            cod_failed_amount: inferredCodFailedAmount,
          } as any)
        : {}),
      weight,
      length,
      width,
      height,
      items: (order.items || []).map((i: any) => ({
        name: i.productName || i.sku || "Sản phẩm",
        quantity: Number(i.qty || 0),
        price: Number(i.unitPrice || 0),
        length,
        width,
        height,
        weight: itemWeight,
      })),
    } as CreateGhnShipmentDto;

    return this.createGhnShipment(orderId, dto, user);
  }

  async cancelShipmentByOrderId(orderId: string, user: any) {
    const order = await this.prisma.order.findUnique({
      where: { id: orderId },
      include: {
        shipment: true,
      },
    });

    if (!order) {
      throw new BadRequestException("Không tìm thấy order");
    }

    const shipment = order.shipment;
    const actorId = user?.id || user?.sub || null;
    let actorName = user?.name || user?.fullName || user?.username || user?.email || "";
    if (actorId) {
      const [adminActor, staffActor] = await Promise.all([
        this.prisma.adminUser.findUnique({
          where: { id: actorId },
          select: { fullName: true, email: true },
        }).catch(() => null),
        this.prisma.staffUser.findUnique({
          where: { id: actorId },
          select: { name: true, email: true },
        }).catch(() => null),
      ]);
      actorName =
        adminActor?.fullName ||
        adminActor?.email ||
        staffActor?.name ||
        staffActor?.email ||
        actorName ||
        String(actorId);
    }
    if (!actorName) actorName = "system";

    if (!shipment?.trackingCode) {
      return this.prisma.order.update({
        where: { id: orderId },
        data: {
          status: "CANCELLED",
          fulfillmentStatus: "UNFULFILLED",
        },
      });
    }

    await this.ghnClient.cancelOrder(shipment.trackingCode);

    const result = await this.prisma.$transaction(
      async (tx) => {
        const inventoryRestore = await this.restoreOrderStockForShipmentCancel(
          tx,
          order,
          shipment,
          {
            carrier: "GHN",
            actorName,
            restoreRefType: "ORDER_CANCEL_RESTORE",
          },
        );

        const [updatedShipment, updatedOrder] = await Promise.all([
          tx.shipment.update({
            where: { id: shipment.id },
            data: {
              shippingStatus: "CANCELLED",
              partnerStatus: "cancel",
            },
          }),
          tx.order.update({
            where: { id: orderId },
            data: {
              status: "CANCELLED",
              fulfillmentStatus: "UNFULFILLED",
            },
          }),
        ]);

        return {
          order: updatedOrder,
          shipment: updatedShipment,
          inventoryRestored: inventoryRestore.inventoryRestored,
          inventoryRestoreAlreadyApplied: inventoryRestore.inventoryRestoreAlreadyApplied,
          restoredItems: inventoryRestore.restoredItems,
        };
      },
      {
        maxWait: Number(process.env.PRISMA_TRANSACTION_MAX_WAIT_MS || 10000),
        timeout: Number(process.env.PRISMA_TRANSACTION_TIMEOUT_MS || 30000),
      },
    );

    return result.order;
  }

  private resolveCodActor(user: any) {
    return String(user?.id || user?.sub || "").trim();
  }

  private codSessionSecret() {
    const secret = String(
      process.env.COD_EDIT_SESSION_SECRET ||
      process.env.JWT_SECRET ||
      process.env.AUTH_JWT_SECRET ||
      "",
    ).trim();

    if (!secret) {
      throw new BadRequestException(
        "Backend chưa cấu hình COD_EDIT_SESSION_SECRET hoặc JWT_SECRET.",
      );
    }

    return secret;
  }

  private signCodSession(payloadPart: string) {
    return createHmac("sha256", this.codSessionSecret())
      .update(payloadPart)
      .digest("base64url");
  }

  private assertValidCodSession(token: string, orderId: string, user: any) {
    const raw = String(token || "").trim();
    const [payloadPart, signature] = raw.split(".");

    if (!payloadPart || !signature) {
      throw new BadRequestException("Phiên xác thực sửa COD không hợp lệ.");
    }

    const expected = this.signCodSession(payloadPart);
    const actualBuffer = Buffer.from(signature);
    const expectedBuffer = Buffer.from(expected);

    if (
      actualBuffer.length !== expectedBuffer.length ||
      !timingSafeEqual(actualBuffer, expectedBuffer)
    ) {
      throw new BadRequestException("Phiên xác thực sửa COD không hợp lệ.");
    }

    let payload: any;
    try {
      payload = JSON.parse(Buffer.from(payloadPart, "base64url").toString("utf8"));
    } catch {
      throw new BadRequestException("Phiên xác thực sửa COD không hợp lệ.");
    }

    const actorId = this.resolveCodActor(user);
    if (!actorId || payload?.actorId !== actorId || payload?.orderId !== orderId) {
      throw new BadRequestException("Phiên sửa COD không thuộc người dùng hoặc đơn hàng này.");
    }

    if (Number(payload?.expiresAt || 0) <= Date.now()) {
      throw new BadRequestException("Phiên xác thực sửa COD đã hết hạn. Hãy nhập mã authen mới.");
    }

    return payload;
  }

  private async assertCodActorPermission(user: any) {
    const actorId = this.resolveCodActor(user);
    if (!actorId) throw new BadRequestException("Không xác định được người sửa COD.");

    const adminActor = await this.prisma.adminUser.findUnique({
      where: { id: actorId },
      select: { id: true, role: true, fullName: true },
    });

    if (adminActor) {
      const role = String(adminActor.role || "").toLowerCase();
      if (!["owner", "admin", "fulltime"].includes(role)) {
        throw new BadRequestException("Bạn không có quyền sửa COD.");
      }
      return { actorId, actorName: adminActor.fullName || adminActor.id, actorRole: role };
    }

    const staffActor = await this.prisma.staffUser.findUnique({
      where: { id: actorId },
      select: { id: true, role: true, name: true },
    });

    const role = String(staffActor?.role || "").toLowerCase();
    if (!["owner", "admin", "fulltime"].includes(role)) {
      throw new BadRequestException("Bạn không có quyền sửa COD.");
    }

    return {
      actorId,
      actorName: staffActor?.name || staffActor?.id || actorId,
      actorRole: role,
    };
  }

  async verifyCodEditSession(orderId: string, code: string, user: any) {
    const order = await this.prisma.order.findUnique({
      where: { id: orderId },
      include: { shipment: true },
    });

    this.assertCanEditCod(order);
    const actor = await this.assertCodActorPermission(user);
    const approveInfo = await this.authTotpService.verifyOwnerCode(code);

    const expiresAt = Date.now() + 5 * 60 * 1000;
    const payloadPart = Buffer.from(
      JSON.stringify({
        actorId: actor.actorId,
        orderId,
        expiresAt,
        purpose: "EDIT_COD",
      }),
      "utf8",
    ).toString("base64url");

    const sessionToken = `${payloadPart}.${this.signCodSession(payloadPart)}`;

    this.logger.log(
      `[COD_AUTH_SESSION] actor=${actor.actorName} approver=${approveInfo.approverName} order=${orderId} expiresAt=${new Date(expiresAt).toISOString()}`,
    );

    return {
      ok: true,
      sessionToken,
      expiresAt: new Date(expiresAt).toISOString(),
      expiresInSeconds: 300,
      message: "Xác thực thành công. Bạn có 5 phút để sửa COD.",
    };
  }

  async updateCodWithSession(
    orderId: string,
    codAmount: number,
    sessionToken: string,
    user: any,
  ) {
    const order = await this.prisma.order.findUnique({
      where: { id: orderId },
      include: { shipment: true },
    });

    this.assertCanEditCod(order);
    const actor = await this.assertCodActorPermission(user);
    this.assertValidCodSession(sessionToken, orderId, user);

    const nextCod = Math.max(0, Math.round(Number(codAmount || 0)));
    if (!Number.isFinite(nextCod)) {
      throw new BadRequestException("COD không hợp lệ");
    }

    const oldCod = Number(order!.shipment!.codAmount || 0);
    await this.ghnClient.updateCod(order!.shipment!.trackingCode!, nextCod);

    await this.prisma.shipment.update({
      where: { id: order!.shipment!.id },
      data: { codAmount: nextCod },
    });

    this.logger.warn(
      `[COD_UPDATE] actor=${actor.actorName} order=${orderId} oldCod=${oldCod} newCod=${nextCod}`,
    );

    return {
      ok: true,
      message: "Đã cập nhật COD.",
      oldCod,
      newCod: nextCod,
    };
  }



  private mapAhamoveShippingStatus(input?: string | null) {
    const value = String(input || "").toUpperCase();

    if (!value) return "NOT_CREATED";
    if (
      value.includes("COMPLETED") ||
      value.includes("DELIVERED") ||
      value.includes("SUCCESS")
    ) {
      return "DELIVERED";
    }

    if (value.includes("CANCEL")) return "CANCELLED";
    if (value.includes("FAIL")) return "FAILED";
    if (value.includes("RETURN")) return "RETURNING";
    if (value.includes("IN PROCESS") || value.includes("IN_PROCESS")) {
      return "DELIVERING";
    }
    if (value.includes("ACCEPTED") || value.includes("PICKED")) return "PICKING";
    if (value.includes("IDLE") || value.includes("ASSIGNING") || value.includes("CREATED")) {
      return "CREATED";
    }

    return value;
  }

  private buildAhamoveOrderSyncData(
    shippingStatus: string,
    context?: {
      codAmount?: number | string | null;
      paymentStatus?: string | null;
      codReconciliationStatus?: string | null;
    }
  ) {
    return this.buildCarrierOrderSyncData(shippingStatus, context);
  }

  private shouldMarkPendingCod(context?: {
    codAmount?: number | string | null;
    paymentStatus?: string | null;
    codReconciliationStatus?: string | null;
  }) {
    const codAmount = Number(context?.codAmount || 0);
    const paymentStatus = String(context?.paymentStatus || "").toUpperCase();
    const reconciliationStatus = String(context?.codReconciliationStatus || "").toUpperCase();

    if (codAmount <= 0) return false;
    if (paymentStatus === "PAID" || paymentStatus === "REFUNDED") return false;
    if (reconciliationStatus === "MATCHED" || reconciliationStatus === "MATCHED_BY_PARTIAL_DELIVERY") {
      return false;
    }

    return true;
  }

  private withPendingCodPayment<T extends Record<string, any>>(
    data: T,
    context?: {
      codAmount?: number | string | null;
      paymentStatus?: string | null;
      codReconciliationStatus?: string | null;
    }
  ) {
    if (!this.shouldMarkPendingCod(context)) return data;

    return {
      ...data,
      paymentStatus: "PENDING_COD",
    };
  }

  private buildCarrierOrderSyncData(
    shippingStatus: string,
    context?: {
      codAmount?: number | string | null;
      paymentStatus?: string | null;
      codReconciliationStatus?: string | null;
    }
  ) {
    const status = String(shippingStatus || "").toUpperCase();

    if (status === "DELIVERED") {
      return this.withPendingCodPayment(
        {
          status: "COMPLETED",
          fulfillmentStatus: "FULFILLED",
        },
        context
      );
    }

    if (status === "CANCELLED") {
      // Tracking refresh chỉ đồng bộ vận đơn, không được tự huỷ đơn nội bộ.
      // Huỷ đơn hệ thống phải đi qua nút Huỷ nội bộ / Huỷ GHN riêng.
      return {};
    }

    if (status === "RETURNED") {
      // GHN đã kết thúc chiều hoàn, nhưng shop vẫn phải bấm xác nhận đã nhận hàng hoàn.
      // Không tự set fulfillmentStatus=RETURNED ở đây để tránh nhập/báo cáo hoàn sai khi shop chưa cầm hàng.
      return this.withPendingCodPayment(
        {
          status: "SHIPPED",
          fulfillmentStatus: "PROCESSING",
        },
        context
      );
    }

    if (["WAITING_TO_RETURN", "RETURN_TRANSPORTING", "RETURN_SORTING", "RETURNING", "RETURN_FAILED", "DELIVERY_FAILED"].includes(status)) {
      return this.withPendingCodPayment(
        {
          status: "SHIPPED",
          fulfillmentStatus: "PROCESSING",
        },
        context
      );
    }

    if (status === "FAILED") {
      return this.withPendingCodPayment(
        {
          status: "SHIPPED",
          fulfillmentStatus: "PROCESSING",
        },
        context
      );
    }

    if (
      status === "CREATED" ||
      status === "PICKING" ||
      status === "DELIVERING" ||
      status === "IN_TRANSIT"
    ) {
      return this.withPendingCodPayment(
        {
          status: "SHIPPED",
          fulfillmentStatus: "PROCESSING",
        },
        context
      );
    }

    return this.withPendingCodPayment({}, context);
  }

  private mapTimelineEventsForTracking(events: any[]) {
    return (Array.isArray(events) ? events : []).map((event: any) => ({
      id: event.id,
      status: event.status || event.partnerStatus || "",
      partnerStatus: event.partnerStatus || "",
      rawStatus: event.raw?.rawStatus || event.partnerStatus || event.status || "",
      eventCode: event.raw?.eventCode || event.raw?.code || event.raw?.status_code || "",
      title: event.title || this.timelineTitle(event.status, event.carrier),
      description: event.description || event.raw?.description || event.raw?.detail || event.raw?.message || "",
      location: event.locationText || event.raw?.location || event.raw?.hub_name || event.raw?.area || "",
      locationText: event.locationText || event.raw?.location || event.raw?.hub_name || event.raw?.area || "",
      time: event.eventTime || event.createdAt || "",
      driverName: event.driverName || null,
      driverPhone: event.driverPhone || null,
      driverPlate: event.driverPlate || null,
      eta: event.eta || null,
      source: event.source || null,
    }));
  }

  private getAhamoveOrderId(raw: any) {
    return (
      raw?.order_id ||
      raw?.id ||
      raw?.data?.order_id ||
      raw?.data?.id ||
      raw?.order?.order_id ||
      raw?.order?.id ||
      ""
    );
  }

  private getAhamoveStatus(raw: any) {
    return (
      raw?.status ||
      raw?.data?.status ||
      raw?.order?.status ||
      raw?.order_status ||
      "CREATED"
    );
  }

  private getAhamoveTrackingUrl(raw: any) {
    return (
      raw?.tracking_url ||
      raw?.shared_link ||
      raw?.data?.tracking_url ||
      raw?.data?.shared_link ||
      raw?.order?.tracking_url ||
      raw?.order?.shared_link ||
      null
    );
  }

  private getAhamoveShippingFee(raw: any) {
    const candidates = [
      raw?.fee,
      raw?.total_fee,
      raw?.totalFee,
      raw?.total_pay,
      raw?.totalPay,
      raw?.subtotal_price,
      raw?.subtotalPrice,
      raw?.total_price,
      raw?.totalPrice,
      raw?.data?.fee,
      raw?.data?.total_fee,
      raw?.data?.totalFee,
      raw?.data?.total_pay,
      raw?.data?.totalPay,
      raw?.data?.subtotal_price,
      raw?.data?.subtotalPrice,
      raw?.data?.total_price,
      raw?.data?.totalPrice,
      raw?.order?.fee,
      raw?.order?.total_fee,
      raw?.order?.totalFee,
      raw?.order?.total_pay,
      raw?.order?.totalPay,
      raw?.order?.subtotal_price,
      raw?.order?.subtotalPrice,
      raw?.order?.total_price,
      raw?.order?.totalPrice,
      raw?.ahamove?.order?.total_fee,
      raw?.ahamove?.order?.totalFee,
      raw?.ahamove?.order?.total_pay,
      raw?.ahamove?.order?.totalPay,
    ];

    for (const value of candidates) {
      const n = Number(value);
      if (Number.isFinite(n) && n > 0) return n;
    }

    return null;
  }


  private normalizeViettelName(input?: string | null) {
    return String(input || "")
      .trim()
      .toLowerCase()
      .normalize("NFD")
      .replace(/[\u0300-\u036f]/g, "")
      .replace(/đ/g, "d")
      .replace(/Đ/g, "D")
      .replace(/^tinh\s+/i, "")
      .replace(/^thanh pho\s+/i, "")
      .replace(/^tp\.?\s*/i, "")
      .replace(/^quan\s+/i, "")
      .replace(/^huyen\s+/i, "")
      .replace(/^thi xa\s+/i, "")
      .replace(/^phuong\s+/i, "")
      .replace(/^xa\s+/i, "")
      .replace(/^thi tran\s+/i, "")
      .replace(/\s+/g, " ")
      .trim();
  }

  private pickViettelValue(row: any, keys: string[]) {
    for (const key of keys) {
      const value = row?.[key];
      if (value !== undefined && value !== null && String(value).trim()) {
        return value;
      }
    }

    return undefined;
  }

  private async resolveViettelAddress(input: {
    province?: string | null;
    district?: string | null;
    ward?: string | null;
  }) {
    const provinceName = this.normalizeViettelName(input.province);
    const districtName = this.normalizeViettelName(input.district);
    const wardName = this.normalizeViettelName(input.ward);

    if (!provinceName || !districtName) {
      throw new BadRequestException("Thiếu tỉnh/thành hoặc quận/huyện ViettelPost");
    }

    const provinces = await this.viettelPostClient.listProvinces();
    const province = (Array.isArray(provinces) ? provinces : []).find((item: any) => {
      const name = this.normalizeViettelName(
        item.PROVINCE_NAME || item.name || item.provinceName
      );
      return name === provinceName || name.includes(provinceName) || provinceName.includes(name);
    });

    if (!province) {
      throw new BadRequestException(`Không map được tỉnh/thành ViettelPost: ${input.province}`);
    }

    const provinceId = Number(
      this.pickViettelValue(province, ["PROVINCE_ID", "provinceId", "id"])
    );

    const districts = await this.viettelPostClient.listDistricts(provinceId);
    const district = (Array.isArray(districts) ? districts : []).find((item: any) => {
      const name = this.normalizeViettelName(
        item.DISTRICT_NAME || item.name || item.districtName
      );
      return name === districtName || name.includes(districtName) || districtName.includes(name);
    });

    if (!district) {
      throw new BadRequestException(`Không map được quận/huyện ViettelPost: ${input.district}`);
    }

    const districtId = Number(
      this.pickViettelValue(district, ["DISTRICT_ID", "districtId", "id"])
    );
    const districtValue = this.pickViettelValue(district, [
      "DISTRICT_VALUE",
      "districtValue",
      "value",
      "DISTRICT_ID",
    ]);

    let wardId: number | undefined = undefined;
    let wardNameResult: string | undefined = undefined;

    if (wardName) {
      try {
        const wards = await this.viettelPostClient.listWards(districtId);
        const ward = (Array.isArray(wards) ? wards : []).find((item: any) => {
          const name = this.normalizeViettelName(
            item.WARDS_NAME || item.WARD_NAME || item.name || item.wardName
          );
          return name === wardName || name.includes(wardName) || wardName.includes(name);
        });

        if (ward) {
          wardId = Number(this.pickViettelValue(ward, ["WARDS_ID", "WARD_ID", "wardId", "id"]));
          wardNameResult = String(
            this.pickViettelValue(ward, ["WARDS_NAME", "WARD_NAME", "wardName", "name"]) || ""
          );
        }
      } catch (err) {
        this.logger.warn(
          `Không lấy được ward ViettelPost districtId=${districtId}: ${err instanceof Error ? err.message : String(err)
          }`
        );
      }
    }

    return {
      provinceId,
      provinceName: province.PROVINCE_NAME || province.name || input.province,
      districtId,
      districtValue: String(districtValue || districtId),
      districtName: district.DISTRICT_NAME || district.name || input.district,
      wardId,
      wardName: wardNameResult || input.ward || "",
    };
  }

  async resolveViettelPostAddress(body: any) {
    return this.resolveViettelAddress({
      province: body?.province,
      district: body?.district,
      ward: body?.ward,
    });
  }

  private mapViettelPostShippingStatus(input?: string | null) {
    const raw = String(input ?? "").trim();
    // Viettel Post reports numeric ORDER_STATUS codes, not just English labels.
    // Keep carrier delivery separate from COD settlement / order payment.
    const codes: Record<string, string> = {
      "100": "CREATED", "102": "CREATED", "103": "CREATED", "104": "PICKING",
      "105": "PICKING", "200": "PICKING", "202": "IN_TRANSIT",
      "300": "IN_TRANSIT", "400": "IN_TRANSIT", "509": "IN_TRANSIT",
      "500": "DELIVERING", "506": "DELIVERING", "507": "DELIVERING",
      "508": "DELIVERING", "550": "DELIVERING", "570": "DELIVERING",
      "501": "DELIVERED", "505": "FAILED", "502": "RETURNING",
      "515": "RETURNING", "504": "RETURNED",
      "101": "CANCELLED", "107": "CANCELLED", "201": "CANCELLED",
      "503": "FAILED",
    };
    if (Object.prototype.hasOwnProperty.call(codes, raw)) return codes[raw];
    const status = this.mapShippingStatus(raw);
    // Do not turn an empty/unrecognized carrier response into a new order.
    return status;
  }

  private getViettelPostOrderNumber(raw: any) {
    return (
      raw?.ORDER_NUMBER ||
      raw?.order_number ||
      raw?.orderNumber ||
      raw?.data?.ORDER_NUMBER ||
      raw?.data?.order_number ||
      raw?.data?.orderNumber ||
      raw?.data?.VTPOST_ORDER_CODE ||
      raw?.VTPOST_ORDER_CODE ||
      raw?.trackingCode ||
      ""
    );
  }

  private getViettelPostFee(raw: any) {
    return Number(
      raw?.MONEY_TOTAL ||
      raw?.money_total ||
      raw?.total_fee ||
      raw?.totalFee ||
      raw?.data?.MONEY_TOTAL ||
      raw?.data?.money_total ||
      raw?.data?.total_fee ||
      raw?.data?.totalFee ||
      raw?.price ||
      raw?.data?.price ||
      0
    );
  }

  private getViettelPostStatus(raw: any) {
    // Never use HTTP wrapper `status` (e.g. 200) as an order status.
    // GET getOrderDetailV3 can wrap details under body/data/order.
    const roots: any[] = [raw];
    for (let i = 0; i < roots.length && i < 20; i += 1) {
      const row = roots[i];
      if (!row || typeof row !== "object") continue;
      if (Array.isArray(row)) {
        roots.push(...row.slice(0, 3));
        continue;
      }
      for (const key of ["ORDER_STATUS", "order_status", "orderStatus", "ORDER_STATUS_CODE", "STATUS_CODE", "trangThai"]) {
        const value = row[key];
        if (value !== null && value !== undefined && String(value).trim() !== "") {
          return String(value).trim();
        }
      }
      for (const key of ["data", "body", "order", "orderInfo", "result", "content"]) {
        if (row[key] && typeof row[key] === "object") roots.push(row[key]);
      }
    }
    throw new BadRequestException("ViettelPost không trả ORDER_STATUS trong chi tiết vận đơn; giữ nguyên trạng thái cũ.");
  }

  private buildViettelPostTrackingUrl(orderNumber: string) {
    const base =
      process.env.VIETTELPOST_TRACKING_URL ||
      "https://viettelpost.com.vn/tra-cuu-hanh-trinh-don/";
    return orderNumber ? `${base}?orderNumber=${encodeURIComponent(orderNumber)}` : null;
  }

  private async resolveViettelSenderAddress() {
    const envProvinceId = Number(process.env.VIETTELPOST_SENDER_PROVINCE_ID || 0);
    const envDistrictId = Number(process.env.VIETTELPOST_SENDER_DISTRICT_ID || 0);
    const envWardId = Number(process.env.VIETTELPOST_SENDER_WARD_ID || 0);

    if (envProvinceId && envDistrictId) {
      return {
        provinceId: envProvinceId,
        districtId: envDistrictId,
        wardId: envWardId || undefined,
        address: process.env.VIETTELPOST_SENDER_ADDRESS || this.returnAddress,
        name: process.env.VIETTELPOST_SENDER_NAME || this.returnName,
        phone: process.env.VIETTELPOST_SENDER_PHONE || this.returnPhone,
      };
    }

    const province = process.env.VIETTELPOST_SENDER_PROVINCE || "";
    const district = process.env.VIETTELPOST_SENDER_DISTRICT || "";
    const ward = process.env.VIETTELPOST_SENDER_WARD || "";

    if (!province || !district) {
      throw new BadRequestException(
        "Thiếu cấu hình người gửi ViettelPost. Cần VIETTELPOST_SENDER_PROVINCE_ID/VIETTELPOST_SENDER_DISTRICT_ID hoặc VIETTELPOST_SENDER_PROVINCE/VIETTELPOST_SENDER_DISTRICT"
      );
    }

    const resolved = await this.resolveViettelAddress({ province, district, ward });
    const resolvedAny = resolved as any;

    return {
      provinceId: Number(resolvedAny.provinceId || 0),
      districtId: Number(resolvedAny.districtId || resolvedAny.districtValue || 0),
      wardId: Number(resolvedAny.wardId || 0) || undefined,
      address: process.env.VIETTELPOST_SENDER_ADDRESS || this.returnAddress,
      name: process.env.VIETTELPOST_SENDER_NAME || this.returnName,
      phone: process.env.VIETTELPOST_SENDER_PHONE || this.returnPhone,
    };
  }

  private viettelPostServiceLabel(serviceCode: string) {
    const code = String(serviceCode || "").toUpperCase();

    if (code === "VHT") return "Chuyển phát hỏa tốc";
    if (code === "VTK") return "Chuyển phát tiêu chuẩn";
    if (code === "VCN") return "Chuyển phát nhanh";
    if (code === "PHS") return "Nội tỉnh tiết kiệm";
    if (code === "VCBO") return "Chuyển phát nhanh";
    if (code === "V60") return "Chuyển phát 60 giờ";
    if (code === "V120") return "Chuyển phát 120 giờ";
    if (code === "LCOD") return "Thương mại điện tử";

    return serviceCode || "ViettelPost";
  }

  private viettelPostLeadtimeLabel(serviceCode: string) {
    const code = String(serviceCode || "").toUpperCase();

    if (code === "VHT") return "Hỏa tốc";
    if (code === "VTK") return "Tiêu chuẩn";
    if (code === "VCN") return "Nhanh";
    if (code === "PHS") return "Tiết kiệm";
    if (code === "VCBO") return "Nhanh";

    return "Đang cập nhật";
  }

  private normalizeViettelServiceCodes(body: any) {
    const raw = [
      body?.services,
      body?.serviceCodes,
      process.env.VIETTELPOST_SERVICES,
      process.env.VIETTELPOST_DEFAULT_SERVICE,
      "VHT,VTK,VCN",
    ]
      .filter(Boolean)
      .join(",");

    const inputList = Array.from(
      new Set(
        String(raw || "")
          .split(",")
          .map((item) => item.trim().toUpperCase())
          .filter(Boolean)
      )
    ) as string[];

    // Theo tài liệu VTP: getPriceAllNlp trả danh sách MA_DV_CHINH,
    // nhưng nếu API chỉ trả 1 gói thì vẫn thử getPrice theo 3 mã chính.
    const required = ["VHT", "VTK", "VCN"];
    const merged = Array.from(new Set([...inputList, ...required])) as string[];
    const order = ["VHT", "VTK", "VCN"];

    return [
      ...order.filter((code) => merged.includes(code)),
      ...merged.filter((code) => !order.includes(code)),
    ];
  }

  private shouldTryViettelPostFallbackServices(body: any) {
    return !body?.services && !body?.serviceCodes && !process.env.VIETTELPOST_SERVICES;
  }

  private getViettelPostFallbackServices(body: any) {
    const main = this.normalizeViettelServiceCodes(body);
    const fallback = String(
      process.env.VIETTELPOST_FALLBACK_SERVICES || "VHT"
    )
      .split(",")
      .map((item) => item.trim().toUpperCase())
      .filter(Boolean);

    return Array.from(new Set([...main, ...fallback]));
  }


  private normalizeViettelAddressText(input: {
    province?: string | null;
    district?: string | null;
    ward?: string | null;
    address?: string | null;
  }) {
    return [input.address, input.ward, input.district, input.province]
      .filter(Boolean)
      .map((item) => String(item).trim())
      .filter(Boolean)
      .join(", ");
  }

  private extractViettelPostQuoteRows(raw: any) {
    const candidates = [
      raw,
      raw?.data,
      raw?.DATA,
      raw?.result,
      raw?.RESULT,
      raw?.services,
      raw?.SERVICES,
      raw?.prices,
      raw?.PRICES,
      raw?.list,
      raw?.LIST,
      raw?.data?.RESULT,
      raw?.data?.result,
      raw?.data?.services,
      raw?.data?.SERVICES,
      raw?.data?.prices,
      raw?.data?.PRICES,
      raw?.data?.data,
      raw?.DATA?.data,
      raw?.Data,
      raw?.DATA?.RESULT,
      raw?.RESULT?.DATA,
      raw?.RESULT?.data,
      raw?.data?.DATA,
    ];

    for (const item of candidates) {
      if (Array.isArray(item)) return item;
    }

    // Một số response Viettel trả object nhưng chính nó là 1 giá.
    if (
      raw &&
      typeof raw === "object" &&
      (raw.MONEY_TOTAL ||
        raw.money_total ||
        raw.GIA_CUOC ||
        raw.TOTAL_FEE ||
        raw.total_fee ||
        raw.MA_DV_CHINH ||
        raw.ORDER_SERVICE)
    ) {
      return [raw];
    }

    return [];
  }

  private getViettelPostServiceCode(raw: any) {
    return String(
      raw?.MA_DV_CHINH ||
      raw?.ORDER_SERVICE ||
      raw?.SERVICE_CODE ||
      raw?.service_code ||
      raw?.serviceCode ||
      raw?.code ||
      raw?.MA_DICH_VU ||
      raw?.SERVICE_ID ||
      raw?.service_id ||
      raw?.id ||
      raw?.data?.MA_DV_CHINH ||
      raw?.data?.ORDER_SERVICE ||
      raw?.data?.SERVICE_CODE ||
      ""
    ).toUpperCase();
  }

  private getViettelPostServiceName(raw: any) {
    return String(
      raw?.TEN_DICHVU ||
      raw?.TEN_DICH_VU ||
      raw?.SERVICE_NAME ||
      raw?.service_name ||
      raw?.serviceName ||
      raw?.name ||
      raw?.shortName ||
      raw?.data?.TEN_DICHVU ||
      raw?.data?.SERVICE_NAME ||
      ""
    );
  }

  private getViettelPostQuoteFee(raw: any) {
    return Number(
      raw?.GIA_CUOC ||
      raw?.MONEY_TOTAL ||
      raw?.money_total ||
      raw?.MONEY_TOTAL_OLD ||
      raw?.money_total_old ||
      raw?.MONEY_TOTAL_FEE ||
      raw?.money_total_fee ||
      raw?.TOTAL_FEE ||
      raw?.total_fee ||
      raw?.totalFee ||
      raw?.fee ||
      raw?.price ||
      raw?.data?.GIA_CUOC ||
      raw?.data?.MONEY_TOTAL ||
      raw?.data?.TOTAL_FEE ||
      0
    );
  }

  private getViettelPostQuoteLeadtime(raw: any) {
    return String(
      raw?.THOI_GIAN ||
      raw?.LEADTIME ||
      raw?.leadtime ||
      raw?.time ||
      raw?.data?.THOI_GIAN ||
      ""
    );
  }

  private normalizeViettelPostInventory(raw: any) {
    const pick = (...keys: string[]) => {
      for (const key of keys) {
        const value = key.split(".").reduce((acc: any, part) => acc?.[part], raw);
        if (value !== undefined && value !== null && String(value).trim()) {
          return String(value).trim();
        }
      }
      return "";
    };

    const groupAddressId = Number(
      pick(
        "group_address_id",
        "groupAddressId",
        "groupaddressId",
        "groupAddressID",
        "GROUPADDRESS_ID",
        "GROUP_ADDRESS_ID",
        "SENDER_GROUP_ADDRESS_ID",
        "sender_group_address_id",
        "senderGroupAddressId",
        "senderAddressId",
        "sender_address_id",
        "address_id",
        "addressId",
        "ADDRESS_ID",
        "id",
        "ID",
        "_id"
      ) || 0
    );

    const provinceId = Number(
      pick(
        "province_id",
        "provinceId",
        "PROVINCE_ID",
        "SENDER_PROVINCE",
        "SENDER_PROVINCE_ID",
        "senderProvinceId",
        "province.value",
        "province.id"
      ) || 0
    );

    const districtId = Number(
      pick(
        "district_id",
        "districtId",
        "DISTRICT_ID",
        "SENDER_DISTRICT",
        "SENDER_DISTRICT_ID",
        "senderDistrictId",
        "district.value",
        "district.id"
      ) || 0
    );

    const wardId = Number(
      pick(
        "wards_id",
        "ward_id",
        "wardId",
        "WARDS_ID",
        "WARD_ID",
        "SENDER_WARD",
        "SENDER_WARD_ID",
        "senderWardId",
        "ward.value",
        "ward.id"
      ) || 0
    );

    const name = pick(
      "name",
      "NAME",
      "full_name",
      "fullName",
      "SENDER_FULLNAME",
      "SENDER_NAME",
      "senderName",
      "contact_name",
      "contactName",
      "customer_name",
      "customerName"
    );

    const phone = pick(
      "phone",
      "PHONE",
      "tel",
      "TEL",
      "mobile",
      "MOBILE",
      "SENDER_PHONE",
      "senderPhone",
      "contact_phone",
      "contactPhone"
    );

    const address = pick(
      "address",
      "ADDRESS",
      "SENDER_ADDRESS",
      "senderAddress",
      "full_address",
      "fullAddress",
      "ADDRESS_FULL",
      "address_full"
    );

    return {
      groupAddressId,
      cusId: Number(pick("cus_id", "cusId", "CUS_ID", "customer_id", "customerId") || 0) || undefined,
      name,
      phone,
      address,
      provinceId,
      districtId,
      wardId: wardId || undefined,
      raw,
    };
  }

  private extractViettelPostInventories(raw: any) {
    const directCandidates = [
      raw,
      raw?.data,
      raw?.DATA,
      raw?.result,
      raw?.RESULT,
      raw?.inventories,
      raw?.inventory,
      raw?.listInventory,
      raw?.listInventories,
      raw?.list,
      raw?.LIST,
      raw?.rows,
      raw?.items,
      raw?.data?.data,
      raw?.data?.result,
      raw?.data?.RESULT,
      raw?.data?.list,
      raw?.data?.LIST,
      raw?.data?.rows,
      raw?.data?.items,
      raw?.DATA?.data,
      raw?.DATA?.result,
      raw?.DATA?.RESULT,
      raw?.DATA?.list,
      raw?.DATA?.LIST,
    ];

    for (const item of directCandidates) {
      if (Array.isArray(item)) return item;
    }

    const rows: any[] = [];
    const walk = (node: any, depth = 0) => {
      if (!node || depth > 6) return;

      if (Array.isArray(node)) {
        const looksLikeInventory = node.some((item) => {
          if (!item || typeof item !== "object") return false;
          const keys = Object.keys(item).map((key) => key.toLowerCase());
          return keys.some((key) =>
            [
              "group_address_id",
              "groupaddressid",
              "groupaddress_id",
              "sender_group_address_id",
              "senderaddressid",
              "address",
              "sender_address",
              "full_address",
            ].includes(key)
          );
        });

        if (looksLikeInventory) rows.push(...node);
        for (const child of node.slice(0, 80)) walk(child, depth + 1);
        return;
      }

      if (typeof node === "object") {
        for (const value of Object.values(node)) walk(value, depth + 1);
      }
    };

    walk(raw);

    const seen = new Set<string>();
    return rows.filter((item) => {
      const key = JSON.stringify({
        id:
          item?.group_address_id ||
          item?.groupAddressId ||
          item?.GROUPADDRESS_ID ||
          item?.GROUP_ADDRESS_ID ||
          item?.id ||
          item?.ID ||
          "",
        address: item?.address || item?.ADDRESS || item?.SENDER_ADDRESS || item?.full_address || "",
      });
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    });
  }

  private normalizeAhamovePaymentMethod(value?: string | null): AhamovePaymentMethod {
    const normalized = String(value || "").trim().toUpperCase();
    if (
      normalized === "CASH" ||
      normalized === "CASH_BY_RECIPIENT" ||
      normalized === "BALANCE"
    ) {
      return normalized as AhamovePaymentMethod;
    }
    return "BALANCE";
  }

  private getDefaultPickupLocationSettings(): PickupLocationSettingsValue {
    return {
      carrierPickupMapping: {},
      customAhamovePickups: [],
      ahamovePaymentMethod: this.normalizeAhamovePaymentMethod(
        process.env.AHAMOVE_PAYMENT_METHOD || "BALANCE"
      ),
    };
  }

  private normalizeCarrierPickupMapping(input: any): Record<string, CarrierPickupMappingValue> {
    if (!input || typeof input !== "object" || Array.isArray(input)) return {};

    const output: Record<string, CarrierPickupMappingValue> = {};

    for (const [warehouseIdRaw, valueRaw] of Object.entries(input)) {
      const warehouseId = String(warehouseIdRaw || "").trim();
      if (!warehouseId || !valueRaw || typeof valueRaw !== "object" || Array.isArray(valueRaw)) continue;

      const row = valueRaw as any;
      const next: CarrierPickupMappingValue = {};

      const ghn = String(row.ghn || "").trim();
      const viettelpost = String(row.viettelpost || "").trim();
      const ahamove = String(row.ahamove || "").trim();

      if (ghn) next.ghn = ghn;
      if (viettelpost) next.viettelpost = viettelpost;
      if (ahamove) next.ahamove = ahamove;

      output[warehouseId] = next;
    }

    return output;
  }

  private normalizeCustomAhamovePickups(input: any): any[] {
    if (!Array.isArray(input)) return [];

    return input
      .map((item: any, index: number) => {
        const id = String(item?.id || `ahamove-custom-${index}`).trim();
        const name = String(item?.name || item?.label || "").trim();
        const phone = String(item?.phone || "").trim();
        const address = String(item?.address || "").trim();
        const note = String(item?.note || "").trim();

        if (!name && !phone && !address) return null;

        return {
          id,
          carrier: "ahamove",
          label: String(item?.label || name || address || id).trim(),
          name: name || address || "Điểm lấy hàng AhaMove",
          phone,
          address,
          note,
          isCustom: true,
        };
      })
      .filter(Boolean);
  }

  private normalizePickupLocationSettings(input: any): PickupLocationSettingsValue {
    const defaults = this.getDefaultPickupLocationSettings();
    const source = input && typeof input === "object" && !Array.isArray(input) ? input : {};

    return {
      carrierPickupMapping: this.normalizeCarrierPickupMapping(source.carrierPickupMapping),
      customAhamovePickups: this.normalizeCustomAhamovePickups(source.customAhamovePickups),
      ahamovePaymentMethod: this.normalizeAhamovePaymentMethod(
        source.ahamovePaymentMethod || defaults.ahamovePaymentMethod
      ),
    };
  }

  private async getPickupLocationSettingsValue(): Promise<PickupLocationSettingsValue> {
    const settingClient = (this.prisma as any).systemSetting;
    if (!settingClient) return this.getDefaultPickupLocationSettings();

    const row = await settingClient.findUnique({
      where: { key: SHIPMENT_PICKUP_LOCATION_SETTINGS_KEY },
    });

    return this.normalizePickupLocationSettings(row?.value || null);
  }

  async getPickupLocationSettings() {
    const settingClient = (this.prisma as any).systemSetting;
    const row = settingClient
      ? await settingClient.findUnique({
          where: { key: SHIPMENT_PICKUP_LOCATION_SETTINGS_KEY },
        })
      : null;

    return {
      ...this.normalizePickupLocationSettings(row?.value || null),
      key: SHIPMENT_PICKUP_LOCATION_SETTINGS_KEY,
      source: row ? "database" : "default",
      updatedAt: row?.updatedAt || null,
    };
  }

  async savePickupLocationSettings(body: any) {
    const settingClient = (this.prisma as any).systemSetting;
    if (!settingClient) {
      throw new BadRequestException(
        "Thiếu model SystemSetting trong Prisma. Hãy migrate schema.prisma trước khi lưu cấu hình kho lấy hàng."
      );
    }

    const value = this.normalizePickupLocationSettings(body);

    const row = await settingClient.upsert({
      where: { key: SHIPMENT_PICKUP_LOCATION_SETTINGS_KEY },
      create: {
        key: SHIPMENT_PICKUP_LOCATION_SETTINGS_KEY,
        value,
        note: "Cấu hình map kho lấy hàng theo chi nhánh cho GHN/ViettelPost/AhaMove.",
      },
      update: {
        value,
        note: "Cấu hình map kho lấy hàng theo chi nhánh cho GHN/ViettelPost/AhaMove.",
      },
    });

    return {
      ...this.normalizePickupLocationSettings(row.value),
      key: SHIPMENT_PICKUP_LOCATION_SETTINGS_KEY,
      source: "database",
      updatedAt: row.updatedAt,
    };
  }

  private getAhamovePickupFromSettings(
    settings: PickupLocationSettingsValue,
    branchId?: string | null,
  ) {
    const safeBranchId = String(branchId || "").trim();
    if (!safeBranchId) return null;

    const pickupId = String(settings.carrierPickupMapping?.[safeBranchId]?.ahamove || "").trim();
    if (!pickupId) return null;

    return settings.customAhamovePickups.find(
      (item: any) => String(item?.id || "") === pickupId,
    ) || null;
  }

  private async getAhamoveSenderConfig(input: any = {}) {
    const settings = await this.getPickupLocationSettingsValue().catch(() => this.getDefaultPickupLocationSettings());
    const branchId =
      input?.branchId ||
      input?.warehouseId ||
      input?.fromWarehouseId ||
      input?.sourceWarehouseId ||
      null;
    const mappedPickup = this.getAhamovePickupFromSettings(settings, branchId);

    return {
      // Khi có mapping theo chi nhánh trong DB, luôn lấy kho đó làm nguồn chuẩn.
      // Chỉ dùng dữ liệu truyền thẳng / env khi chi nhánh chưa được map.
      fromName:
        mappedPickup?.name ||
        mappedPickup?.label ||
        input?.fromName ||
        process.env.AHAMOVE_FROM_NAME ||
        this.returnName,
      fromPhone:
        mappedPickup?.phone ||
        input?.fromPhone ||
        process.env.AHAMOVE_FROM_PHONE ||
        this.returnPhone,
      fromAddress:
        mappedPickup?.address ||
        input?.fromAddress ||
        process.env.AHAMOVE_FROM_ADDRESS ||
        this.returnAddress,
      paymentMethod: this.normalizeAhamovePaymentMethod(
        input?.payment_method ||
          input?.paymentMethod ||
          settings.ahamovePaymentMethod ||
          process.env.AHAMOVE_PAYMENT_METHOD ||
          "BALANCE",
      ),
      pickupLocationId: mappedPickup?.id || null,
    };
  }

  async getPickupLocations() {
    const locations: any[] = [];

    const ghnShopId = Number(process.env.GHN_SHOP_ID || 0);
    const ghnDistrictId = Number(process.env.GHN_FROM_DISTRICT_ID || 0);
    const ghnWardCode = String(process.env.GHN_FROM_WARD_CODE || "");
    const ghnAddress = String(process.env.GHN_RETURN_ADDRESS || "");
    const ghnName = String(process.env.GHN_RETURN_NAME || "The 1970");
    const ghnPhone = String(process.env.GHN_RETURN_PHONE || "");

    if (ghnDistrictId && ghnWardCode) {
      locations.push({
        id: `ghn-${ghnShopId || "default"}-${ghnDistrictId}-${ghnWardCode}`,
        carrier: "ghn",
        label: `${ghnName}${ghnAddress ? ` · ${ghnAddress}` : ""}`,
        name: ghnName,
        phone: ghnPhone,
        address: ghnAddress,
        ghnShopId: ghnShopId || undefined,
        ghnFromDistrictId: ghnDistrictId,
        ghnFromWardCode: ghnWardCode,
      });
    }

    const ahamoveName = String(process.env.AHAMOVE_FROM_NAME || this.returnName || "The 1970");
    const ahamovePhone = String(process.env.AHAMOVE_FROM_PHONE || this.returnPhone || "");
    const ahamoveAddress = String(process.env.AHAMOVE_FROM_ADDRESS || this.returnAddress || "");

    if (ahamovePhone && ahamoveAddress) {
      locations.push({
        id: `ahamove-default-${ahamovePhone}`,
        carrier: "ahamove",
        label: `${ahamoveName}${ahamoveAddress ? ` · ${ahamoveAddress}` : ""}`,
        name: ahamoveName,
        phone: ahamovePhone,
        address: ahamoveAddress,
      });
    }

    try {
      const settings = await this.getPickupLocationSettingsValue();
      for (const item of settings.customAhamovePickups) {
        locations.push({
          ...item,
          id: String(item.id),
          carrier: "ahamove",
          isCustom: true,
        });
      }
    } catch (error) {
      this.logger.warn(
        `[PICKUP_LOCATIONS] Không tải được cấu hình AhaMove trong DB: ${
          error instanceof Error ? error.message : error
        }`,
      );
    }

    try {
      const inventories = await this.listViettelPostInventories();
      for (const item of inventories as any[]) {
        locations.push({
          id: `viettelpost-${item.groupAddressId || item.phone || item.address || item.name}`,
          carrier: "viettelpost",
          label: `${item.name || process.env.VIETTELPOST_SENDER_NAME || "Kho ViettelPost"}${item.address ? ` · ${item.address}` : ""}`,
          name: item.name || process.env.VIETTELPOST_SENDER_NAME || this.returnName,
          phone: item.phone || process.env.VIETTELPOST_SENDER_PHONE || this.returnPhone,
          address: item.address || process.env.VIETTELPOST_SENDER_ADDRESS || this.returnAddress,
          viettelGroupAddressId: Number(item.groupAddressId || 0) || undefined,
          groupAddressId: Number(item.groupAddressId || 0) || undefined,
          viettelProvinceId: Number(item.provinceId || 0) || undefined,
          viettelDistrictId: Number(item.districtId || 0) || undefined,
          viettelWardId: Number(item.wardId || 0) || undefined,
        });
      }
    } catch (error) {
      this.logger.warn(
        `[PICKUP_LOCATIONS] Không tải được kho ViettelPost: ${
          error instanceof Error ? error.message : error
        }`
      );
    }

    const envVtpGroupId = Number(
      process.env.VIETTELPOST_SENDER_GROUP_ADDRESS_ID ||
        process.env.VIETTELPOST_GROUPADDRESS_ID ||
        process.env.VIETTELPOST_GROUP_ADDRESS_ID ||
        process.env.VIETTELPOST_SENDER_ADDRESS_ID ||
        0
    );
    const hasEnvVtp = locations.some(
      (item) =>
        item.carrier === "viettelpost" &&
        Number(item.groupAddressId || item.viettelGroupAddressId || 0) === envVtpGroupId,
    );

    if (!hasEnvVtp && envVtpGroupId) {
      locations.push({
        id: `viettelpost-env-${envVtpGroupId}`,
        carrier: "viettelpost",
        label: `${process.env.VIETTELPOST_SENDER_NAME || this.returnName}${
          process.env.VIETTELPOST_SENDER_ADDRESS
            ? ` · ${process.env.VIETTELPOST_SENDER_ADDRESS}`
            : ""
        }`,
        name: process.env.VIETTELPOST_SENDER_NAME || this.returnName,
        phone: process.env.VIETTELPOST_SENDER_PHONE || this.returnPhone,
        address: process.env.VIETTELPOST_SENDER_ADDRESS || this.returnAddress,
        viettelGroupAddressId: envVtpGroupId,
        groupAddressId: envVtpGroupId,
        viettelProvinceId: Number(process.env.VIETTELPOST_SENDER_PROVINCE_ID || 0) || undefined,
        viettelDistrictId: Number(process.env.VIETTELPOST_SENDER_DISTRICT_ID || 0) || undefined,
        viettelWardId: Number(process.env.VIETTELPOST_SENDER_WARD_ID || 0) || undefined,
      });
    }

    return locations;
  }

  async listViettelPostInventories() {
    const raw = await this.viettelPostClient.listInventories();
    const rows = this.extractViettelPostInventories(raw)
      .map((item: any) => this.normalizeViettelPostInventory(item))
      // ViettelPost /user/listInventory có tài khoản chỉ trả groupAddressId + address,
      // không luôn trả provinceId/districtId. Vẫn phải đưa ra UI để map kho giống Sapo,
      // lúc create/quote sẽ fallback tỉnh/huyện/xã từ env nếu inventory thiếu mã.
      .filter((item: any) => item.groupAddressId || item.address || item.name || item.phone);

    return rows;
  }

  private async getViettelSenderConfig(input?: any) {
    const senderGroupAddressId = Number(
      input?.senderGroupAddressId ||
      input?.groupAddressId ||
      input?.GROUPADDRESS_ID ||
      process.env.VIETTELPOST_SENDER_GROUP_ADDRESS_ID ||
      process.env.VIETTELPOST_GROUPADDRESS_ID ||
      0
    );

    if (senderGroupAddressId) {
      const inventories = await this.listViettelPostInventories().catch(() => [] as any[]);
      const found = inventories.find(
        (item: any) => Number(item.groupAddressId) === senderGroupAddressId
      );

      if (found) {
        return {
          groupAddressId: Number(found.groupAddressId),
          cusId: Number(found.cusId || 0) || undefined,
          provinceId: Number(found.provinceId || 0) || Number((await this.getViettelSenderConfigFromEnv()).provinceId),
          districtId: Number(found.districtId || 0) || Number((await this.getViettelSenderConfigFromEnv()).districtId),
          wardId: Number(found.wardId || 0) || Number((await this.getViettelSenderConfigFromEnv()).wardId || 0) || undefined,
          name: input?.fromName || found.name || process.env.VIETTELPOST_SENDER_NAME || this.returnName,
          phone: input?.fromPhone || found.phone || process.env.VIETTELPOST_SENDER_PHONE || this.returnPhone,
          address: input?.fromAddress || found.address || process.env.VIETTELPOST_SENDER_ADDRESS || this.returnAddress,
          inventory: found,
        };
      }
    }

    if (input?.senderProvinceId && input?.senderDistrictId) {
      return {
        groupAddressId: senderGroupAddressId || undefined,
        provinceId: Number(input.senderProvinceId),
        districtId: Number(input.senderDistrictId),
        wardId: Number(input.senderWardId || 0) || undefined,
        name: input?.fromName || process.env.VIETTELPOST_SENDER_NAME || this.returnName,
        phone: input?.fromPhone || process.env.VIETTELPOST_SENDER_PHONE || this.returnPhone,
        address: input?.fromAddress || process.env.VIETTELPOST_SENDER_ADDRESS || this.returnAddress,
      };
    }

    const envSender = await this.getViettelSenderConfigFromEnv();
    return {
      ...envSender,
      groupAddressId: senderGroupAddressId || undefined,
    };
  }

  private async getViettelSenderConfigFromEnv() {
    const rawProvinceId = Number(process.env.VIETTELPOST_SENDER_PROVINCE_ID || 0);
    const rawDistrictId = Number(process.env.VIETTELPOST_SENDER_DISTRICT_ID || 0);
    const wardIdRaw =
      process.env.VIETTELPOST_SENDER_WARD_ID ||
      process.env.VIETTELPOST_SENDER_WARD_CODE ||
      "";
    const rawWardId = Number(wardIdRaw || 0);

    const looksLikeGhnId =
      rawProvinceId >= 100 || rawDistrictId >= 1000 || String(wardIdRaw || "").includes("B");

    if (rawProvinceId && rawDistrictId && !looksLikeGhnId) {
      return {
        provinceId: rawProvinceId,
        districtId: rawDistrictId,
        wardId: rawWardId || undefined,
        name: process.env.VIETTELPOST_SENDER_NAME || this.returnName,
        phone: process.env.VIETTELPOST_SENDER_PHONE || this.returnPhone,
        address: process.env.VIETTELPOST_SENDER_ADDRESS || this.returnAddress,
      };
    }

    const fallback = this.normalizeViettelReceiverForOldCarrier({
      province: process.env.VIETTELPOST_SENDER_PROVINCE || "Hà Nội",
      district: process.env.VIETTELPOST_SENDER_DISTRICT || "Quốc Oai",
      ward: process.env.VIETTELPOST_SENDER_WARD || "Sài Sơn",
      address:
        process.env.VIETTELPOST_SENDER_ADDRESS ||
        this.returnAddress ||
        "Ngõ chợ Thầy, Làng Đa Phúc, Xã Sài Sơn, Huyện Quốc Oai, Hà Nội",
    });

    const resolved = await this.resolveViettelAddress({
      province: fallback.province,
      district: fallback.district,
      ward: fallback.ward,
    });
    const resolvedAny = resolved as any;

    const provinceId = Number(resolvedAny.provinceId || 0);
    const districtId = Number(resolvedAny.districtId || resolvedAny.districtValue || 0);
    const wardId = Number(resolvedAny.wardId || 0) || undefined;

    if (!provinceId || !districtId) {
      throw new BadRequestException(
        "Thiếu hoặc sai mã ViettelPost người gửi. Không dùng mã GHN cho VIETTELPOST_SENDER_PROVINCE_ID / DISTRICT_ID"
      );
    }

    this.logger.warn(
      `[VIETTELPOST_SENDER] ENV đang giống mã GHN hoặc thiếu mã ViettelPost. Đã resolve lại sender=${provinceId}/${districtId}/${wardId || ""}`
    );

    return {
      provinceId,
      districtId,
      wardId,
      name: process.env.VIETTELPOST_SENDER_NAME || this.returnName,
      phone: process.env.VIETTELPOST_SENDER_PHONE || this.returnPhone,
      address: process.env.VIETTELPOST_SENDER_ADDRESS || this.returnAddress,
    };
  }

  private normalizeViettelReceiverForOldCarrier(input: {
    province?: string | null;
    district?: string | null;
    ward?: string | null;
    address?: string | null;
  }) {
    const rawText = [
      input.address,
      input.ward,
      input.district,
      input.province,
    ]
      .filter(Boolean)
      .join(" ")
      .normalize("NFD")
      .replace(/[\u0300-\u036f]/g, "")
      .replace(/đ/g, "d")
      .replace(/Đ/g, "D")
      .toLowerCase();

    let province = String(input.province || "").trim();
    let district = String(input.district || "").trim();
    let ward = String(input.ward || "").trim();

    // Hà Nội sau sáp nhập dễ parse thành "Xã Quốc Oai" thay vì Huyện Quốc Oai.
    // Với Viettel/GHN/Sapo carrier cũ, tuyến cần old district/ward.
    if (
      rawText.includes("quoc oai") &&
      (rawText.includes("sai son") || rawText.includes("chợ thầy") || rawText.includes("cho thay"))
    ) {
      province = province || "Hà Nội";
      district = "Quốc Oai";
      ward = "Sài Sơn";
    }

    // Đắk Nông / Đắk R'Lấp / Kiến Đức hay bị mất dấu hoặc viết Đăk/Dak.
    if (
      (rawText.includes("dak r") || rawText.includes("dac r")) &&
      rawText.includes("kien duc")
    ) {
      province = province || "Đắk Nông";
      district = "Đắk R'Lấp";
      ward = "Kiến Đức";
    }

    return { province, district, ward };
  }

  async quoteViettelPost(body: any) {
    const sender = await this.getViettelSenderConfig(body);

    const receiverInput = this.normalizeViettelReceiverForOldCarrier({
      province: body?.province || body?.toProvince,
      district: body?.district || body?.toDistrict,
      ward: body?.ward || body?.toWard,
      address: body?.toAddress || body?.address,
    });

    const resolved = await this.resolveViettelAddress({
      province: receiverInput.province,
      district: receiverInput.district,
      ward: receiverInput.ward,
    });

    const resolvedAny = resolved as any;

    const weight = Math.max(1, Number(body?.weight || body?.PRODUCT_WEIGHT || 200));
    const productPrice = Math.max(
      0,
      Number(body?.productPrice || body?.insuranceValue || body?.PRODUCT_PRICE || 0)
    );
    const codAmount = Math.max(0, Number(body?.codAmount || body?.MONEY_COLLECTION || 0));
    const productLength = Math.max(1, Number(body?.length || body?.PRODUCT_LENGTH || 10));
    const productWidth = Math.max(1, Number(body?.width || body?.PRODUCT_WIDTH || 10));
    const productHeight = Math.max(1, Number(body?.height || body?.PRODUCT_HEIGHT || 10));
    const productType =
      body?.productType || process.env.VIETTELPOST_PRODUCT_TYPE || "HH";

    const senderAddressText = this.normalizeViettelAddressText({
      address: sender.address,
      ward: sender.wardId ? "" : process.env.VIETTELPOST_SENDER_WARD,
      district: process.env.VIETTELPOST_SENDER_DISTRICT,
      province: process.env.VIETTELPOST_SENDER_PROVINCE,
    });

    const receiverAddressText = this.normalizeViettelAddressText({
      address: body?.toAddress || body?.address,
      ward: receiverInput.ward,
      district: receiverInput.district,
      province: receiverInput.province,
    });

    const rows: any[] = [];
    const failedMessages: string[] = [];

    const pushQuoteRow = (raw: any, fallbackServiceCode?: string) => {
      const fee = this.getViettelPostQuoteFee(raw) || this.getViettelPostFee(raw);
      if (!fee) return;

      const serviceCode =
        this.getViettelPostServiceCode(raw) ||
        String(fallbackServiceCode || "VHT").toUpperCase();
      const serviceName = this.getViettelPostServiceName(raw);
      const leadtime = this.getViettelPostQuoteLeadtime(raw);

      const quoteKey = `viettelpost-${serviceCode || rows.length}`;

      if (rows.some((item) => item._quoteKey === quoteKey)) {
        return;
      }

      rows.push({
        serviceId: 0,
        serviceTypeId: rows.length + 1,
        shortName: `Viettel Post - ${serviceName || this.viettelPostServiceLabel(serviceCode)
          }`,
        fee: {
          total: fee,
          total_fee: fee,
          service_fee: fee,
        },
        leadtime: {
          label: leadtime || this.viettelPostLeadtimeLabel(serviceCode),
        },
        _carrier: "viettelpost",
        _quoteKey: quoteKey,
        _serviceName: serviceCode,
        _viettelServiceCode: serviceCode,
        _viettelReceiverProvinceId: Number(resolvedAny.provinceId || 0),
        _viettelReceiverDistrictId: Number(
          resolvedAny.districtId || resolvedAny.districtValue || 0
        ),
        _viettelReceiverWardId: Number(resolvedAny.wardId || 0) || undefined,
        _viettelSenderGroupAddressId: Number(sender.groupAddressId || 0) || undefined,
        _applyFeeToInput: true,
        _raw: raw,
      });
    };

    const nlpPayload = {
      PRODUCT_WEIGHT: weight,
      PRODUCT_PRICE: productPrice,
      PRODUCT_LENGTH: productLength,
      PRODUCT_WIDTH: productWidth,
      PRODUCT_HEIGHT: productHeight,
      PRODUCT_TYPE: productType,
      MONEY_COLLECTION: codAmount,
      SENDER_PROVINCE: Number(sender.provinceId || 0),
      SENDER_DISTRICT: Number(sender.districtId || 0),
      SENDER_WARD: Number(sender.wardId || 0) || undefined,
      RECEIVER_PROVINCE: Number(resolvedAny.provinceId || 0),
      RECEIVER_DISTRICT: Number(resolvedAny.districtId || resolvedAny.districtValue || 0),
      RECEIVER_WARD: Number(resolvedAny.wardId || 0) || undefined,
      SENDER_ADDRESS: senderAddressText || sender.address,
      RECEIVER_ADDRESS: receiverAddressText,
      ORDER_SERVICE_ADD:
        body?.serviceAdd || process.env.VIETTELPOST_SERVICE_ADD || "",
      NATIONAL_TYPE: Number(body?.nationalType || 1),
    };

    this.logger.log(
      `[VIETTELPOST_QUOTE_NLP] sender=${Number(sender.provinceId || 0)}/${Number(
        sender.districtId || 0
      )}/${Number(sender.wardId || 0) || ""} receiver=${Number(
        resolvedAny.provinceId || 0
      )}/${Number(resolvedAny.districtId || resolvedAny.districtValue || 0)}/${Number(resolvedAny.wardId || 0) || ""
      } text="${receiverAddressText}"`
    );

    const priceAllPayload = {
      PRODUCT_WEIGHT: weight,
      PRODUCT_PRICE: productPrice,
      PRODUCT_LENGTH: productLength,
      PRODUCT_WIDTH: productWidth,
      PRODUCT_HEIGHT: productHeight,
      PRODUCT_TYPE: productType,
      MONEY_COLLECTION: codAmount,
      SENDER_PROVINCE: Number(sender.provinceId || 0),
      SENDER_DISTRICT: Number(sender.districtId || 0),
      RECEIVER_PROVINCE: Number(resolvedAny.provinceId || 0),
      RECEIVER_DISTRICT: Number(resolvedAny.districtId || resolvedAny.districtValue || 0),
      TYPE: Number(body?.type || body?.TYPE || 1),
      NATIONAL_TYPE: Number(body?.nationalType || 1),
    };

    this.logger.log(
      `[VIETTELPOST_QUOTE_PRICE_ALL] sender=${priceAllPayload.SENDER_PROVINCE}/${priceAllPayload.SENDER_DISTRICT} receiver=${priceAllPayload.RECEIVER_PROVINCE}/${priceAllPayload.RECEIVER_DISTRICT}`
    );

    try {
      const rawPriceAll = await this.viettelPostClient.getPriceAll(priceAllPayload);
      const priceAllRows = this.extractViettelPostQuoteRows(rawPriceAll);

      for (const item of priceAllRows) {
        pushQuoteRow(item);
      }

      if (!priceAllRows.length) {
        pushQuoteRow(rawPriceAll);
      }
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      failedMessages.push(`getPriceAll: ${message}`);
      this.logger.warn(`ViettelPost getPriceAll failed: ${message}`);
    }

    try {
      const rawAll = await this.viettelPostClient.getPriceAllNlp(nlpPayload);
      const allRows = this.extractViettelPostQuoteRows(rawAll);

      for (const item of allRows) {
        pushQuoteRow(item);
      }

      if (!rows.length) {
        // Một số tenant trả object đơn thay vì array.
        pushQuoteRow(rawAll);
      }
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      failedMessages.push(`getPriceAllNlp: ${message}`);
      this.logger.warn(`ViettelPost getPriceAllNlp failed: ${message}`);
    }

    // getPriceAllNlp theo tài liệu VTP có thể trả danh sách dịch vụ.
    // Nhưng thực tế một số tuyến/account chỉ trả gói hệ thống tự chọn.
    // Vì vậy vẫn gọi thêm getPrice cho từng mã chính để bắt đủ gói nào khả dụng.
    const services = this.normalizeViettelServiceCodes(body);

    this.logger.log(
      `[VIETTELPOST_QUOTE_GETPRICE] services=${services.join(",")}`
    );

    for (const serviceCode of services) {
      if (rows.some((item) => item._viettelServiceCode === serviceCode)) {
        continue;
      }

      try {
        const payload = {
          PRODUCT_WEIGHT: weight,
          PRODUCT_PRICE: productPrice,
          PRODUCT_LENGTH: productLength,
          PRODUCT_WIDTH: productWidth,
          PRODUCT_HEIGHT: productHeight,
          MONEY_COLLECTION: codAmount,
          ORDER_SERVICE: serviceCode,
          ORDER_SERVICE_ADD:
            body?.serviceAdd || process.env.VIETTELPOST_SERVICE_ADD || "",
          SENDER_PROVINCE: Number(sender.provinceId || 0),
          SENDER_DISTRICT: Number(sender.districtId || 0),
          SENDER_WARD: Number(sender.wardId || 0) || undefined,
          RECEIVER_PROVINCE: Number(resolvedAny.provinceId || 0),
          RECEIVER_DISTRICT: Number(
            resolvedAny.districtId || resolvedAny.districtValue || 0
          ),
          RECEIVER_WARD: Number(resolvedAny.wardId || 0) || undefined,
          PRODUCT_TYPE: productType,
          NATIONAL_TYPE: Number(body?.nationalType || 1),
        };

        const raw = await this.viettelPostClient.getPrice(payload);
        pushQuoteRow(raw, serviceCode);
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        failedMessages.push(`${serviceCode}: ${message}`);
        this.logger.warn(`ViettelPost quote failed service=${serviceCode}: ${message}`);
      }
    }

    if (!rows.length) {
      this.logger.warn(
        `ViettelPost không trả về gói cước phù hợp. ${failedMessages.join(" | ")}`
      );

      return [
        {
          serviceId: 0,
          serviceTypeId: 0,
          shortName: "Viettel Post - Chưa có gói phù hợp",
          fee: {
            total: 0,
            total_fee: 0,
            service_fee: 0,
          },
          leadtime: {
            label: "Không khả dụng",
          },
          _carrier: "viettelpost",
          _quoteKey: "viettelpost-unavailable",
          _serviceName: "VHT",
          _viettelServiceCode: "VHT",
          _viettelReceiverProvinceId: Number(resolvedAny.provinceId || 0),
          _viettelReceiverDistrictId: Number(
            resolvedAny.districtId || resolvedAny.districtValue || 0
          ),
          _viettelReceiverWardId: Number(resolvedAny.wardId || 0) || undefined,
          _disabled: true,
          _disabledReason:
            failedMessages[0] ||
            "ViettelPost chưa trả về gói cước phù hợp cho tuyến này.",
          _applyFeeToInput: false,
        },
      ];
    }

    return rows.sort((a, b) => Number(a.fee?.total || 0) - Number(b.fee?.total || 0));
  }

  async createViettelPostShipment(orderId: string, dto: any, user?: any) {
    return this.prisma.$transaction(async (tx) => {
      const order = await tx.order.findUnique({
        where: { id: orderId },
        include: { items: true },
      });

      if (!order) {
        throw new BadRequestException("Không tìm thấy order");
      }

      const prepaidWebsiteQr = await this.requirePaidWebsiteQr(order, tx);

      const existingShipment = await tx.shipment.findFirst({
        where: { orderId },
      });

      if (existingShipment?.trackingCode) {
        return {
          duplicated: true,
          viettelpost: existingShipment.metadata || null,
          shipment: existingShipment,
        };
      }

      const sender = await this.getViettelSenderConfig(dto);
      const senderProvinceId = Number(dto?.senderProvinceId || sender.provinceId || 0);
      const senderDistrictId = Number(dto?.senderDistrictId || sender.districtId || 0);
      const senderWardId = Number(dto?.senderWardId || sender.wardId || 0);

      if (!senderProvinceId || !senderDistrictId) {
        throw new BadRequestException("Thiếu VIETTELPOST_SENDER_PROVINCE_ID / VIETTELPOST_SENDER_DISTRICT_ID");
      }

      const resolved =
        dto?.receiverProvinceId && dto?.receiverDistrictId
          ? {
            provinceId: Number(dto.receiverProvinceId),
            districtId: Number(dto.receiverDistrictId),
            wardId: Number(dto.receiverWardId || 0) || undefined,
          }
          : await this.resolveViettelAddress({
            province: dto?.toProvince || order.shippingProvince,
            district: dto?.toDistrict || order.shippingDistrict,
            ward: dto?.toWard || order.shippingWard,
          });

      const serviceCode = String(
        dto?.serviceCode ||
        dto?.orderService ||
        process.env.VIETTELPOST_DEFAULT_SERVICE ||
        "VCN"
      );

      const codAmount = prepaidWebsiteQr ? 0 : Math.max(0, Math.round(Number(dto?.codAmount || 0)));
      const orderAny = order as any;
      const weight = Math.max(1, Number(dto?.weight || orderAny.shippingWeight || 200));
      const length = Math.max(1, Number(dto?.length || orderAny.shippingLength || 10));
      const width = Math.max(1, Number(dto?.width || orderAny.shippingWidth || 10));
      const height = Math.max(1, Number(dto?.height || orderAny.shippingHeight || 10));

      const toName = dto?.toName || order.shippingRecipientName || order.customerName || "";
      const toPhone = dto?.toPhone || order.shippingPhone || order.customerPhone || "";
      const toAddress =
        dto?.toAddress ||
        [
          order.shippingAddressLine1,
          order.shippingAddressLine2,
          order.shippingWard,
          order.shippingDistrict,
          order.shippingProvince,
        ]
          .filter(Boolean)
          .join(", ");

      const items =
        Array.isArray(dto?.items) && dto.items.length
          ? dto.items
          : (order.items || []).map((item: any) => ({
            name: item.productName || item.sku || "Sản phẩm",
            quantity: Number(item.qty || 1),
            price: Number(item.unitPrice || 0),
            weight,
          }));

      const payload = {
        ORDER_NUMBER: dto?.clientOrderCode || dto?.orderCode || order.orderCode,
        GROUPADDRESS_ID:
          Number(dto?.senderGroupAddressId || dto?.groupAddressId || sender.groupAddressId || process.env.VIETTELPOST_GROUPADDRESS_ID || 0) || undefined,
        CUS_ID: Number(sender.cusId || process.env.VIETTELPOST_CUS_ID || 0) || undefined,
        SENDER_FULLNAME: dto?.fromName || sender.name || this.returnName,
        SENDER_ADDRESS: dto?.fromAddress || sender.address || this.returnAddress,
        SENDER_PHONE: dto?.fromPhone || sender.phone || this.returnPhone,
        SENDER_WARD: senderWardId || undefined,
        SENDER_DISTRICT: senderDistrictId,
        SENDER_PROVINCE: senderProvinceId,
        RECEIVER_FULLNAME: toName,
        RECEIVER_ADDRESS: toAddress,
        RECEIVER_PHONE: toPhone,
        RECEIVER_WARD: Number(resolved.wardId || 0) || undefined,
        RECEIVER_DISTRICT: Number(resolved.districtId),
        RECEIVER_PROVINCE: Number(resolved.provinceId),
        PRODUCT_NAME: dto?.content || `Đơn ${order.orderCode}`,
        PRODUCT_DESCRIPTION: dto?.note || "",
        PRODUCT_QUANTITY: items.reduce(
          (sum: number, item: any) => sum + Number(item.quantity || item.qty || item.num || 1),
          0
        ),
        PRODUCT_PRICE: Number(dto?.insuranceValue || order.finalAmount || 0),
        PRODUCT_WEIGHT: weight,
        PRODUCT_LENGTH: length,
        PRODUCT_WIDTH: width,
        PRODUCT_HEIGHT: height,
        PRODUCT_TYPE: dto?.productType || process.env.VIETTELPOST_PRODUCT_TYPE || "HH",
        ORDER_PAYMENT: Number(dto?.orderPayment || process.env.VIETTELPOST_ORDER_PAYMENT || 3),
        ORDER_SERVICE: serviceCode,
        ORDER_SERVICE_ADD: dto?.serviceAdd || process.env.VIETTELPOST_SERVICE_ADD || "",
        MONEY_COLLECTION: codAmount,
        ORDER_NOTE: dto?.note || "",
        LIST_ITEM: items.map((item: any) => ({
          PRODUCT_NAME: item.name || item.productName || item.sku || "Sản phẩm",
          PRODUCT_PRICE: Number(item.price || 0),
          PRODUCT_WEIGHT: Number(item.weight || weight),
          PRODUCT_QUANTITY: Number(item.quantity || item.qty || item.num || 1),
        })),
      };

      const created = await this.viettelPostClient.createOrder(payload);
      const orderNumber = this.getViettelPostOrderNumber(created) || payload.ORDER_NUMBER;
      const fee = this.getViettelPostFee(created);
      const partnerStatus = this.getViettelPostStatus(created);
      const shippingStatus = this.mapViettelPostShippingStatus(partnerStatus);
      const trackingUrl = this.buildViettelPostTrackingUrl(orderNumber);
      const actorName = this.getShipmentActorName(user);

      const shipmentMetadata = {
        carrier: "VIETTELPOST",
        trackingUrl,
        serviceCode,
        payload,
        response: created,
      };

      const shipment = await tx.shipment.upsert({
        where: { orderId },
        update: {
          carrier: "VIETTELPOST",
          trackingCode: orderNumber,
          shippingStatus,
          partnerStatus,
          codAmount,
          shippingFee: fee || null,
          fromName: payload.SENDER_FULLNAME,
          fromPhone: payload.SENDER_PHONE,
          fromAddress: payload.SENDER_ADDRESS,
          toName,
          toPhone,
          toAddress,
          metadata: {
            carrier: "VIETTELPOST",
            trackingUrl,
            serviceCode,
            payload,
            response: created,
          },
          lastSyncedAt: new Date(),
        },
        create: {
          orderId,
          carrier: "VIETTELPOST",
          trackingCode: orderNumber,
          shippingStatus,
          partnerStatus,
          codAmount,
          shippingFee: fee || null,
          fromName: payload.SENDER_FULLNAME,
          fromPhone: payload.SENDER_PHONE,
          fromAddress: payload.SENDER_ADDRESS,
          toName,
          toPhone,
          toAddress,
          metadata: {
            carrier: "VIETTELPOST",
            trackingUrl,
            serviceCode,
            payload,
            response: created,
          },
          lastSyncedAt: new Date(),
        },
      });

      const stockOutResult = await this.ensureOrderStockOutForShipment(tx, order, {
        carrier: "VIETTELPOST",
        trackingCode: orderNumber,
        actorName,
      });

      await this.appendShipmentTimelineEvent(tx, {
        shipmentId: shipment.id,
        orderId,
        carrier: "VIETTELPOST",
        trackingCode: orderNumber,
        status: shippingStatus,
        partnerStatus,
        title: this.timelineTitle(shippingStatus, "VIETTELPOST"),
        description: trackingUrl ? `Tracking: ${trackingUrl}` : null,
        raw: created,
        source: "create",
      });

      await tx.order.update({
        where: { id: orderId },
        data: this.withPendingCodPayment(
          {
            fulfillmentStatus: "PROCESSING",
            status: "SHIPPED",
          },
          {
            codAmount,
            paymentStatus: order.paymentStatus,
          }
        ) as any,
      });

      return {
        duplicated: false,
        viettelpost: created,
        shipment,
        stockOut: stockOutResult,
      };
    });
  }

  /**
   * Viettel Post Partner webhook: DATA.ORDER_NUMBER / DATA.ORDER_STATUS.
   * Called only after the controller authenticates Authorization and TOKEN.
   * Never trusts ORDER_REFERENCE as a lookup key and never marks COD settled.
   */
  async receiveViettelPostWebhook(payload: any) {
    const data = payload?.DATA;
    if (!data || typeof data !== "object" || Array.isArray(data)) {
      throw new BadRequestException("Webhook ViettelPost thiếu DATA");
    }
    const trackingCode = String(data.ORDER_NUMBER ?? "").trim();
    const code = String(data.ORDER_STATUS ?? "").trim();
    if (!trackingCode || trackingCode.length > 100 || !/^\d+$/.test(code)) {
      throw new BadRequestException("Webhook ViettelPost thiếu mã vận đơn hoặc trạng thái hợp lệ");
    }
    // Do not normalize unknown carrier status to CREATED.
    const knownCodes = new Set([
      "100","101","102","103","104","105","107","200","201","202","300","400",
      "500","501","502","503","504","505","506","507","508","509","515","550","570",
    ]);
    if (!knownCodes.has(code)) {
      this.logger.warn(`[VIETTELPOST_WEBHOOK] unsupported status=${code} tracking=${trackingCode}`);
      return { ok: true, ignored: "unknown_status" };
    }
    const parsedDate = (() => {
      const str = String(data.ORDER_STATUSDATE ?? "").trim();
      const match = /^(\d{2})\/(\d{2})\/(\d{4})\s+(\d{2}):(\d{2}):(\d{2})$/.exec(str);
      if (!match) return null;
      const [_, d, m, y, h, min, sec] = match;
      const dt = new Date(Date.UTC(+y, +m - 1, +d, +h - 7, +min, +sec));
      // round-trip by Vietnam offset to catch invalid dates
      const local = new Date(dt.getTime() + 7 * 3600_000);
      if (local.getUTCDate() !== +d || local.getUTCMonth() !== +m - 1 || local.getUTCFullYear() !== +y ||
          local.getUTCHours() !== +h || local.getUTCMinutes() !== +min || local.getUTCSeconds() !== +sec) return null;
      return dt;
    })();
    if (!parsedDate) throw new BadRequestException("ORDER_STATUSDATE không đúng dd/MM/yyyy HH:mm:ss");
    if (parsedDate.getTime() > Date.now() + 10 * 60_000) {
      throw new BadRequestException("Thời điểm trạng thái nằm trong tương lai");
    }
    const reportedStatus = this.mapViettelPostShippingStatus(code);
    // Never persist the TOKEN (same secret as the Authorization header).
    const safePayload = { DATA: { ...data } };
    delete safePayload.DATA.TOKEN;
    return this.prisma.$transaction(async (tx) => {
      const shipment = await tx.shipment.findFirst({ where: { carrier: "VIETTELPOST", trackingCode } });
      if (!shipment) {
        this.logger.warn(`[VIETTELPOST_WEBHOOK] unknown tracking=${trackingCode}`);
        return { ok: true, ignored: "unknown_tracking" };
      }
      // Compare carrier event timestamps, not lastSyncedAt (which is polling time).
      const latest = await tx.shipmentTimelineEvent.findFirst({
        where: { shipmentId: shipment.id, source: "viettelpost_webhook" },
        orderBy: { eventTime: "desc" },
      });
      if (latest && new Date(latest.eventTime).getTime() > parsedDate.getTime()) {
        return { ok: true, ignored: "stale_event" };
      }
      const exists = await tx.shipmentTimelineEvent.findFirst({
        where: { shipmentId: shipment.id, source: "viettelpost_webhook", eventTime: parsedDate, partnerStatus: code },
      });
      if (exists) return { ok: true, ignored: "duplicate" };
      const prior = String(shipment.shippingStatus || "").toUpperCase();
      // Never regress a terminal carrier status due to a late/reordered webhook.
      const terminal = ["DELIVERED", "RETURNED", "CANCELLED"];
      const shippingStatus = terminal.includes(prior) && reportedStatus !== prior ? prior : reportedStatus;
      const metadata = (shipment.metadata && typeof shipment.metadata === "object" && !Array.isArray(shipment.metadata))
        ? shipment.metadata as Record<string, any> : {};
      await tx.shipment.update({
        where: { id: shipment.id },
        data: {
          shippingStatus,
          partnerStatus: shippingStatus === prior && reportedStatus !== prior ? shipment.partnerStatus : code,
          lastSyncedAt: new Date(),
          metadata: { ...metadata, carrier: "VIETTELPOST", lastWebhookStatus: code,
            lastWebhookAt: parsedDate.toISOString(), lastWebhookStatusName: String(data.STATUS_NAME || "").slice(0, 150) },
        },
      });
      await this.appendShipmentTimelineEvent(tx, {
        shipmentId: shipment.id,
        orderId: shipment.orderId,
        carrier: "VIETTELPOST",
        trackingCode,
        status: reportedStatus,
        partnerStatus: code,
        title: String(data.STATUS_NAME || this.timelineTitle(reportedStatus, "VIETTELPOST")).slice(0, 150),
        description: String(data.NOTE || "").slice(0, 500) || null,
        eventTime: parsedDate,
        raw: safePayload,
        source: "viettelpost_webhook",
        locationText: String(data.LOCALION_CURRENTLY || "").slice(0, 150) || null,
      });
      // Physical delivery does NOT settle COD, and does NOT close the order.
      // Retain payment/return workflow as source of truth for COMPLETED.
      if (shippingStatus === "DELIVERED") {
        await tx.order.update({ where: { id: shipment.orderId }, data: { fulfillmentStatus: "FULFILLED" } });
      } else if (["PICKING", "IN_TRANSIT", "DELIVERING", "FAILED", "RETURNING"].includes(shippingStatus)) {
        const order = await tx.order.findUnique({ where: { id: shipment.orderId }, select: { status: true } });
        if (order && order.status !== "COMPLETED" && order.status !== "CANCELLED") {
          await tx.order.update({ where: { id: shipment.orderId }, data: { status: "SHIPPED", fulfillmentStatus: "PROCESSING" } });
        }
      }
      this.logger.log(`[VIETTELPOST_WEBHOOK] tracking=${trackingCode} code=${code} shipping=${shippingStatus}`);
      return { ok: true, shipmentId: shipment.id, status: shippingStatus };
    });
  }

  // Manual delivery confirmation records only carrier delivery, NEVER COD settlement.
  async confirmManualDeliveryByOrderId(orderId: string, user: any) {
    // Quyền orders.manual_deliver được kiểm tra tại controller bằng PermissionGuard.
    const actorName = this.getShipmentActorName(user);
    return this.prisma.$transaction(async (tx) => {
      const order = await tx.order.findFirst({
        where: { OR: [{ id: orderId }, { orderCode: orderId }] },
        include: { shipment: true },
      });
      if (!order) throw new BadRequestException("Không tìm thấy đơn hàng.");
      if (String(order.status) === "CANCELLED") throw new BadRequestException("Đơn đã hủy không thể xác nhận giao thành công.");
      const shipment = order.shipment;
      if (!shipment?.trackingCode) throw new BadRequestException("Đơn chưa có mã vận đơn để xác nhận giao thành công.");
      const carrier = String(shipment.carrier || "").toUpperCase();
      if (!carrier.includes("VIETTEL") && carrier !== "VTP") {
        throw new BadRequestException("Chức năng xác nhận thủ công hiện chỉ áp dụng cho Viettel Post.");
      }
      const current = String(shipment.shippingStatus || "").toUpperCase();
      if (current === "DELIVERED") return { alreadyConfirmed: true, orderId: order.id, shipmentId: shipment.id };
      if (["RETURNED", "RETURNING", "RETURN_TRANSPORTING", "RETURN_SORTING", "CANCELLED", "FAILED", "WAITING_TO_RETURN"].includes(current)) {
        throw new BadRequestException("Vận đơn đang hoàn/hủy/thất bại; không thể xác nhận giao thành công.");
      }
      const now = new Date();
      const metadata = shipment.metadata && typeof shipment.metadata === "object" && !Array.isArray(shipment.metadata)
        ? shipment.metadata as Record<string, any> : {};
      await tx.shipment.update({
        where: { id: shipment.id },
        data: {
          shippingStatus: "DELIVERED",
          metadata: {
            ...metadata,
            manualDeliveryConfirmation: {
              confirmed: true, actorId: String(user?.id || user?.userId || user?.sub || ""),
              actorName, confirmedAt: now.toISOString(), previousStatus: current,
            },
          },
        },
      });
      // Fulfillment phản ánh hàng đã giao, không đồng nghĩa COD đã thu hay đơn đã quyết toán.
      await tx.order.update({
        where: { id: order.id },
        data: { fulfillmentStatus: "FULFILLED" },
      });
      await this.appendShipmentTimelineEvent(tx, {
        shipmentId: shipment.id,
        orderId: order.id,
        carrier: shipment.carrier,
        trackingCode: shipment.trackingCode,
        status: "DELIVERED",
        partnerStatus: "MANUAL_CONFIRMED",
        title: "Giao thành công (xác nhận thủ công)",
        description: `Người xác nhận: ${actorName}. Chưa xác nhận thu COD hoặc thanh toán.`,
        source: "manual_delivery_confirmation",
        eventTime: now,
      });
      // Intentionally do not set Order.status=COMPLETED, PaymentStatus=PAID or reconcile COD.
      return { confirmed: true, orderId: order.id, shipmentId: shipment.id, confirmedAt: now.toISOString() };
    });
  }

  async trackViettelPostByShipmentId(id: string, source = "manual_refresh") {
    const shipment = await this.prisma.shipment.findUnique({
      where: { id },
    });

    if (!shipment) {
      throw new BadRequestException("Không tìm thấy phiếu giao hàng");
    }

    const trackingCode = shipment.trackingCode || "";

    if (!trackingCode) {
      throw new BadRequestException("Phiếu chưa có mã vận đơn ViettelPost");
    }

    const metadata = shipment.metadata && typeof shipment.metadata === "object" && !Array.isArray(shipment.metadata)
      ? shipment.metadata as Record<string, any> : {};
    if (metadata?.manualDeliveryConfirmation?.confirmed === true) {
      return { source: "manual_delivery_confirmation", shipment, manualConfirmed: true };
    }
    const raw = await this.viettelPostClient.trackOrder(trackingCode);
    const partnerStatus = this.getViettelPostStatus(raw);
    const reportedStatus = this.mapViettelPostShippingStatus(partnerStatus);
    const shippingStatus = String(shipment.shippingStatus || "").toUpperCase() === "DELIVERED" &&
      reportedStatus !== "DELIVERED" ? "DELIVERED" : reportedStatus;
    const trackingUrl = this.buildViettelPostTrackingUrl(trackingCode);
    if (!["CREATED", "PICKING", "IN_TRANSIT", "DELIVERING", "DELIVERED", "FAILED", "RETURNING", "RETURNED", "CANCELLED"].includes(shippingStatus)) {
      throw new BadRequestException(`Chưa nhận diện được trạng thái ViettelPost: ${partnerStatus}. Giữ nguyên dữ liệu cũ.`);
    }

    const previousShippingStatus = String(shipment.shippingStatus || "").toUpperCase();
    const previousPartnerStatus = String(shipment.partnerStatus || "").toUpperCase();
    const nextShippingStatus = String(shippingStatus || "").toUpperCase();
    const nextPartnerStatus = String(partnerStatus || "").toUpperCase();
    const statusChanged =
      previousShippingStatus !== nextShippingStatus ||
      previousPartnerStatus !== nextPartnerStatus;

    const updated = await this.prisma.shipment.update({
      where: { id: shipment.id },
      data: {
        shippingStatus,
        partnerStatus,
        metadata: {
          carrier: "VIETTELPOST",
          trackingUrl,
          response: raw,
        },
        lastSyncedAt: new Date(),
      },
    });

    if (statusChanged) {
      await this.appendShipmentTimelineEvent(this.prisma, {
        shipmentId: shipment.id,
        orderId: shipment.orderId,
        carrier: "VIETTELPOST",
        trackingCode,
        status: shippingStatus,
        partnerStatus,
        title: this.timelineTitle(shippingStatus, "VIETTELPOST"),
        description: trackingUrl ? `Tracking: ${trackingUrl}` : null,
        raw,
        source,
      });
    }

    const orderForSync = await this.prisma.order.findUnique({
      where: { id: shipment.orderId },
      select: { paymentStatus: true },
    });
    const orderSyncData = this.buildCarrierOrderSyncData(shippingStatus, {
      codAmount: Number(shipment.codAmount || 0),
      paymentStatus: orderForSync?.paymentStatus,
      codReconciliationStatus: (shipment as any).codReconciliationStatus,
    });
    if (Object.keys(orderSyncData).length > 0) {
      // Delivery success is not the same as payment cleared. Keep COD orders
      // pending until a separate payment/reconciliation flow confirms them.
      if (shippingStatus === "DELIVERED" && this.shouldMarkPendingCod({
        codAmount: Number(shipment.codAmount || 0),
        paymentStatus: orderForSync?.paymentStatus,
        codReconciliationStatus: (shipment as any).codReconciliationStatus,
      })) {
        (orderSyncData as any).status = "SHIPPED";
      }
      await this.prisma.order.update({
        where: { id: shipment.orderId },
        data: orderSyncData as any,
      });
    }

    return {
      source: "viettelpost_live",
      shipment: updated,
      tracking: raw,
    };
  }

  async cancelViettelPostShipmentByOrderId(orderId: string, user: any) {
    const order = await this.prisma.order.findUnique({
      where: { id: orderId },
      include: { shipment: true },
    });

    if (!order) {
      throw new BadRequestException("Không tìm thấy order");
    }

    const shipment = order.shipment;
    const actorName = this.getShipmentActorName(user);

    if (!shipment?.trackingCode) {
      const localResult = await this.prisma.$transaction(async (tx) => {
        const inventoryRestore = await this.restoreOrderStockForShipmentCancel(tx, order, shipment, {
          carrier: "VIETTELPOST",
          actorName,
        });

        const updatedOrder = await tx.order.update({
          where: { id: orderId },
          data: {
            status: "CANCELLED",
            fulfillmentStatus: "UNFULFILLED",
          },
        });

        return { order: updatedOrder, inventoryRestore };
      });

      return localResult.order;
    }

    const raw = await this.viettelPostClient.cancelOrder(shipment.trackingCode);

    const result = await this.prisma.$transaction(async (tx) => {
      const inventoryRestore = await this.restoreOrderStockForShipmentCancel(tx, order, shipment, {
        carrier: "VIETTELPOST",
        actorName,
      });

      const updatedShipment = await tx.shipment.update({
        where: { id: shipment.id },
        data: {
          shippingStatus: "CANCELLED",
          partnerStatus: "cancel",
          metadata: {
            ...((shipment.metadata as any) || {}),
            carrier: "VIETTELPOST",
            cancelResponse: raw,
          },
          lastSyncedAt: new Date(),
        },
      });

      await this.appendShipmentTimelineEvent(tx, {
        shipmentId: shipment.id,
        orderId,
        carrier: "VIETTELPOST",
        trackingCode: shipment.trackingCode,
        status: "CANCELLED",
        partnerStatus: "cancel",
        title: "Đã huỷ vận đơn",
        raw,
        source: "cancel",
      });

      const updatedOrder = await tx.order.update({
        where: { id: orderId },
        data: {
          status: "CANCELLED",
          fulfillmentStatus: "UNFULFILLED",
        },
      });

      return { order: updatedOrder, shipment: updatedShipment, inventoryRestore };
    });

    return result.order;
  }

  private getAhamoveDefaultServices() {
    const cityPrefix = String(process.env.AHAMOVE_CITY_PREFIX || "HAN")
      .trim()
      .toUpperCase() || "HAN";

    const raw =
      process.env.AHAMOVE_SERVICES ||
      [
        `${cityPrefix}-BIKE`,
        `${cityPrefix}-POOL`,
        `${cityPrefix}-2H`,
        `${cityPrefix}-TRUCK-1000`,
        `${cityPrefix}-TRUCK-2000`,
        `${cityPrefix}-TRUCK-5000`,
      ].join(",");

    return Array.from(
      new Set(
        String(raw)
          .split(",")
          .map((item) => item.trim().toUpperCase())
          .filter(Boolean)
      )
    );
  }

  private ahamoveServiceLabel(serviceId: string) {
    const code = String(serviceId || "").toUpperCase();

    if (code.includes("TRUCK-1000")) return "Xe tải 1000kg";
    if (code.includes("TRUCK-2000")) return "Xe tải 2000kg";
    if (code.includes("TRUCK-5000")) return "Xe tải 5000kg";
    if (code.includes("POOL") || code.includes("SAVING") || code.includes("ECONOMY") || code.includes("ECO")) {
      return "Siêu tốc - Tiết kiệm";
    }
    if (code.includes("2H")) return "Tiết kiệm 2H";
    if (code.includes("BIKE") || code.includes("EXPRESS")) return "Siêu Tốc";

    return serviceId || "AhaMove";
  }

  private ahamoveServiceLeadtime(serviceId: string) {
    const code = String(serviceId || "").toUpperCase();

    if (code.includes("TRUCK")) return "Xe tải";
    if (code.includes("POOL") || code.includes("SAVING") || code.includes("ECONOMY") || code.includes("ECO")) {
      return "Tiết kiệm chi phí · thời gian tùy khu vực";
    }
    if (code.includes("2H")) return "Giao dự kiến trong 2 giờ";
    if (code.includes("BIKE") || code.includes("EXPRESS")) return "Ưu tiên, giao hoả tốc";

    return "Nội thành realtime";
  }


  // Resolve sender location only on explicit promotion check; avoid misleading hardcoded coordinates.
  private readonly ahamovePickupGeocodeCache = new Map<string, { lat: number; lng: number }>();

  private async resolveAhamovePickupCoordinates(address: string) {
    const key = String(address || "").trim();
    if (!key) throw new BadRequestException("Kho lấy hàng AhaMove chưa có địa chỉ.");
    const cached = this.ahamovePickupGeocodeCache.get(key);
    if (cached) return cached;
    const candidates = [key];
    for (const q of candidates) {
      const controller = new AbortController();
      const timeout = setTimeout(() => controller.abort(), 6000);
      try {
        const url = new URL("https://nominatim.openstreetmap.org/search");
        url.searchParams.set("q", q);
        url.searchParams.set("format", "jsonv2");
        url.searchParams.set("limit", "1");
        url.searchParams.set("countrycodes", "vn");
        const res = await fetch(url.toString(), {
          headers: { "User-Agent": "The1970Operations/1.0 (Ahamove pickup location)", Accept: "application/json" },
          signal: controller.signal,
        });
        if (!res.ok) continue;
        const rows = await res.json();
        const point = Array.isArray(rows) ? rows[0] : null;
        const lat = Number(point?.lat), lng = Number(point?.lon);
        if (Number.isFinite(lat) && Number.isFinite(lng) && lat >= 8 && lat <= 24 && lng >= 102 && lng <= 110) {
          const coords = { lat, lng };
          this.ahamovePickupGeocodeCache.set(key, coords);
          return coords;
        }
      } catch { /* next candidate */ }
      finally { clearTimeout(timeout); }
    }
    throw new BadRequestException("Không xác định được tọa độ kho lấy hàng. Hãy kiểm tra địa chỉ kho AhaMove.");
  }

  async findAhamovePromotionsForOrder(input: any) {
    // Only probe with the account's Partner token; no consumer-session credentials.
    const sender = await this.getAhamoveSenderConfig({ branchId: input?.branchId });
    const pickupAddress = String(sender.fromAddress || "").trim();
    if (!pickupAddress) throw new BadRequestException("Chi nhánh chưa cấu hình địa chỉ lấy hàng AhaMove.");
    const { lat, lng } = await this.resolveAhamovePickupCoordinates(pickupAddress);
    const result = await this.probeAhamovePromotions({
      lat, lng,
      serviceId: input?.serviceId,
      serviceFee: input?.serviceFee,
      distance: input?.distance,
      orderFee: input?.orderFee,
      paymentMethod: String(input?.paymentMethod || "balance").toLowerCase(),
    });
    return { ...result, pickupAddress, pickupCoordinates: { lat, lng } };
  }

  async probeAhamovePromotions(query: any) {
    const lat = Number(query?.lat), lng = Number(query?.lng);
    const serviceFee = Number(query?.serviceFee), distance = Number(query?.distance);
    const orderFee = Number(query?.orderFee);
    const serviceId = String(query?.serviceId || "").trim().toUpperCase();
    const paymentMethod = String(query?.paymentMethod || "").trim().toLowerCase();
    if (!Number.isFinite(lat) || lat < -90 || lat > 90 ||
        !Number.isFinite(lng) || lng < -180 || lng > 180 ||
        !Number.isFinite(serviceFee) || serviceFee < 0 || serviceFee > 10000000 ||
        !Number.isFinite(distance) || distance < 0 || distance > 1000 ||
        !Number.isFinite(orderFee) || orderFee < 0 || orderFee > 100000000 ||
        !/^[A-Z0-9-]{2,50}$/.test(serviceId) ||
        !/^[a-z_]{2,40}$/.test(paymentMethod)) {
      throw new BadRequestException("Tham số kiểm tra khuyến mãi AhaMove không hợp lệ");
    }
    return this.ahamoveClient.probePromotions({
      lat, lng, serviceId, serviceFee, distance, orderFee, paymentMethod,
      deliveryTypes: "INSTANT",
    });
  }

  async listAhamoveServices(cityId = "HAN", deliveryType?: "INSTANT" | "TRUCK") {
    const city = String(cityId || "HAN").trim().toUpperCase();
    if (!/^[A-Z]{2,8}$/.test(city)) {
      throw new BadRequestException("cityId không hợp lệ");
    }
    return this.ahamoveClient.listServices(city, deliveryType);
  }

  async quoteAhamove(body: any) {
    const ahamoveSender = await this.getAhamoveSenderConfig(body);
    const fromName = ahamoveSender.fromName;
    const fromPhone = ahamoveSender.fromPhone;
    const fromAddress = ahamoveSender.fromAddress;
    const pickupInfo = {
      id: ahamoveSender.pickupLocationId || null,
      branchId: body?.branchId || body?.warehouseId || body?.fromWarehouseId || body?.sourceWarehouseId || null,
      name: fromName || "",
      phone: fromPhone || "",
      address: fromAddress || "",
    };
    // Với AhaMove, kho hoàn/trả mặc định chính là kho lấy hàng đã map cho chi nhánh.
    const returnInfo = { ...pickupInfo };

    if (!fromPhone || !fromAddress) {
      throw new BadRequestException("Thiếu cấu hình AhaMove đầu gửi");
    }

    if (!body?.toName || !body?.toPhone || !body?.toAddress) {
      throw new BadRequestException("Thiếu thông tin người nhận AhaMove");
    }

    const requestedServices = Array.isArray(body?.services)
      ? body.services
      : String(
        body?.services ||
        body?.serviceIds ||
        body?.serviceId ||
        this.getAhamoveDefaultServices().join(",")
      )
        .split(",")
        .map((item) => item.trim())
        .filter(Boolean);

    // Admin cu co the gui danh sach 5 dich vu co dinh. Ghep them cac dich vu
    // backend ho tro de goi moi van duoc thu bao gia, khong can doi frontend.
    // API AhaMove se quyet dinh dich vu nao hop le cho tuyen duong/tai khoan.
    const services = Array.from(
      new Set(
        [...requestedServices, ...this.getAhamoveDefaultServices()]
          .map((item: any) => String(item || "").trim().toUpperCase())
          .filter(Boolean)
      )
    ) as string[];

    const codAmount = Math.max(0, Math.round(Number(body?.codAmount || 0)));
    const itemValue = Math.max(
      0,
      Math.round(Number(body?.itemValue || body?.insuranceValue || body?.productPrice || codAmount || 0)),
    );
    const promoCode = String(body?.promoCode || body?.promo_code || body?.coupon || body?.couponCode || "").trim();
    const weightGram = Math.max(100, Number(body?.weightGram || body?.weight || 200));
    const lengthCm = Math.max(1, Number(body?.lengthCm || body?.length || 10));
    const widthCm = Math.max(1, Number(body?.widthCm || body?.width || 10));
    const heightCm = Math.max(1, Number(body?.heightCm || body?.height || 10));

    const buildPayload = (serviceId: string) => {
      const remarks = this.buildAhamoveRemarks(body?.note || "", body);
      const requests = this.buildAhamoveRequestPayloads(serviceId, body);

      return {
      payment_method: ahamoveSender.paymentMethod,
      order_time: Number(body?.order_time ?? body?.orderTime ?? 0),
      path: [
        {
          address: fromAddress,
          name: fromName,
          mobile: fromPhone,
          remarks: body?.fromNote || "",
        },
        {
          address: body.toAddress,
          name: body.toName,
          mobile: body.toPhone,
          cod: codAmount,
          item_value: itemValue,
          tracking_number: body?.clientOrderCode || body?.orderCode || "",
          remarks,
        },
      ],
      services: [
        {
          _id: serviceId,
          requests,
        },
      ],
      ...(promoCode ? { promo_code: promoCode } : {}),
      remarks,
      items: Array.isArray(body?.items)
        ? body.items.map((item: any, index: number) => ({
          _id: String(item?._id || item?.id || index + 1),
          name: item?.name || "Sản phẩm",
          num: Number(item?.num || item?.quantity || 1),
          price: Number(item?.price || 0),
        }))
        : [],
      package_detail: [
        {
          weight: Math.max(0.1, weightGram / 1000),
          length: Math.max(0.01, lengthCm / 100),
          width: Math.max(0.01, widthCm / 100),
          height: Math.max(0.01, heightCm / 100),
          description: "Thời trang",
        },
      ],
      };
    };

    const rows: any[] = [];

    for (const serviceId of services) {
      try {
        const raw = await this.ahamoveClient.estimate(buildPayload(serviceId));
        const items = Array.isArray(raw) ? raw : [raw];

        for (const item of items) {
          const data = item?.data || item || {};
          const rawServiceId =
            item?.service_id ||
            item?.serviceId ||
            data?.service_id ||
            data?.serviceId ||
            serviceId;

          rows.push({
            ...(item || {}),
            service_id: rawServiceId,
            serviceId: rawServiceId,
            shortName: this.ahamoveServiceLabel(String(rawServiceId)),
            leadtime: {
              label: this.ahamoveServiceLeadtime(String(rawServiceId)),
            },
            _carrier: "ahamove",
            _quoteKey: `ahamove-${rawServiceId}`,
            _serviceName: rawServiceId,
            _ahamoveServiceId: rawServiceId,
            _pickup: pickupInfo,
            _return: returnInfo,
          });
        }
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn(`AhaMove quote failed service=${serviceId}: ${message}`);

        rows.push({
          service_id: serviceId,
          serviceId: serviceId,
          shortName: this.ahamoveServiceLabel(serviceId),
          leadtime: {
            label: this.ahamoveServiceLeadtime(serviceId),
          },
          fee: {
            total: 0,
            total_fee: 0,
            service_fee: 0,
          },
          _carrier: "ahamove",
          _quoteKey: `ahamove-unavailable-${serviceId}`,
          _serviceName: serviceId,
          _ahamoveServiceId: serviceId,
          _disabled: true,
          _disabledReason: message || "AhaMove chưa trả về gói cước phù hợp.",
          _applyFeeToInput: false,
          _pickup: pickupInfo,
          _return: returnInfo,
        });
      }
    }

    return rows;
  }


  async createAhamoveShipment(orderId: string, dto: any, user?: any) {
    return this.prisma.$transaction(async (tx) => {
      const order = await tx.order.findUnique({
        where: { id: orderId },
        include: { items: true },
      });

      if (!order) {
        throw new BadRequestException("Không tìm thấy order");
      }

      const prepaidWebsiteQr = await this.requirePaidWebsiteQr(order, tx);

      const existingShipment = await tx.shipment.findFirst({
        where: { orderId },
      });

      if (existingShipment?.ahamoveOrderId || existingShipment?.trackingCode) {
        return {
          duplicated: true,
          ahamove: existingShipment.ahamoveRaw || existingShipment.metadata || null,
          shipment: existingShipment,
        };
      }

      const ahamoveSender = await this.getAhamoveSenderConfig({
        ...dto,
        branchId: dto?.branchId || order.branchId,
      });
      const fromName = ahamoveSender.fromName;
      const fromPhone = ahamoveSender.fromPhone;
      const fromAddress = ahamoveSender.fromAddress;

      const serviceId = String(
        dto?.serviceId || process.env.AHAMOVE_DEFAULT_SERVICE_ID || "HAN-BIKE"
      );

      if (!fromPhone || !fromAddress) {
        throw new BadRequestException("Thiếu cấu hình AhaMove đầu gửi");
      }

      if (!dto?.toName || !dto?.toPhone || !dto?.toAddress) {
        throw new BadRequestException("Thiếu thông tin người nhận AhaMove");
      }

      const codAmount = prepaidWebsiteQr ? 0 : Math.max(0, Math.round(Number(dto?.codAmount || 0)));
      const itemValue = Math.max(
        0,
        Math.round(Number(dto?.itemValue || dto?.insuranceValue || dto?.productPrice || order.finalAmount || 0)),
      );
      const promoCode = String(dto?.promoCode || dto?.promo_code || dto?.coupon || dto?.couponCode || "").trim();
      const ahamoveRemarks = this.buildAhamoveRemarks(dto?.note || `Đơn ${order.orderCode}`, dto);

      const items =
        Array.isArray(dto?.items) && dto.items.length
          ? dto.items.map((item: any, index: number) => ({
            _id: String(item?._id || item?.id || index + 1),
            name: item?.name || "Sản phẩm",
            num: Number(item?.num || item?.quantity || 1),
            price: Number(item?.price || 0),
          }))
          : (order.items || []).map((item: any, index: number) => ({
            _id: String(item?.sku || item?.variantId || index + 1),
            name: item.productName || item.sku || "Sản phẩm",
            num: Number(item.qty || 1),
            price: Number(item.unitPrice || 0),
          }));

      const payload = {
        service_id: serviceId,
        requests: this.buildAhamoveRequestPayloads(serviceId, dto),
        payment_method: ahamoveSender.paymentMethod,
        order_time: Number(dto?.order_time ?? dto?.orderTime ?? 0),
        path: [
          {
            address: fromAddress,
            name: fromName,
            mobile: fromPhone,
          },
          {
            address: dto.toAddress,
            name: dto.toName,
            mobile: dto.toPhone,
            cod: codAmount,
            item_value: itemValue,
            tracking_number: dto?.clientOrderCode || dto?.orderCode || order.orderCode,
            remarks: ahamoveRemarks,
          },
        ],
        ...(promoCode ? { promo_code: promoCode } : {}),
        remarks: ahamoveRemarks,
        items,
      };

      const created = await this.ahamoveClient.createOrder(payload);
      const ahamoveOrderId = this.getAhamoveOrderId(created);
      const ahamoveStatus = this.getAhamoveStatus(created);
      const trackingUrl = this.getAhamoveTrackingUrl(created);
      const actorName = this.getShipmentActorName(user);

      if (!ahamoveOrderId) {
        throw new BadRequestException("AhaMove không trả về order_id");
      }

      const shipmentMetadata = {
        ...(created || {}),
        note: ahamoveRemarks,
        promo_code: promoCode || null,
        item_value: itemValue,
        requests: this.buildAhamoveRequestPayloads(serviceId, dto),
        ahamoveSpecialRequests: this.normalizeAhamoveSpecialRequests(dto),
        pickup: {
          id: ahamoveSender.pickupLocationId || null,
          branchId: dto?.branchId || order.branchId || null,
          name: fromName || "",
          phone: fromPhone || "",
          address: fromAddress || "",
        },
        returnWarehouse: {
          id: ahamoveSender.pickupLocationId || null,
          branchId: dto?.branchId || order.branchId || null,
          name: fromName || "",
          phone: fromPhone || "",
          address: fromAddress || "",
        },
      };

      const shipment = await tx.shipment.upsert({
        where: { orderId },
        update: {
          carrier: "AHAMOVE",
          trackingCode: ahamoveOrderId,
          shippingStatus: this.mapAhamoveShippingStatus(ahamoveStatus),
          partnerStatus: ahamoveStatus,
          codAmount,
          shippingFee: this.getAhamoveShippingFee(created),
          fromName,
          fromPhone,
          fromAddress,
          toName: dto.toName,
          toPhone: dto.toPhone,
          toAddress: dto.toAddress,
          ahamoveOrderId,
          ahamoveTrackingUrl: trackingUrl,
          ahamoveStatus,
          ahamoveSubStatus: created?.sub_status || created?.data?.sub_status || null,
          ahamoveRaw: created,
          metadata: shipmentMetadata,
          lastSyncedAt: new Date(),
        },
        create: {
          orderId,
          carrier: "AHAMOVE",
          trackingCode: ahamoveOrderId,
          shippingStatus: this.mapAhamoveShippingStatus(ahamoveStatus),
          partnerStatus: ahamoveStatus,
          codAmount,
          shippingFee: this.getAhamoveShippingFee(created),
          fromName,
          fromPhone,
          fromAddress,
          toName: dto.toName,
          toPhone: dto.toPhone,
          toAddress: dto.toAddress,
          ahamoveOrderId,
          ahamoveTrackingUrl: trackingUrl,
          ahamoveStatus,
          ahamoveSubStatus: created?.sub_status || created?.data?.sub_status || null,
          ahamoveRaw: created,
          metadata: shipmentMetadata,
          lastSyncedAt: new Date(),
        },
      });

      const stockOutResult = await this.ensureOrderStockOutForShipment(tx, order, {
        carrier: "AHAMOVE",
        trackingCode: ahamoveOrderId,
        actorName,
      });

      await this.appendShipmentTimelineEvent(tx, {
        shipmentId: shipment.id,
        orderId,
        carrier: "AHAMOVE",
        trackingCode: ahamoveOrderId,
        status: this.mapAhamoveShippingStatus(ahamoveStatus) || "CREATED",
        partnerStatus: ahamoveStatus,
        title: this.timelineTitle(this.mapAhamoveShippingStatus(ahamoveStatus) || "CREATED", "AHAMOVE"),
        description: trackingUrl ? `Tracking: ${trackingUrl}` : null,
        raw: created,
        source: "create",
      });

      await tx.order.update({
        where: { id: orderId },
        data: this.withPendingCodPayment(
          {
            fulfillmentStatus: "PROCESSING",
            status: "SHIPPED",
          },
          {
            codAmount,
            paymentStatus: order.paymentStatus,
          }
        ) as any,
      });

      return {
        duplicated: false,
        ahamove: created,
        shipment,
        stockOut: stockOutResult,
      };
    }, { timeout: 20000, maxWait: 10000 });
  }

  async trackAhamoveByShipmentId(id: string, source = "manual_refresh") {
    const shipment = await this.prisma.shipment.findUnique({
      where: { id },
    });

    if (!shipment) {
      throw new BadRequestException("Không tìm thấy phiếu giao hàng");
    }

    const ahamoveOrderId = shipment.ahamoveOrderId || shipment.trackingCode;

    if (!ahamoveOrderId) {
      throw new BadRequestException("Phiếu chưa có mã đơn AhaMove");
    }

    const raw = await this.ahamoveClient.getOrderDetail(ahamoveOrderId);
    const ahamoveStatus = this.getAhamoveStatus(raw);
    const trackingUrl = this.getAhamoveTrackingUrl(raw);

    const shippingStatus = this.mapAhamoveShippingStatus(ahamoveStatus);
    const driver = this.extractAhamoveDriver(raw);

    const previousShippingStatus = String(shipment.shippingStatus || "").toUpperCase();
    const previousPartnerStatus = String(shipment.partnerStatus || shipment.ahamoveStatus || "").toUpperCase();
    const nextShippingStatus = String(shippingStatus || "").toUpperCase();
    const nextPartnerStatus = String(ahamoveStatus || "").toUpperCase();
    const statusChanged =
      previousShippingStatus !== nextShippingStatus ||
      previousPartnerStatus !== nextPartnerStatus;

    const updated = await this.prisma.shipment.update({
      where: { id: shipment.id },
      data: {
        shippingStatus,
        partnerStatus: ahamoveStatus,
        ahamoveStatus,
        ahamoveSubStatus: raw?.sub_status || raw?.data?.sub_status || null,
        ahamoveTrackingUrl: trackingUrl,
        shippingFee: this.getAhamoveShippingFee(raw) || shipment.shippingFee || null,
        ahamoveRaw: raw,
        metadata: raw,
        lastSyncedAt: new Date(),
      },
    });

    if (statusChanged) {
      await this.appendShipmentTimelineEvent(this.prisma, {
        shipmentId: shipment.id,
        orderId: shipment.orderId,
        carrier: "AHAMOVE",
        trackingCode: ahamoveOrderId,
        status: shippingStatus,
        partnerStatus: ahamoveStatus,
        title: this.timelineTitle(shippingStatus, "AHAMOVE"),
        description: trackingUrl ? `Tracking: ${trackingUrl}` : null,
        raw,
        source,
        ...driver,
      });
    }

    const orderForSync = await this.prisma.order.findUnique({
      where: { id: shipment.orderId },
      select: { paymentStatus: true },
    });
    const orderSyncData = this.buildAhamoveOrderSyncData(shippingStatus, {
      codAmount: Number(shipment.codAmount || 0),
      paymentStatus: orderForSync?.paymentStatus,
      codReconciliationStatus: (shipment as any).codReconciliationStatus,
    });
    if (Object.keys(orderSyncData).length > 0) {
      await this.prisma.order.update({
        where: { id: shipment.orderId },
        data: orderSyncData as any,
      });
    }

    return {
      source: "ahamove_live",
      shipment: updated,
      tracking: raw,
    };
  }

  async cancelAhamoveShipmentByOrderId(orderId: string, user: any) {
    const order = await this.prisma.order.findUnique({
      where: { id: orderId },
      include: {
        shipment: true,
      },
    });

    if (!order) {
      throw new BadRequestException("Không tìm thấy order");
    }

    const shipment = order.shipment;

    const updateLocalCancelled = async (raw: any, source = "cancel") => {
      const actorName = this.getShipmentActorName(user);

      const result = await this.prisma.$transaction(async (tx) => {
        const inventoryRestore = await this.restoreOrderStockForShipmentCancel(tx, order, shipment, {
          carrier: "AHAMOVE",
          actorName,
        });

        if (shipment?.id) {
          await tx.shipment.update({
            where: { id: shipment.id },
            data: {
              shippingStatus: "CANCELLED",
              partnerStatus: "CANCELLED",
              ahamoveStatus: "CANCELLED",
              ahamoveRaw: raw,
              metadata: {
                ...((shipment.metadata as any) || {}),
                ...(raw && typeof raw === "object" ? raw : { raw }),
                cancelSource: source,
                cancelledAt: new Date().toISOString(),
              },
              lastSyncedAt: new Date(),
            },
          });

          await this.appendShipmentTimelineEvent(tx, {
            shipmentId: shipment.id,
            orderId,
            carrier: "AHAMOVE",
            trackingCode: shipment.ahamoveOrderId || shipment.trackingCode || null,
            status: "CANCELLED",
            partnerStatus: "CANCELLED",
            title: "Đã huỷ vận đơn",
            raw,
            source,
          });
        }

        const updatedOrder = await tx.order.update({
          where: { id: orderId },
          data: {
            status: "CANCELLED",
            fulfillmentStatus: "UNFULFILLED",
          },
          include: {
            items: true,
            shipment: true,
            customer: true,
            payments: {
              include: { paymentSource: true },
            },
            partialDeliveries: {
              include: {
                items: true,
                returnOrder: {
                  include: {
                    shipment: true,
                  },
                },
              },
              orderBy: { createdAt: "desc" },
            },
          },
        });

        return { order: updatedOrder, inventoryRestore };
      });

      return result.order;
    };

    if (!shipment?.ahamoveOrderId && !shipment?.trackingCode) {
      return updateLocalCancelled(
        { ok: true, skippedCarrierCancel: true, reason: "missing_ahamove_order_id" },
        "cancel:local-only",
      );
    }

    const currentStatusText = [
      shipment.shippingStatus,
      shipment.partnerStatus,
      shipment.ahamoveStatus,
    ]
      .filter(Boolean)
      .join(" ")
      .toUpperCase();

    if (currentStatusText.includes("CANCEL")) {
      return updateLocalCancelled(
        { ok: true, alreadyCancelled: true, shipmentStatus: currentStatusText },
        "cancel:already-cancelled",
      );
    }

    const ahamoveOrderId = shipment.ahamoveOrderId || shipment.trackingCode || "";

    try {
      const raw = await this.ahamoveClient.cancelOrder(ahamoveOrderId);
      return updateLocalCancelled(raw, "cancel");
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      const looksLikeAlreadyFinal =
        message.toLowerCase().includes("order status is not valid") ||
        message.includes("status=406") ||
        message.toLowerCase().includes("already") ||
        message.toLowerCase().includes("cancel");

      if (!looksLikeAlreadyFinal) {
        throw error;
      }

      let detail: any = null;
      try {
        detail = await this.ahamoveClient.getOrderDetail(ahamoveOrderId);
      } catch (detailError) {
        this.logger.warn(
          `[AHAMOVE_CANCEL] get detail after cancel error failed order=${ahamoveOrderId}: ${detailError instanceof Error ? detailError.message : String(detailError)}`,
        );
      }

      const detailStatus = this.getAhamoveStatus(detail);
      const normalizedDetailStatus = String(detailStatus || "").toUpperCase();

      if (normalizedDetailStatus.includes("CANCEL")) {
        return updateLocalCancelled(
          {
            ok: true,
            alreadyCancelled: true,
            cancelError: message,
            detail,
          },
          "cancel:verified-already-cancelled",
        );
      }

      throw error;
    }
  }



  async handleAhamoveWebhook(body: any, headers?: any) {
    const ahamoveOrderId =
      body?.order_id ||
      body?.id ||
      body?.data?.order_id ||
      body?.data?.id ||
      body?.order?.order_id ||
      body?.order?.id ||
      body?.trackingCode ||
      "";

    if (!ahamoveOrderId) {
      this.logger.warn(
        `[AHAMOVE_WEBHOOK] missing order id body=${JSON.stringify(body || {})}`
      );

      return {
        ok: true,
        ignored: true,
        reason: "missing_ahamove_order_id",
      };
    }

    const ahamoveStatus = this.getAhamoveStatus(body);
    const trackingUrl = this.getAhamoveTrackingUrl(body);
    const shippingStatus = this.mapAhamoveShippingStatus(ahamoveStatus);
    const subStatus =
      body?.sub_status ||
      body?.subStatus ||
      body?.data?.sub_status ||
      body?.data?.subStatus ||
      null;

    const shipment = await this.prisma.shipment.findFirst({
      where: {
        OR: [
          { ahamoveOrderId },
          { trackingCode: ahamoveOrderId },
        ],
      },
      include: {
        order: true,
      },
    });

    if (!shipment) {
      this.logger.warn(
        `[AHAMOVE_WEBHOOK] shipment not found ahamoveOrderId=${ahamoveOrderId}`
      );

      return {
        ok: true,
        ignored: true,
        reason: "shipment_not_found",
        ahamoveOrderId,
      };
    }

    try {
      const liveResult = await this.trackAhamoveByShipmentId(shipment.id, "webhook_live_refresh");
      return {
        ok: true,
        source: "webhook_live_refresh",
        ahamoveOrderId,
        status: this.getAhamoveStatus(liveResult?.tracking),
        shippingStatus: liveResult?.shipment?.shippingStatus,
        shipment: liveResult?.shipment,
      };
    } catch (error) {
      this.logger.warn(
        `[AHAMOVE_WEBHOOK] live refresh failed ahamoveOrderId=${ahamoveOrderId}: ${error instanceof Error ? error.message : String(error)}`,
      );
    }

    const updatedShipment = await this.prisma.shipment.update({
      where: { id: shipment.id },
      data: {
        carrier: "AHAMOVE",
        shippingStatus,
        partnerStatus: ahamoveStatus,
        ahamoveOrderId,
        ahamoveTrackingUrl: trackingUrl,
        ahamoveStatus,
        ahamoveSubStatus: subStatus,
        ahamoveRaw: body,
        metadata: body,
        lastSyncedAt: new Date(),
      },
    });

    const driver = this.extractAhamoveDriver(body);

    await this.appendShipmentTimelineEvent(this.prisma, {
      shipmentId: shipment.id,
      orderId: shipment.orderId,
      carrier: "AHAMOVE",
      trackingCode: ahamoveOrderId,
      status: shippingStatus,
      partnerStatus: ahamoveStatus,
      title: this.timelineTitle(shippingStatus, "AHAMOVE"),
      description: trackingUrl ? `Tracking: ${trackingUrl}` : null,
      raw: body,
      source: "webhook",
      ...driver,
    });

    const orderForSync = await this.prisma.order.findUnique({
      where: { id: shipment.orderId },
      select: { paymentStatus: true },
    });
    const nextOrderData: any = this.buildAhamoveOrderSyncData(shippingStatus, {
      codAmount: Number(shipment.codAmount || 0),
      paymentStatus: orderForSync?.paymentStatus,
      codReconciliationStatus: (shipment as any).codReconciliationStatus,
    });

    if (Object.keys(nextOrderData).length > 0) {
      await this.prisma.order.update({
        where: { id: shipment.orderId },
        data: nextOrderData,
      });
    }

    try {
      await this.prisma.ahamoveShipment.upsert({
        where: { shipmentId: shipment.id },
        update: {
          ahamoveOrderId,
          serviceId: String(
            body?.service_id ||
            body?.serviceId ||
            body?.data?.service_id ||
            body?.data?.serviceId ||
            ""
          ) || null,
          status: ahamoveStatus,
          subStatus,
          trackingUrl,
          sharedLink:
            body?.shared_link ||
            body?.sharedLink ||
            body?.data?.shared_link ||
            body?.data?.sharedLink ||
            null,
          raw: body,
          lastSyncedAt: new Date(),
        },
        create: {
          shipmentId: shipment.id,
          orderId: shipment.orderId,
          ahamoveOrderId,
          serviceId: String(
            body?.service_id ||
            body?.serviceId ||
            body?.data?.service_id ||
            body?.data?.serviceId ||
            ""
          ) || null,
          status: ahamoveStatus,
          subStatus,
          trackingUrl,
          sharedLink:
            body?.shared_link ||
            body?.sharedLink ||
            body?.data?.shared_link ||
            body?.data?.sharedLink ||
            null,
          raw: body,
          lastSyncedAt: new Date(),
        },
      });
    } catch (error) {
      this.logger.warn(
        `[AHAMOVE_WEBHOOK] cannot sync AhamoveShipment table: ${error instanceof Error ? error.message : String(error)
        }`
      );
    }

    return {
      ok: true,
      ahamoveOrderId,
      status: ahamoveStatus,
      shippingStatus,
      shipment: updatedShipment,
    };
  }


  async getByOrder(orderId: string) {
    return this.prisma.shipment.findFirst({
      where: { orderId },
    });
  }

  async getWarRoomDeliveryRevenue(query: any = {}) {
    const range = String(query?.range || "today");
    const now = new Date();
    const pad = (n: number) => String(n).padStart(2, "0");
    const ymd = (date: Date) => `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}`;

    const defaultRange = (() => {
      const today = new Date(now);
      if (range === "yesterday") {
        const d = new Date(now);
        d.setDate(d.getDate() - 1);
        return { fromDate: ymd(d), toDate: ymd(d) };
      }
      if (range === "7d" || range === "10d" || range === "30d") {
        const days = range === "7d" ? 7 : range === "10d" ? 10 : 30;
        const from = new Date(now);
        from.setDate(from.getDate() - (days - 1));
        return { fromDate: ymd(from), toDate: ymd(today) };
      }
      return { fromDate: ymd(today), toDate: ymd(today) };
    })();

    const fromDate = String(query?.fromDate || query?.dateFrom || query?.startDate || defaultRange.fromDate);
    const toDate = String(query?.toDate || query?.dateTo || query?.endDate || defaultRange.toDate);
    const start = new Date(`${fromDate}T00:00:00.000`);
    const end = new Date(`${toDate}T23:59:59.999`);
    const safeStart = Number.isNaN(start.getTime()) ? new Date(`${defaultRange.fromDate}T00:00:00.000`) : start;
    const safeEnd = Number.isNaN(end.getTime()) ? new Date(`${defaultRange.toDate}T23:59:59.999`) : end;

    const normalize = (input?: string | null) =>
      String(input || "")
        .trim()
        .toLowerCase()
        .normalize("NFD")
        .replace(/[\u0300-\u036f]/g, "")
        .replace(/đ/g, "d")
        .replace(/Đ/g, "D")
        .replace(/[\s_-]+/g, " ");

    const isPosOrder = (order: any) => {
      const raw = normalize(`${order?.salesChannel || ""} ${order?.channel || ""} ${order?.orderType || ""} ${order?.paymentMethod || ""}`);
      return raw.includes("pos") || raw.includes("ban le") || raw.includes("retail") || raw.includes("quay");
    };

    const isFacebookOrder = (order: any) => {
      const raw = normalize(`${order?.salesChannel || ""} ${order?.channel || ""} ${order?.orderType || ""} ${order?.paymentMethod || ""} ${order?.paymentType || ""}`);
      return raw.includes("facebook") || raw.includes("fb") || raw.includes("meta") || raw.includes("cod");
    };

    const amountOf = (order: any) => Number(order?.finalAmount ?? order?.totalAmount ?? order?.amount ?? 0) || 0;
    const isPaid = (order: any) => {
      const raw = normalize(`${order?.paymentStatus || ""} ${order?.status || ""} ${order?.fulfillmentStatus || ""}`);
      return raw.includes("paid") || raw.includes("completed") || raw.includes("fulfilled") || raw.includes("da thanh toan");
    };

    const isCancelled = (order: any) => {
      const raw = normalize([
        order?.status,
        order?.fulfillmentStatus,
        order?.deliveryStatus,
        order?.shippingStatus,
        order?.shipmentStatus,
        order?.trackingStatus,
        order?.carrierStatus,
        order?.carrierStatusName,
        order?.ghnStatus,
        order?.shipment?.shippingStatus,
        order?.shipment?.partnerStatus,
      ].filter(Boolean).join(" "));
      return (
        raw.includes("cancel") ||
        raw.includes("cancelled") ||
        raw.includes("canceled") ||
        raw.includes("huy") ||
        raw.includes("da huy")
      );
    };

    const shippingSignal = (order: any) =>
      normalize([
        order?.status,
        order?.fulfillmentStatus,
        order?.deliveryStatus,
        order?.shippingStatus,
        order?.shipmentStatus,
        order?.trackingStatus,
        order?.carrierStatus,
        order?.carrierStatusName,
        order?.ghnStatus,
        order?.codStatus,
        order?.shipment?.shippingStatus,
        order?.shipment?.partnerStatus,
        order?.shipment?.ahamoveStatus,
        order?.shipment?.ahamoveSubStatus,
      ].filter(Boolean).join(" "));

    const isDelivered = (order: any) => {
      const raw = shippingSignal(order);
      if (
        raw.includes("khong thanh cong") ||
        raw.includes("that bai") ||
        raw.includes("failed") ||
        raw.includes("fail") ||
        raw.includes("return") ||
        raw.includes("hoan")
      ) {
        return false;
      }
      return (
        raw.includes("delivered") ||
        raw.includes("delivery success") ||
        raw.includes("completed") ||
        raw.includes("complete") ||
        raw.includes("success") ||
        raw.includes("giao hang thanh cong") ||
        raw.includes("giao thanh cong") ||
        raw.includes("da giao") ||
        raw.includes("fulfilled")
      );
    };

    const inRange = (value?: Date | string | null) => {
      if (!value) return false;
      const d = new Date(value);
      if (Number.isNaN(d.getTime())) return false;
      return d >= safeStart && d <= safeEnd;
    };

    const orderSelectInclude: any = {
      shipment: true,
      items: {
        include: {
          variant: { select: { id: true, sku: true, costPrice: true, price: true } },
        },
      },
    };

    const orderClient = (this.prisma as any).order;
    const timelineClient = (this.prisma as any).shipmentTimelineEvent;

    const createdOrders = await orderClient.findMany({
      where: { createdAt: { gte: safeStart, lte: safeEnd } },
      include: orderSelectInclude,
      orderBy: { createdAt: "desc" },
      take: 5000,
    });

    const rawDeliveredEvents = timelineClient?.findMany
      ? await timelineClient.findMany({
          where: { status: "DELIVERED", eventTime: { gte: safeStart, lte: safeEnd } },
          select: { orderId: true, shipmentId: true, eventTime: true, source: true },
          orderBy: { eventTime: "desc" },
          take: 10000,
        })
      : [];

    const deliveredEvents = (rawDeliveredEvents || []).filter((event: any) => {
      const source = String(event?.source || "").toLowerCase();
      const isSynthetic =
        source.includes("manual_refresh") ||
        source.includes("refresh_all") ||
        source.includes("backfill") ||
        source.includes("cron") ||
        source === "system";

      // Loại event tổng hợp do refresh/backfill/cron tạo tại thời điểm đồng bộ.
      // Timeline chỉ dùng làm fallback khi đơn không có finish_date từ GHN.
      // Xác nhận thủ công là sự kiện giao hàng thực có người chịu trách nhiệm,
      // không phải sự kiện đồng bộ lại trạng thái do cron/backfill sinh ra.
      return !isSynthetic && (source === "manual_delivery_confirmation" || source.includes("carrier") || source.includes("ghn_") || source.includes("webhook"));
    });

    const deliveredOrderIds = Array.from(
      new Set(
        (deliveredEvents || [])
          .map((event: any) => event?.orderId)
          .filter((id: any) => typeof id === "string" && id.length > 0)
      )
    );
    const deliveredOrderIdSet = new Set(deliveredOrderIds);

    const deliveredShipmentIds = Array.from(
      new Set(
        (deliveredEvents || [])
          .map((event: any) => event?.shipmentId)
          .filter((id: any) => typeof id === "string" && id.length > 0)
      )
    );
    const deliveredShipmentIdSet = new Set(deliveredShipmentIds);

    const deliveredEventByOrderId = new Map<string, any>();
    const deliveredEventByShipmentId = new Map<string, any>();
    for (const event of deliveredEvents || []) {
      const orderId = String(event?.orderId || "");
      const shipmentId = String(event?.shipmentId || "");
      if (orderId && !deliveredEventByOrderId.has(orderId)) deliveredEventByOrderId.set(orderId, event);
      if (shipmentId && !deliveredEventByShipmentId.has(shipmentId)) deliveredEventByShipmentId.set(shipmentId, event);
    }

    const pickFromObject = (source: any, keys: string[]) => {
      if (!source || typeof source !== "object") return null;
      for (const key of keys) {
        const value = source?.[key];
        if (value) return value;
      }
      return null;
    };

    const explicitDeliveryDateCandidates = (order: any) => {
      const shipment = order?.shipment || {};
      const metadata = shipment?.metadata && typeof shipment.metadata === "object" ? shipment.metadata : {};
      const publicTracking = metadata?.publicTracking || metadata?.public_tracking || {};
      const publicRaw = publicTracking?.raw || {};

      return [
        { value: order?.deliveredAt, source: "order.deliveredAt" },
        { value: order?.deliveryCompletedAt, source: "order.deliveryCompletedAt" },
        { value: order?.deliverySuccessAt, source: "order.deliverySuccessAt" },
        { value: order?.shippingCompletedAt, source: "order.shippingCompletedAt" },
        { value: order?.shippedSuccessAt, source: "order.shippedSuccessAt" },
        { value: shipment?.deliveredAt, source: "shipment.deliveredAt" },
        { value: shipment?.deliveryCompletedAt, source: "shipment.deliveryCompletedAt" },
        { value: shipment?.deliverySuccessAt, source: "shipment.deliverySuccessAt" },
        { value: shipment?.shippingCompletedAt, source: "shipment.shippingCompletedAt" },
        { value: shipment?.completedAt, source: "shipment.completedAt" },
        { value: shipment?.deliveredTime, source: "shipment.deliveredTime" },
        { value: shipment?.completedTime, source: "shipment.completedTime" },
        {
          value: pickFromObject(metadata, [
            "finish_date",
            "finishDate",
            "delivered_at",
            "deliveredAt",
            "delivery_completed_at",
            "deliveryCompletedAt",
            "delivery_success_at",
            "deliverySuccessAt",
            "completed_at",
            "completedAt",
          ]),
          source: "shipment.metadata.finish_date",
        },
        {
          value: pickFromObject(publicRaw, [
            "finish_date",
            "finishDate",
            "delivered_at",
            "deliveredAt",
            "delivery_completed_at",
            "deliveryCompletedAt",
            "completed_at",
            "completedAt",
          ]),
          source: "shipment.metadata.publicTracking.raw.finish_date",
        },
      ];
    };

    const normalizeDeliverySource = (source: string) =>
      source === "shipment.metadata.finish_date" ? "ghn.finish_date" : source;

    const getExplicitDeliveryInfo = (order: any) => {
      // Ưu tiên tuyệt đối mốc giao thành công thật của GHN/carrier.
      // Nếu finish_date nằm ngoài khoảng đang xem thì đơn đó KHÔNG được fallback về timeline manual_refresh trong ngày khác.
      for (const candidate of explicitDeliveryDateCandidates(order)) {
        if (!candidate.value) continue;
        const date = new Date(candidate.value);
        if (Number.isNaN(date.getTime())) continue;
        return {
          deliveryDate: candidate.value,
          deliveryDateSource: normalizeDeliverySource(candidate.source),
        };
      }
      return null;
    };

    const getTimelineDeliveryInfo = (order: any) => {
      const orderId = String(order?.id || "");
      const shipmentId = String(order?.shipment?.id || "");
      const event =
        (orderId && deliveredEventByOrderId.get(orderId)) ||
        (shipmentId && deliveredEventByShipmentId.get(shipmentId));

      if (event?.eventTime) {
        return {
          deliveryDate: event.eventTime,
          deliveryDateSource: `timeline:${event.source || "carrier"}`,
        };
      }

      return null;
    };

    const getDeliveryDebugInfo = (order: any) => {
      // Nếu đã xác nhận giao hàng bằng tay, ngày doanh thu chính là lúc bấm nút.
      // Ưu tiên hơn ngày đồng bộ cũ của hãng để không đưa doanh thu về nhầm ngày.
      const manual = order?.shipment?.metadata?.manualDeliveryConfirmation;
      if (manual?.confirmed === true && manual?.confirmedAt) {
        const date = new Date(manual.confirmedAt);
        if (!Number.isNaN(date.getTime())) {
          return { deliveryDate: manual.confirmedAt, deliveryDateSource: "manual_delivery_confirmation" };
        }
      }
      return (
        getExplicitDeliveryInfo(order) ||
        getTimelineDeliveryInfo(order) ||
        { deliveryDate: null, deliveryDateSource: null }
      );
    };

    const hasDeliveryDateInSelectedRange = (order: any) => {
      const info = getDeliveryDebugInfo(order);
      return Boolean(info.deliveryDate && inRange(info.deliveryDate));
    };

    const recentStart = new Date(safeStart);
    recentStart.setDate(recentStart.getDate() - 90);

    const recentOrders = await orderClient.findMany({
      where: { createdAt: { gte: recentStart, lte: safeEnd } },
      include: orderSelectInclude,
      orderBy: { createdAt: "desc" },
      take: 8000,
    });
    // Đơn Viettel Post cũ hơn 90 ngày vẫn phải vào doanh thu hôm nay khi bấm
    // xác nhận giao thành công. Nạp thêm đúng các đơn có event giao trong kỳ.
    const loadedIds = new Set(recentOrders.map((item: any) => String(item.id)));
    const missingIds = deliveredOrderIds.filter((id) => !loadedIds.has(String(id)));
    if (missingIds.length) {
      const olderDeliveredOrders = await orderClient.findMany({
        where: { id: { in: missingIds } },
        include: orderSelectInclude,
        take: 10000,
      });
      recentOrders.push(...olderDeliveredOrders);
    }

    const successOrders = recentOrders.filter((order: any) => {
      if (isCancelled(order)) return false;
      if (!isDelivered(order)) return false;

      // Chỉ tính doanh thu giao thành công vào đúng ngày giao thật.
      // Ưu tiên finish_date của GHN; timeline carrier chỉ là fallback.
      // Không dùng updatedAt/lastSyncedAt và không cho timeline manual_refresh kéo đơn sang sai ngày.
      return hasDeliveryDateInSelectedRange(order);
    });

    const posCreated = createdOrders.filter(isPosOrder);
    const facebookCreated = createdOrders.filter((order: any) => !isPosOrder(order) && isFacebookOrder(order));
    const otherCreated = createdOrders.filter((order: any) => !isPosOrder(order) && !isFacebookOrder(order));

    const posSuccess = createdOrders.filter((order: any) => !isCancelled(order) && isPosOrder(order) && (isPaid(order) || isDelivered(order)));
    const facebookDelivered = successOrders.filter((order: any) => !isPosOrder(order) && isFacebookOrder(order) && isDelivered(order));
    const otherDelivered = successOrders.filter((order: any) => !isPosOrder(order) && !isFacebookOrder(order) && isDelivered(order));

    const sumAmount = (orders: any[]) => orders.reduce((sum, order) => sum + amountOf(order), 0);

    const qtyOfItem = (item: any) => Number(item?.qty ?? item?.quantity ?? 0) || 0;
    const unitCostOfItem = (item: any) => {
      const candidates = [
        item?.costPrice,
        item?.unitCost,
        item?.cost,
        item?.purchasePrice,
        item?.variant?.costPrice,
        item?.variant?.purchasePrice,
        item?.variant?.importPrice,
      ];
      for (const value of candidates) {
        const parsed = Number(value || 0);
        if (Number.isFinite(parsed) && parsed > 0) return parsed;
      }
      return 0;
    };
    const costOfOrder = (order: any) => {
      const items = Array.isArray(order?.items) ? order.items : [];
      return items.reduce((sum: number, item: any) => sum + unitCostOfItem(item) * qtyOfItem(item), 0);
    };
    const sumCost = (orders: any[]) => orders.reduce((sum, order) => sum + costOfOrder(order), 0);

    const normalizeOrder = (order: any) => ({
      ...order,
      shippingStatus: order?.shipment?.shippingStatus || order?.shippingStatus || null,
      shipmentStatus: order?.shipment?.shippingStatus || order?.shipmentStatus || null,
      carrierStatus: order?.shipment?.partnerStatus || order?.carrierStatus || null,
      carrierStatusName: order?.shipment?.partnerStatus || order?.carrierStatusName || null,
      ahamoveStatus: order?.shipment?.ahamoveStatus || null,
      ahamoveSubStatus: order?.shipment?.ahamoveSubStatus || null,
    });

    const debugDeliveredSamples = facebookDelivered.slice(0, 20).map((order: any) => {
      const debug = getDeliveryDebugInfo(order);
      return {
        orderId: order?.id || null,
        orderCode: order?.orderCode || order?.code || null,
        salesChannel: order?.salesChannel || order?.channel || null,
        trackingCode: order?.shipment?.trackingCode || null,
        amount: amountOf(order),
        cost: costOfOrder(order),
        costRate: amountOf(order) > 0 ? Number(((costOfOrder(order) / amountOf(order)) * 100).toFixed(1)) : 0,
        status: order?.status || null,
        fulfillmentStatus: order?.fulfillmentStatus || null,
        shippingStatus: order?.shipment?.shippingStatus || null,
        partnerStatus: order?.shipment?.partnerStatus || null,
        deliveryDate: debug.deliveryDate,
        deliveryDateSource: debug.deliveryDateSource,
        shipmentUpdatedAt: order?.shipment?.updatedAt || null,
        lastSyncedAt: order?.shipment?.lastSyncedAt || null,
        metadataFinishDate: order?.shipment?.metadata?.finish_date || order?.shipment?.metadata?.finishDate || null,
      };
    });

    const localDayKey = (value?: Date | string | null) => {
      if (!value) return "";
      const date = new Date(value);
      if (Number.isNaN(date.getTime())) return "";
      return ymd(date);
    };

    const upsertDailySuccessRow = (
      map: Map<string, any>,
      dateKey: string,
      bucket: "pos" | "facebook" | "other",
      order: any,
    ) => {
      if (!dateKey) return;
      const current =
        map.get(dateKey) || {
          date: dateKey,
          successOrders: 0,
          successAmount: 0,
          successCost: 0,
          posOrders: 0,
          posAmount: 0,
          posCost: 0,
          facebookDeliveredOrders: 0,
          facebookDeliveredAmount: 0,
          facebookDeliveredCost: 0,
          otherDeliveredOrders: 0,
          otherDeliveredAmount: 0,
          otherDeliveredCost: 0,
        };

      const amount = amountOf(order);
      const cost = costOfOrder(order);
      current.successOrders += 1;
      current.successAmount += amount;
      current.successCost += cost;

      if (bucket === "pos") {
        current.posOrders += 1;
        current.posAmount += amount;
        current.posCost += cost;
      } else if (bucket === "facebook") {
        current.facebookDeliveredOrders += 1;
        current.facebookDeliveredAmount += amount;
        current.facebookDeliveredCost += cost;
      } else {
        current.otherDeliveredOrders += 1;
        current.otherDeliveredAmount += amount;
        current.otherDeliveredCost += cost;
      }

      map.set(dateKey, current);
    };

    const dailySuccessMap = new Map<string, any>();

    for (const order of posSuccess) {
      const posDate =
        order?.soldAt ||
        order?.paidAt ||
        order?.completedAt ||
        order?.updatedAt ||
        order?.createdAt;
      const dateKey = localDayKey(posDate);
      if (dateKey && inRange(posDate)) {
        upsertDailySuccessRow(dailySuccessMap, dateKey, "pos", order);
      }
    }

    for (const order of facebookDelivered) {
      const debug = getDeliveryDebugInfo(order);
      const dateKey = localDayKey(debug.deliveryDate);
      if (dateKey) {
        upsertDailySuccessRow(dailySuccessMap, dateKey, "facebook", order);
      }
    }

    for (const order of otherDelivered) {
      const debug = getDeliveryDebugInfo(order);
      const dateKey = localDayKey(debug.deliveryDate);
      if (dateKey) {
        upsertDailySuccessRow(dailySuccessMap, dateKey, "other", order);
      }
    }

    const dailySuccessRows = Array.from(dailySuccessMap.values()).sort((a, b) =>
      String(a.date) < String(b.date) ? 1 : -1,
    );

    return {
      range,
      fromDate: ymd(safeStart),
      toDate: ymd(safeEnd),
      generatedAt: new Date().toISOString(),
      orderCreated: {
        total: createdOrders.length,
        amount: sumAmount(createdOrders),
        pos: { orders: posCreated.length, amount: sumAmount(posCreated) },
        facebook: { orders: facebookCreated.length, amount: sumAmount(facebookCreated) },
        other: { orders: otherCreated.length, amount: sumAmount(otherCreated) },
      },
      revenueSuccess: {
        totalOrders: posSuccess.length + facebookDelivered.length + otherDelivered.length,
        totalAmount: sumAmount(posSuccess) + sumAmount(facebookDelivered) + sumAmount(otherDelivered),
        totalCost: sumCost(posSuccess) + sumCost(facebookDelivered) + sumCost(otherDelivered),
        pos: { orders: posSuccess.length, amount: sumAmount(posSuccess), cost: sumCost(posSuccess) },
        facebookDelivered: { orders: facebookDelivered.length, amount: sumAmount(facebookDelivered), cost: sumCost(facebookDelivered) },
        otherDelivered: { orders: otherDelivered.length, amount: sumAmount(otherDelivered), cost: sumCost(otherDelivered) },
      },
      dailySuccessRows,
      createdOrders: createdOrders.map(normalizeOrder),
      successOrders: [...posSuccess, ...facebookDelivered, ...otherDelivered].map(normalizeOrder),
      debugDeliveredSamples,
      deliverySource: {
        deliveredTimelineEvents: deliveredEvents?.length || 0,
        ignoredSyntheticDeliveredEvents: Math.max((rawDeliveredEvents?.length || 0) - (deliveredEvents?.length || 0), 0),
        note: "POS thành công lấy từ đơn POS đã paid/completed. Facebook giao thành công lấy theo mốc giao thật từ GHN/timeline carrier hoặc finish_date, không lấy updatedAt/lastSyncedAt của cron/backfill. Giá vốn lấy theo đúng tập đơn thành công trong ngày.",
      },
    };
  }


  async track(dto: TrackShipmentDto) {
    return this.ghnClient.getOrderDetail(dto.orderCode, dto.clientOrderCode);
  }

  async ghnProvinces() {
    return this.ghnClient.getProvinces();
  }

  async ghnDistricts(provinceId?: number) {
    return this.ghnClient.getDistricts(provinceId);
  }

  async ghnWards(districtId: number) {
    return this.ghnClient.getWards(districtId);
  }

  async quoteSpx(body: any) {
    return this.spxService.quoteSpx(body);
  }

  async createSpxShipment(orderId: string, dto: any, user?: any) {
    const order = await this.prisma.order.findUnique({ where: { id: orderId } });
    const prepaid = order ? await this.requirePaidWebsiteQr(order) : false;
    return this.spxService.createSpxShipment(orderId, prepaid ? { ...dto, codAmount: 0 } : dto, user);
  }

  async trackSpxByShipmentId(id: string) {
    return this.spxService.trackSpxByShipmentId(id);
  }

  async cancelSpxShipmentByOrderId(orderId: string, user: any) {
    return this.spxService.cancelSpxShipmentByOrderId(orderId, user);
  }

}