import { PrismaService } from "../prisma/prisma.service";
import { can } from "../internal-chat/policy";
import { chatDevice, safeReason } from "../internal-chat/chat-push.service";
import { Logger, Body, Controller, Post, Req, UseGuards } from "@nestjs/common";
import { Request } from "express";
import { JwtGuard } from "../auth/jwt.guard";
import { MobilePushService } from "./mobile-push.service";

@UseGuards(JwtGuard)
@Controller("mobile/push")
export class MobilePushController {
  constructor(
    private readonly mobilePushService: MobilePushService,
    private db: PrismaService,
  ) {}
  private tests = new Map<string, number>();
  @Post("chat-test")
  async test(@Req() req: Request & { user?: any }, @Body() body: any) {
    const user = req.user;
    if (
      !user?.id ||
      !user.sessionId ||
      !can(user, "menu.internal_chat") ||
      typeof body?.token !== "string" ||
      !body.token
    )
      return { code: "NO_ACCESS" };
    const now = Date.now();
    for (const [id, until] of this.tests)
      if (until <= now) this.tests.delete(id);
    if (this.tests.has(user.id)) return { code: "WAIT" };
    this.tests.set(user.id, now + 20000);
    // Only target the authenticated user's own active device on the current session.
    const deviceId = chatDevice(
      user.sessionId,
      user.activeBranchId || user.branchId || "",
    );
    const lookup = () =>
      this.db.mobilePushToken.findFirst({
        where: {
          token: body.token,
          userId: user.id,
          staffId: user.id,
          isActive: true,
          platform: "ios",
          provider: "apns",
          deviceId,
        },
        select: { id: true },
      });
    if (!(await lookup())) return { code: "UNBOUND" };
    await new Promise((resolve) => setTimeout(resolve, 6000));
    const target = await lookup();
    if (
      !target ||
      !(await this.db.staffSession.count({
        where: {
          id: user.sessionId,
          staffId: user.id,
          sessionVersion: user.sessionVersion,
          revokedAt: null,
          expiresAt: { gt: new Date() },
        },
      }))
    )
      return { code: "UNBOUND" };
    const mode =
      process.env.APNS_PRODUCTION === "true" ? "production" : "sandbox";
    try {
      const result = await this.mobilePushService.notifyReport(
        user.id,
        "THE 1970 · Xem trước tin nhắn",
        "Tin thử V4.1 · Nếu đọc được dòng này, bản xem trước đang bật.",
        { type: "internal_chat_test" },
        target.id,
      );
      const code = result.sent
        ? "ACCEPTED"
        : safeReason(result.devices?.[0]?.reason);
      Logger.log("TEST " + mode + " " + code, "ChatPush");
      return { code, mode };
    } catch (e) {
      const code = String(e).includes("Missing APNS")
        ? "APNS_CONFIG"
        : "APNS_ERROR";
      Logger.warn("TEST " + mode + " " + code, "ChatPush");
      return { code, mode };
    }
  }

  @Post("register")
  register(@Req() req: Request & { user?: any }, @Body() body: any) {
    const user = req.user || {};

    return this.mobilePushService.registerToken({
      userId: user.id || user.userId || null,
      staffId: user.staffId || user.staffUserId || user.id || null,
      branchId: user.branchId || user.workingBranchId || null,
      platform: body.platform || "ios",
      provider: body.provider || "apns",
      token: body.token,
      deviceId:
        body.chatVersion === 3 && user.sessionId
          ? chatDevice(
              user.sessionId,
              user.activeBranchId || user.branchId || "",
            )
          : typeof body.deviceId === "string" &&
              !body.deviceId.startsWith("chat3:")
            ? body.deviceId || null
            : null,
      appVersion: body.appVersion || null,
    });
  }
}
