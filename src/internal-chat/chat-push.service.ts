import { Injectable, Logger } from "@nestjs/common";
import { createHash } from "node:crypto";
import { PrismaService } from "../prisma/prisma.service";
import { MobilePushService } from "../mobile-push/mobile-push.service";
import { admin, allowed } from "./policy";

// Keep the original branchId for existing order pushes. Never persist the session ID.
export function chatDevice(session: string, branch: string) {
  return (
    "chat3:" + createHash("sha256").update(session).digest("hex") + ":" + branch
  );
}
export function safeReason(reason: unknown) {
  return typeof reason === "string" && /^[a-zA-Z_]{2,48}$/.test(reason)
    ? reason
    : "APNS_REJECTED";
}
@Injectable()
export class ChatPushService {
  private log = new Logger("ChatPush");
  constructor(
    private db: PrismaService,
    private mobile: MobilePushService,
  ) {}
  dispatch(post: { id: number; roomId: string; author: string }) {
    setTimeout(() => {
      void this.deliver(post).catch(() =>
        this.log.warn("Chat push failed for post " + post.id),
      );
    }, 1200);
  }
  async deliver({
    id,
    roomId,
    author,
  }: {
    id: number;
    roomId: string;
    author: string;
  }) {
    const devices = await this.db.mobilePushToken.findMany({
      where: {
        platform: "ios",
        provider: "apns",
        isActive: true,
        userId: { not: author },
        deviceId: { startsWith: "chat3:" },
      },
      select: { id: true, userId: true, staffId: true, deviceId: true },
    });
    if (!devices.length)
      return this.log.debug("SKIP_NO_OTHER_REGISTERED_DEVICE post=" + id);
    const room = await this.db.internalRoom.findUnique({
      where: { id: roomId },
    });
    if (!room) return;
    const ids = [
      ...new Set(
        devices.flatMap((t) =>
          t.userId &&
          t.userId === t.staffId &&
          t.userId !== author &&
          (!["dm", "group"].includes(room.kind) ||
            room.members.includes(t.userId))
            ? [t.userId]
            : [],
        ),
      ),
    ];
    if (!ids.length) return this.log.debug("SKIP_NO_MEMBER_DEVICE post=" + id);
    const [staff, branches, department, reads] = await Promise.all([
      this.db.staffUser.findMany({
        where: { isActive: true, id: { in: ids } },
        select: {
          id: true,
          role: true,
          roles: true,
          branchPermissions: true,
          sessionVersion: true,
          departments: { select: { departmentId: true } },
          sessions: {
            where: { revokedAt: null, expiresAt: { gt: new Date() } },
            select: { id: true, sessionVersion: true },
          },
        },
      }),
      this.db.branch.findMany({
        where: { isActive: true },
        select: { id: true },
      }),
      room.departmentId
        ? this.db.department.findFirst({
            where: { id: room.departmentId, isActive: true },
            select: { id: true },
          })
        : null,
      this.db.internalRead.findMany({
        where: { roomId, last: { gte: id }, staffId: { in: ids } },
        select: { staffId: true },
      }),
    ]);
    const active = branches.map((b) => b.id);
    const targets = devices.filter((t) => {
      const u = staff.find((s) => s.id === t.userId);
      if (!u || u.id !== t.staffId || reads.some((r) => r.staffId === u.id))
        return false;
      const branch = t.deviceId!.split(":").slice(2).join(":");
      if (
        !u.sessions.some(
          (s) =>
            s.sessionVersion === u.sessionVersion &&
            chatDevice(s.id, branch) === t.deviceId,
        )
      )
        return false;
      const all = admin(u);
      if (!all && !active.includes(branch)) return false;
      return allowed(
        {
          ...u,
          activeBranchId: branch,
          branches: all ? active : [branch],
          depts:
            department &&
            (all || u.departments.some((m) => m.departmentId === department.id))
              ? [department.id]
              : [],
        },
        room,
      );
    });
    if (!targets.length)
      this.log.debug(
        "SKIP_READ_OR_SESSION_OR_ACCESS post=" + id + " read=" + reads.length,
      );
    for (let i = 0; i < targets.length; i += 6) {
      await Promise.all(
        targets.slice(i, i + 6).map(async (t) => {
          try {
            const result = await this.mobile.notifyReport(
              t.userId!,
              "Trao đổi nội bộ",
              "Bạn có tin nhắn mới.",
              { type: "internal_chat", roomId, messageId: id },
              t.id,
            );
            if (!result.sent)
              this.log.warn(
                "APNs " +
                  safeReason(result.devices?.[0]?.reason) +
                  " post=" +
                  id,
              );
            else this.log.debug("ACCEPTED post=" + id);
          } catch {
            this.log.warn("Could not send chat post " + id);
          }
        }),
      );
    }
  }
}
