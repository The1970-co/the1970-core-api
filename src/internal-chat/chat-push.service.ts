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
function compact(value: string, limit: number) {
  const chars = Array.from(
    value
      .replace(/[\u0000-\u001f\u007f\u202a-\u202e\u2066-\u2069\s]+/gu, " ")
      .trim(),
  );
  return chars.length <= limit
    ? chars.join("")
    : chars.slice(0, limit - 1).join("") + "…";
}

export function preview(
  room: { kind: string; title: string },
  post: {
    name: string;
    body: string;
    filename: string | null;
    assignee: string | null;
    card: unknown;
  },
) {
  const card = post.card as {
    title?: string;
    chatV2?: { removed?: boolean };
  } | null;
  if (card?.chatV2?.removed) return null;
  const sender = compact(post.name, 42) || "Nhân viên";
  const group = room.kind === "dm" ? "" : compact(room.title, 42);
  const title = group ? sender + " · " + group : sender;
  const labels: Record<string, string> = {
    finance: "sổ quỹ",
    orders: "đơn hàng",
    stock: "chuyển kho",
  };
  const topic = labels[room.kind];
  // Keep business snapshots and attached file names out of notification payloads.
  if (card?.title)
    return {
      title,
      body: "Đã chia sẻ " + (topic || "một phiếu công việc") + ".",
    };
  const file = post.filename;
  const content = file && file === post.body ? "" : post.body;
  const kind = file
    ? /\.(jpg|jpeg|png|gif|webp|heic)$/i.test(file)
      ? "ảnh"
      : /\.(m4a|aac|mp3|wav|ogg|webm)$/i.test(file)
        ? "tin nhắn thoại"
        : /\.(mov|mp4)$/i.test(file)
          ? "video"
          : "tệp đính kèm"
    : "";
  const prefix = post.assignee
    ? "Giao việc · "
    : file && content
      ? "Đã gửi " + kind + " · "
      : "";
  const body =
    compact(prefix + content, 120) ||
    (file ? "Đã gửi " + kind + "." : "Tin nhắn mới");
  return { title, body };
}

@Injectable()
export class ChatPushService {
  private log = new Logger("ChatPush");
  constructor(
    private db: PrismaService,
    private mobile: MobilePushService,
  ) {}
  dispatch(post: { id: number; roomId: string; author: string }) {
    queueMicrotask(() => {
      void this.deliver(post).catch(() =>
        this.log.warn("Chat push failed for post " + post.id),
      );
    });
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
    const [devices, room] = await Promise.all([
      this.db.mobilePushToken.findMany({
        where: {
          platform: "ios",
          provider: "apns",
          isActive: true,
          userId: { not: author },
          deviceId: { startsWith: "chat3:" },
        },
        select: { id: true, userId: true, staffId: true, deviceId: true },
      }),
      this.db.internalRoom.findUnique({ where: { id: roomId } }),
    ]);
    if (!devices.length)
      return this.log.debug("SKIP_NO_OTHER_REGISTERED_DEVICE post=" + id);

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
    const [staff, branches, department, reads, config] = await Promise.all([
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
      this.db.systemSetting.findUnique({
        where: { key: "chat.preferences.v1:" + roomId },
        select: { value: true },
      }),
    ]);
    const muted = new Set(
      (config?.value as { muted?: string[] } | null)?.muted || [],
    );
    const active = branches.map((b) => b.id);
    const targets = devices.filter((t) => {
      const u = staff.find((s) => s.id === t.userId);
      if (
        !u ||
        muted.has(u.id) ||
        u.id !== t.staffId ||
        reads.some((r) => r.staffId === u.id)
      )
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
    if (!targets.length) return;
    // Recheck the saved post before dispatch so edits and recalls are respected.
    const message = await this.db.internalPost.findFirst({
      where: { id, roomId, author },
      select: {
        name: true,
        body: true,
        filename: true,
        assignee: true,
        card: true,
      },
    });
    if (!message) return;
    const alias = (config?.value as { alias?: string } | null)?.alias;
    const alert = preview(alias ? { ...room, title: alias } : room, message);
    if (!alert) return;
    for (let i = 0; i < targets.length; i += 6) {
      await Promise.all(
        targets.slice(i, i + 6).map(async (t) => {
          try {
            const result = await this.mobile.notifyReport(
              t.userId!,
              alert.title,
              alert.body,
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
