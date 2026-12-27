import {
  ledger,
  readHours,
  writeHours,
  shiftCard,
  shiftTotals,
  validatePhoto,
} from "./shift-report";
import {
  Module,
  Controller,
  Get,
  Post,
  Param,
  Query,
  Req,
  Body,
  UseGuards,
  ForbiddenException,
  BadRequestException,
  HttpException,
  Header,
  ServiceUnavailableException,
  UseInterceptors,
  UploadedFile,
  Sse,
} from "@nestjs/common";
import { FileInterceptor } from "@nestjs/platform-express";
import { Interval } from "@nestjs/schedule";
import { Subject, filter, map, merge, timer, takeUntil } from "rxjs";
import { randomUUID } from "node:crypto";
import { PrismaService } from "../prisma/prisma.service";
import { JwtGuard } from "../auth/jwt.guard";
import { AuthModule } from "../auth/auth.module";
import { MobilePushModule } from "../mobile-push/mobile-push.module";
import { ChatPushService } from "./chat-push.service";
import { ChatStorage } from "./storage";
import { admin, allowed, can } from "./policy";
import type { InternalPost, InternalRoom, Prisma } from "@prisma/client";
function check(ok: unknown, msg = "Dữ liệu chưa hợp lệ."): asserts ok {
  if (!ok) throw new BadRequestException(msg);
}
function requireAccess(ok: unknown) {
  if (!ok) throw new ForbiddenException("Không có quyền trong kênh này.");
}
const labels: Record<string, string> = {
  branch: "Chi nhánh",
  finance: "Sổ quỹ",
  orders: "Đơn hàng",
  stock: "Chuyển kho",
};
const pick = (v: unknown) => (typeof v === "string" ? v.trim() : "");
// Keep business snapshots separate from user interactions in the existing JSON column.
function clean({ fileKey, nonce, card, ...p }: any) {
  const { chatV2, ...snapshot } = card || {};
  return { ...p, card: snapshot.title ? snapshot : null, meta: chatV2 || {} };
}
const postId = (v: any) => {
  const n = Number(v);
  check(Number.isSafeInteger(n) && n > 0 && n <= 2147483647);
  return n;
};
type Options = {
  alias?: string;
  theme?: string;
  emoji?: string;
  approval?: boolean;
  photo?: { key: string; version: string };
  names?: Record<string, string>;
  pending?: Record<string, string>;
  muted?: string[];
};
const avatarKey = (id: string) => "chat.avatar.v1:" + id;
const configKey = (room: string) => "chat.preferences.v1:" + room;
@Controller("internal-chat")
@UseGuards(JwtGuard)
export class ChatController {
  constructor(
    private db: PrismaService,
    private files: ChatStorage,
    private push: ChatPushService,
  ) {}
  private typing = new Subject<{ room: string; actor: string }>();
  private updates = new Subject<string>();
  private deleted = new Subject<{ room: string; id: number }>();
  private async scope(u: any) {
    requireAccess(can(u, "menu.internal_chat"));
    const [branches, depts] = await Promise.all([
      this.db.branch.findMany({
        where: {
          isActive: true,
          ...(!admin(u) ? { id: u.activeBranchId || " " } : {}),
        },
        select: { id: true, name: true },
      }),
      this.db.department.findMany({
        where: {
          isActive: true,
          ...(!admin(u) ? { members: { some: { staffId: u.id } } } : {}),
        },
        select: { id: true, name: true },
      }),
    ]);
    requireAccess(admin(u) || branches.length > 0);
    return {
      ...u,
      branches: branches.map((x) => x.id),
      depts: depts.map((x) => x.id),
      branchRows: branches,
      deptRows: depts,
    };
  }
  // Limited reporting is not finance chat membership.
  private reportOnly(s: any, r: InternalRoom) {
    return (
      r.kind === "finance" &&
      !!r.branchId &&
      r.branchId === s.activeBranchId &&
      s.branches.includes(r.branchId) &&
      !can(s, "finance.view") &&
      [
        "menu.internal_chat",
        "internal_chat.send",
        "internal_chat.assign",
      ].every((k) => can(s, k))
    );
  }
  private async room(u: any, id: string, report = false) {
    const [r, s] = await Promise.all([
      this.db.internalRoom.findUnique({ where: { id } }),
      this.scope(u),
    ]);
    if (!r || !(allowed(s, r) || (report && this.reportOnly(s, r))))
      throw new ForbiddenException();
    return r;
  }
  private async visible(u: any, reports = false) {
    const rooms = await this.db.internalRoom.findMany({
      where: {
        OR: [
          { kind: { in: ["notice", "all"] } },
          { branchId: { in: u.branches } },
          { departmentId: { in: u.depts } },
          { members: { has: u.id } },
        ],
      },
    });
    return rooms.filter(
      (r) => allowed(u, r) || (reports && this.reportOnly(u, r)),
    );
  }
  private async init(u: any) {
    const rows: Prisma.InternalRoomCreateManyInput[] = [
      { key: "notice", kind: "notice", title: "Thông báo chung" },
      { key: "all", kind: "all", title: "Toàn hệ thống" },
    ];
    for (const b of u.branchRows)
      for (const kind of Object.keys(labels))
        rows.push({ key: randomUUID(), kind, title: b.name, branchId: b.id });
    for (const d of u.deptRows)
      rows.push({
        key: "dept:" + d.id,
        kind: "dept",
        title: d.name,
        departmentId: d.id,
      });
    const existing = await this.db.internalRoom.count({
      where: {
        OR: [
          { kind: { in: ["all", "notice"] } },
          { branchId: { in: u.branches } },
          { departmentId: { in: u.depts } },
        ],
      },
    });
    if (existing < rows.length)
      await this.db.internalRoom.createMany({
        data: rows,
        skipDuplicates: true,
      });
  }
  @Get() async list(@Req() req: any) {
    const u = await this.scope(req.user);
    await this.init(u);
    const [rooms, people] = await Promise.all([
      this.visible(u, true),
      this.db.staffUser.findMany({
        where: { isActive: true },
        select: { id: true, name: true },
        orderBy: { name: "asc" },
      }),
    ]);
    const ids = rooms.filter((r) => !this.reportOnly(u, r)).map((r) => r.id);
    const [avatars, settings, counts] = await Promise.all([
      this.db.systemSetting.findMany({
        where: { key: { startsWith: "chat.avatar.v1:" } },
        select: { key: true, updatedAt: true },
      }),
      this.db.systemSetting.findMany({
        where: { key: { in: ids.map(configKey) } },
        select: { key: true, value: true },
      }),
      this.db.$queryRaw<
        {
          roomId: string;
          n: number;
          preview: string | null;
          sender: string | null;
          lastAuthor: string | null;
          at: Date | null;
          lastId: number | null;
          cursor: number | null;
        }[]
      >`SELECT h.id "roomId",r.last cursor,
    (SELECT count(*)::int FROM "InternalPost" m WHERE m."roomId"=h.id AND m.body<>'' AND m.id>coalesce(r.last,0) AND m.author<>${u.id}) n,
    p.preview,p."lastAuthor",p.sender,p."at",p."lastId"
    FROM "InternalRoom" h LEFT JOIN "InternalRead" r ON r."roomId"=h.id AND r."staffId"=${u.id}
    LEFT JOIN LATERAL (SELECT author "lastAuthor",CASE WHEN body=filename AND lower(filename) ~ '[.](jpg|jpeg|png|webp)$' THEN 'Ảnh' ELSE left(body,96) END preview, CASE WHEN author=${u.id} THEN 'Bạn' ELSE name END sender,
      created AS "at",id "lastId" FROM "InternalPost" WHERE "roomId"=h.id AND body<>'' ORDER BY id DESC LIMIT 1) p ON true
    WHERE h.id=ANY(${ids}::text[])`,
    ]);
    const versions = new Map(
      avatars.map((x) => [x.key, x.updatedAt?.toISOString()]),
    );
    const config = new Map(settings.map((x) => [x.key, x.value as Options]));
    return {
      me: u.id,
      admin: admin(u),
      assign: can(u, "internal_chat.assign"),
      people: people.map((p) => ({
        ...p,
        avatar: versions.get(avatarKey(p.id)),
      })),
      rooms: rooms.map((r) => {
        const opt = config.get(configKey(r.id));
        const info = counts.find((c) => c.roomId === r.id);
        const title = r.branchId
          ? labels[r.kind] +
            " · " +
            u.branchRows.find((b: any) => b.id === r.branchId)?.name
          : r.kind === "dept"
            ? u.deptRows.find((d: any) => d.id === r.departmentId)?.name
            : r.kind === "dm"
              ? people.find((p) => p.id !== u.id && r.members.includes(p.id))
                  ?.name || "Tài khoản đã nghỉ"
              : r.title;
        return {
          id: r.id,
          kind: r.kind,
          title: opt?.alias || title,
          originalTitle: opt?.alias ? title : undefined,
          muted: opt?.muted?.includes(u.id),
          ...(r.kind !== "dm"
            ? {
                theme: opt?.theme,
                emoji: opt?.emoji,
                photo: opt?.photo?.version,
                approval: opt?.approval !== false,
                names: Object.fromEntries(
                  Object.entries(opt?.names || {}).filter(
                    ([k]) => r.kind !== "group" || r.members.includes(k),
                  ),
                ),
                pending:
                  r.kind === "group" && admin(u)
                    ? Object.fromEntries(
                        Object.entries(opt?.pending || {}).filter(
                          ([k]) => !r.members.includes(k),
                        ),
                      )
                    : undefined,
              }
            : {}),
          reportOnly: this.reportOnly(u, r),
          revision: this.reportOnly(u, r) ? 0 : r.revision,
          branch: r.branchId
            ? u.branchRows.find((b: any) => b.id === r.branchId)?.name
            : null,
          preview: info?.preview,
          sender: info?.sender,
          lastAuthor: info?.lastAuthor,
          at: info?.at,
          lastId: info?.lastId,
          cursor: info?.cursor,
          members: r.members,
          unread: info?.n || 0,
          send:
            !this.reportOnly(u, r) &&
            can(u, "internal_chat.send") &&
            (r.kind !== "notice" || admin(u)),
        };
      }),
    };
  }
  @Sse("events") async events(@Req() req: any) {
    const u = await this.scope(req.user);
    await this.init(u);
    const ids = new Set((await this.visible(u)).map((r) => r.id));
    return merge(
      this.deleted.pipe(
        filter((e) => ids.has(e.room)),
        map((e) => ({ data: "deleted:" + e.room + ":" + e.id })),
      ),
      this.typing.pipe(
        filter((t) => t.actor !== u.id && ids.has(t.room)),
        map((t) => ({ data: "typing:" + t.room })),
      ),
      merge(
        timer(0, 45000),
        this.updates.pipe(
          filter((id) => id === "!avatars" || ids.has(id) || id === "@" + u.id),
        ),
      ).pipe(
        map((id) => ({
          data:
            req.query?.fast === "1" && typeof id === "string" && ids.has(id)
              ? "sync:" + id
              : "sync",
        })),
      ),
    ).pipe(
      takeUntil(
        merge(
          timer(115000),
          this.updates.pipe(filter((id) => id === "@" + u.id)),
        ),
      ),
    );
  }
  @Post(":id/typing") async typingNow(
    @Req() req: any,
    @Param("id") id: string,
  ) {
    const r = await this.room(req.user, id);
    requireAccess(
      can(req.user, "internal_chat.send") &&
        (r.kind !== "notice" || admin(req.user)),
    );
    this.typing.next({ room: id, actor: req.user.id });
    return { ok: true };
  }
  @Post("storage-check")
  async storageCheck(@Req() req: any) {
    requireAccess(admin(req.user));
    return this.files.probe();
  }
  @Get("avatar/:staffId")
  async avatar(@Req() req: any, @Param("staffId") id: string) {
    await this.scope(req.user);
    requireAccess(
      await this.db.staffUser.count({ where: { id, isActive: true } }),
    );
    const row = await this.db.systemSetting.findUnique({
      where: { key: avatarKey(id) },
      select: { value: true },
    });
    return { jpeg: typeof row?.value === "string" ? row.value : null };
  }
  @Post("avatar")
  @UseInterceptors(
    FileInterceptor("file", {
      limits: { files: 1, fileSize: 100000, fields: 3 },
    }),
  )
  async changeAvatar(
    @Req() req: any,
    @Body() b: any,
    @UploadedFile() file?: any,
  ) {
    const u = await this.scope(req.user);
    requireAccess(b?.expectedAuthor === u.id);
    const key = avatarKey(u.id);
    if (b?.remove === "1" && !file) {
      await this.db.systemSetting.deleteMany({ where: { key } });
    } else {
      const buf = file?.buffer;
      check(
        Buffer.isBuffer(buf) &&
          buf.length >= 4 &&
          buf.length <= 100000 &&
          buf.readUInt16BE(0) === 0xffd8 &&
          buf.readUInt16BE(buf.length - 2) === 0xffd9,
        "Ảnh đại diện cần là JPG tối đa 100 KB.",
      );
      const value = buf.toString("base64");
      await this.db.systemSetting.upsert({
        where: { key },
        create: { key, value },
        update: { value },
      });
    }
    this.updates.next("!avatars");
    return { ok: true };
  }
  @Get("group-options")
  async groupOptions(@Req() req: any) {
    requireAccess(admin(req.user));
    const branches = await this.db.branch.findMany({
      where: { isActive: true },
      select: { id: true, name: true },
      orderBy: { name: "asc" },
    });
    const main = await this.db.staffUser.findMany({
      where: { isActive: true },
      select: { id: true, branchId: true },
    });
    const links = await this.db.staffBranchPermission.findMany({
      where: { branchId: { in: branches.map((x) => x.id) }, canView: true },
      select: { branchId: true, staffId: true },
    });
    return branches.map((b) => ({
      ...b,
      members: [
        ...new Set([
          ...main.filter((x) => x.branchId === b.id).map((x) => x.id),
          ...links.filter((l) => l.branchId === b.id).map((l) => l.staffId),
        ]),
      ],
    }));
  }
  // Compute access at read time. Never copy a system roster into InternalRoom.members.
  private async roster(r: InternalRoom, target?: string) {
    const [branches, staff] = await Promise.all([
      this.db.branch.findMany({
        where: { isActive: true, ...(r.branchId ? { id: r.branchId } : {}) },
        select: { id: true },
      }),
      this.db.staffUser.findMany({
        where: { isActive: true, ...(target ? { id: target } : {}) },
        select: {
          id: true,
          role: true,
          roles: true,
          branchPermissions: true,
          departments: { select: { departmentId: true } },
        },
      }),
    ]);
    return staff
      .filter(
        (u) =>
          admin(u) ||
          branches.some((b) => {
            const grant = u.branchPermissions.find((p) => p.branchId === b.id);
            return (
              grant?.canView &&
              allowed(
                {
                  ...u,
                  activeBranchId: b.id,
                  branches: [b.id],
                  depts: u.departments.map((d) => d.departmentId),
                },
                r,
              )
            );
          }),
      )
      .map((u) => u.id);
  }
  @Get(":id/roster")
  async systemRoster(@Req() req: any, @Param("id") id: string) {
    const r = await this.room(req.user, id);
    requireAccess(!["group", "dm"].includes(r.kind));
    return this.roster(r);
  }
  @Get(":id/photo")
  async photo(@Req() req: any, @Param("id") id: string) {
    const room = await this.room(req.user, id);
    requireAccess(room.kind !== "dm");
    const config = await this.db.systemSetting.findUnique({
      where: { key: configKey(id) },
      select: { value: true },
    });
    const photo = (config?.value as Options | null)?.photo;
    check(photo, "Nhóm chưa có ảnh.");
    return { url: await this.files.url(photo!.key, "avatar.jpg") };
  }

  @Post(":id/customize")
  @UseInterceptors(
    FileInterceptor("file", {
      limits: { files: 1, fileSize: 500000, fields: 6 },
    }),
  )
  async customize(
    @Req() req: any,
    @Param("id") id: string,
    @Body() b: any,
    @UploadedFile() file?: any,
  ) {
    const u = req.user,
      room = await this.room(u, id),
      action = pick(b?.action);
    const manage = admin(u);
    if (action !== "mute") {
      requireAccess(
        room.kind === "group"
          ? manage || (action === "invite" && can(u, "internal_chat.send"))
          : room.kind !== "dm" &&
              manage &&
              [
                "alias",
                "resetAlias",
                "theme",
                "emoji",
                "photo",
                "clearPhoto",
                "nickname",
              ].includes(action),
      );
    }
    if (action === "nickname" && room.kind !== "group") {
      const target = pick(b.staff);
      check(
        target && (await this.roster(room, target)).includes(target),
        "Nhân viên không thuộc kênh này.",
      );
    }
    let uploaded: string | undefined;
    if (action === "photo") {
      const bytes = file?.buffer;
      check(
        Buffer.isBuffer(bytes) &&
          bytes[0] === 255 &&
          bytes[1] === 216 &&
          bytes[2] === 255,
        "Chọn ảnh JPG hợp lệ.",
      );
      uploaded = (
        await this.files.put({ originalname: "avatar.jpg", buffer: bytes })
      ).fileKey;
    }
    const key = configKey(id);
    let remove: string | undefined,
      added = "",
      queued = false;
    try {
      await this.db.$transaction(async (tx) => {
        const r = await tx.internalRoom.update({
          where: { id },
          data: { revision: { increment: 1 } },
        });
        if (["dm", "group"].includes(r.kind))
          requireAccess(r.members.includes(u.id));
        const row = await tx.systemSetting.findUnique({
          where: { key },
          select: { value: true },
        });
        const opt: Options = { ...((row?.value as Options | null) || {}) };
        const value = pick(b.value),
          target = pick(b.staff);
        switch (action) {
          case "alias":
            check(
              value && value.length <= 80,
              "Tên nhóm cần từ 1 đến 80 ký tự.",
            );
            opt.alias = value;
            break;
          case "resetAlias":
            delete opt.alias;
            break;
          case "mute": {
            check(typeof b.value === "boolean");
            const muted = new Set(opt.muted || []);
            if (b.value) muted.add(u.id);
            else muted.delete(u.id);
            opt.muted = [...muted];
            break;
          }
          case "theme":
            check(
              /^t(0[1-9]|1[0-9]|2[0-4])$/.test(value) ||
                ["blue", "plum", "forest", "berry", "amber", "ink"].includes(
                  value,
                ),
            );
            opt.theme = value;
            break;
          case "emoji":
            check(
              [
                "👍",
                "❤️",
                "🔥",
                "👏",
                "✅",
                "😂",
                "😍",
                "🎉",
                "👌",
                "💪",
                "🙏",
                "🚀",
              ].includes(value),
            );
            opt.emoji = value;
            break;
          case "photo":
          case "clearPhoto":
            remove = opt.photo?.key;
            if (uploaded) opt.photo = { key: uploaded, version: randomUUID() };
            else delete opt.photo;
            break;
          case "nickname": {
            check(
              (r.kind !== "group" || r.members.includes(target)) &&
                typeof b.value === "string" &&
                value.length <= 32,
            );
            const names = { ...opt.names };
            if (value) names[target] = value;
            else delete names[target];
            opt.names = names;
            break;
          }
          case "approval":
            check(typeof b.value === "boolean");
            opt.approval = b.value;
            break;
          case "approve":
          case "reject":
          case "invite": {
            check(target && target !== u.id);
            const pending = { ...opt.pending };
            if (action !== "invite")
              check(Object.hasOwn(pending, target), "Yêu cầu đã được xử lý.");
            if (action === "reject") {
              delete pending[target];
              opt.pending = pending;
              break;
            }
            check(!r.members.includes(target), "Nhân viên đã có trong nhóm.");
            check(
              await tx.staffUser.count({
                where: { id: target, isActive: true },
              }),
              "Nhân viên không còn hoạt động.",
            );
            if (!manage && opt.approval !== false) {
              check(!Object.hasOwn(pending, target), "Yêu cầu đang chờ duyệt.");
              pending[target] = u.id;
              queued = true;
            } else {
              delete pending[target];
              check(r.members.length < 5000);
              await tx.internalRoom.update({
                where: { id },
                data: { members: { push: target } },
              });
              added = target;
            }
            opt.pending = pending;
            break;
          }
          default:
            throw new BadRequestException("Tùy chọn không hợp lệ.");
        }
        await tx.systemSetting.upsert({
          where: { key },
          create: { key, value: opt },
          update: { value: opt },
        });
      });
    } catch (e) {
      if (uploaded) await this.files.remove(uploaded).catch(() => {});
      throw e;
    }
    this.updates.next(id);
    if (added) this.updates.next("@" + added);
    if (remove)
      await this.files
        .remove(remove)
        .catch(() => console.warn("Không dọn được ảnh nhóm cũ", id));
    return { ok: true, queued };
  }

  @Post(":id/rename")
  async rename(@Req() req: any, @Param("id") id: string, @Body() b: any) {
    requireAccess(admin(req.user));
    const room = await this.room(req.user, id);
    requireAccess(room.kind !== "dm");
    const title = pick(b?.title);
    check(title && title.length <= 80, "Tên nhóm cần từ 1 đến 80 ký tự.");
    if (room.kind !== "group") {
      await this.customize(req, id, { action: "alias", value: title });
      return { id };
    }
    const updated = await this.db.internalRoom.updateMany({
      where: { id, kind: "group", members: { has: req.user.id } },
      data: { title, revision: { increment: 1 } },
    });
    requireAccess(updated.count === 1);
    this.updates.next(id);
    return { id };
  }
  @Post("rooms") async create(@Req() req: any, @Body() b: any) {
    const u = await this.scope(req.user);
    requireAccess(can(u, "internal_chat.send"));
    check(
      Array.isArray(b?.members) &&
        b.members.length <= 5000 &&
        b.members.every((x: any) => typeof x === "string"),
    );
    const members = Array.from(new Set<string>([u.id, ...b.members])).sort();
    check(
      members.length > 1 &&
        (await this.db.staffUser.count({
          where: { id: { in: members }, isActive: true },
        })) === members.length,
    );
    const dm = b.kind === "dm",
      title = pick(b.title);
    requireAccess(dm || admin(u));
    check(dm ? members.length === 2 : title.length > 0 && title.length <= 80);
    let room: InternalRoom;
    if (b.id) {
      const old = await this.room(u, pick(b.id));
      requireAccess(!dm && old.kind === "group");
      room = await this.db.internalRoom.update({
        where: { id: old.id },
        data: { title, members, revision: { increment: 1 } },
      });
      this.updates.next(old.id);
    } else {
      const key = dm ? "dm:" + JSON.stringify(members) : randomUUID();
      room = await this.db.internalRoom.upsert({
        where: { key },
        create: {
          key,
          kind: dm ? "dm" : "group",
          title: dm ? "" : title,
          members,
        },
        update: {},
      });
    }
    members.forEach((id) => this.updates.next("@" + id));
    return { id: room.id };
  }
  @Header("Cache-Control", "private, no-store")
  @Get(":id/posts")
  async posts(@Req() req: any, @Param("id") id: string, @Query() q: any) {
    const r = await this.room(req.user, id, q.mode === "my-shifts");
    const media = [
      ".jpg",
      ".jpeg",
      ".png",
      ".webp",
      ".mov",
      ".mp4",
      ".m4a",
      ".mp3",
      ".webm",
    ].map((ext) => ({
      filename: { endsWith: ext, mode: "insensitive" as const },
    }));
    const where: Prisma.InternalPostWhereInput = {
      roomId: id,
      ...(q.before ? { id: { lt: postId(q.before) } } : {}),
      body: pick(q.q)
        ? { not: "", contains: pick(q.q).slice(0, 100), mode: "insensitive" }
        : { not: "" },
      ...(q.mode === "my-shifts"
        ? {
            author: req.user.id,
            card: { path: ["shiftReport", "confirmed"], equals: true },
          }
        : {}),
      ...(q.mode === "gallery"
        ? { fileKey: { not: null }, OR: media.slice(0, 4) }
        : {}),
      ...(q.mode === "media" ? { fileKey: { not: null }, OR: media } : {}),
      ...(q.mode === "documents"
        ? { fileKey: { not: null }, NOT: { OR: media } }
        : {}),
      ...(q.mode === "links"
        ? {
            OR: ["https://", "http://"].map((v) => ({
              body: { contains: v, mode: "insensitive" as const },
            })),
          }
        : {}),
      ...(q.mode === "files" ? { fileKey: { not: null } } : {}),
      ...(q.mode === "pin"
        ? { pinned: true }
        : q.mode === "task"
          ? { assignee: { not: null } }
          : {}),
    };
    const [items, reads] = await Promise.all([
      this.db.internalPost.findMany({
        where,
        take: 41,
        orderBy: { id: "desc" },
      }),
      q.mode === "my-shifts"
        ? Promise.resolve<Array<{ last: number; staffId: string }>>([])
        : this.db.internalRead.findMany({
            where: { roomId: id, staffId: { not: req.user.id } },
            select: { last: true, staffId: true },
          }),
    ]);
    const page = items.slice(0, 40).reverse();
    const replies = page.flatMap((p) => (p.reply ? [p.reply] : []));
    const quotes: { id: number; body: string; name: string }[] = replies.length
      ? await this.db.internalPost
          .findMany({
            where: { roomId: r.id, body: { not: "" }, id: { in: replies } },
            select: { id: true, body: true, name: true, filename: true },
          })
          .then((rows) =>
            rows.map(({ id, body, name, filename }) => ({
              id,
              name,
              body:
                filename === body && /[.](png|jpe?g|webp)$/i.test(body)
                  ? "Ảnh"
                  : body,
            })),
          )
      : [];
    return {
      more: items.length > 40,
      receipts: reads,
      items: await Promise.all(
        page.map(async (p) => ({
          ...(q.photos === "1" &&
          p.fileKey &&
          p.filename &&
          /[.](png|jpe?g|webp)$/i.test(p.filename)
            ? {
                photoUrl: await Promise.resolve()
                  .then(() => this.files.url(p.fileKey!, p.filename))
                  .catch(() => undefined),
              }
            : {}),
          ...clean(p),
          ...(p.fileKey && /^album-[a-f0-9]{32}-[0-7]$/.test(p.nonce || "")
            ? {
                album: p.nonce!.slice(6, 38),
                position: Number(p.nonce!.slice(-1)),
              }
            : {}),
          ...(p.author === req.user.id ? { clientNonce: p.nonce } : {}),
          quote: quotes.find((x) => x.id === p.reply),
          seen: reads.filter((x) => x.last >= p.id).length,
        })),
      ),
    };
  }
  @Post(":id/read") async read(
    @Req() req: any,
    @Param("id") id: string,
    @Body() b: any,
  ) {
    await this.room(req.user, id);
    const last = postId(b.last),
      staff = req.user.id;
    check(
      await this.db.internalPost.count({ where: { id: last, roomId: id } }),
    );
    const changed = await this.db
      .$executeRaw`INSERT INTO "InternalRead" ("roomId","staffId","last") VALUES (${id},${staff},${last}::int) ON CONFLICT ("roomId","staffId") DO UPDATE SET "last"=excluded.last WHERE "InternalRead".last < excluded.last`;
    if (changed) this.updates.next(id);
    return { ok: true };
  }
  private async snapshot(r: InternalRoom, ref: string) {
    const branchId = r.branchId;
    check(branchId && ref.length <= 80);
    if (r.kind === "finance") {
      const date = new Date(ref + "T00:00:00Z");
      check(
        /^\d{4}-\d\d-\d\d$/.test(ref) &&
          Number.isFinite(+date) &&
          date.toISOString().startsWith(ref),
      );
      const lines = await this.db.dailyCashBalance.findMany({
        where: { branchId, date, status: "LOCKED" },
        orderBy: { paymentSourceId: "asc" },
        select: {
          paymentSourceId: true,
          totalReceipt: true,
          totalPayment: true,
          closingBalance: true,
          differenceAmount: true,
        },
      });
      check(lines.length, "Ngày này chưa có nguồn tiền đã chốt.");
      const sources = await this.db.paymentSource.findMany({
        where: { id: { in: lines.map((x) => x.paymentSourceId) } },
        select: { id: true, name: true },
      });
      return {
        title: "Sổ quỹ · " + ref + " · Các nguồn đã chốt",
        lines: lines.map((x) => ({
          label:
            sources.find((s) => s.id === x.paymentSourceId)?.name ||
            x.paymentSourceId,
          receipt: String(x.totalReceipt),
          payment: String(x.totalPayment),
          closing: String(x.closingBalance),
          diff: x.differenceAmount?.toString() ?? null,
        })),
      };
    }
    if (r.kind === "orders") {
      const o = await this.db.order.findFirst({
        where: { branchId, orderCode: ref },
        select: { status: true, paymentStatus: true, finalAmount: true },
      });
      check(o, "Không tìm thấy đơn tại chi nhánh.");
      return {
        title: "Đơn " + ref,
        detail: [
          o.status,
          o.paymentStatus,
          Number(o.finalAmount).toLocaleString("vi-VN") + " đ",
        ].join(" · "),
      };
    }
    check(r.kind === "stock");
    const t = await this.db.stockTransfer.findFirst({
      where: {
        transferCode: ref,
        OR: [{ fromBranchId: branchId }, { toBranchId: branchId }],
      },
      select: { id: true, fromBranchId: true, toBranchId: true, status: true },
    });
    check(t, "Không tìm thấy phiếu tại chi nhánh.");
    return {
      title: "Phiếu " + ref,
      detail: t.fromBranchId + " → " + t.toBranchId + " · " + t.status,
      transfer: t.id,
    };
  }
  // Only plain text takes this path. The UPDATE serializes room writers
  // before IDs are assigned, including writes racing with membership changes.
  private async texts(
    r: InternalRoom,
    u: any,
    entries: { body: string; nonce: string }[],
  ) {
    const roomId = r.id,
      author: string = u.id;
    const rows = await this.db.$queryRaw<InternalPost[]>`
      WITH locked AS (
        UPDATE "InternalRoom" SET revision=revision+1
        WHERE id=${roomId} AND kind=${r.kind}
        AND "branchId" IS NOT DISTINCT FROM ${r.branchId}::text
        AND "departmentId" IS NOT DISTINCT FROM ${r.departmentId}::text
        AND (kind NOT IN ('dm','group') OR ${author}=ANY(members))
        RETURNING id
      )
      INSERT INTO "InternalPost" ("roomId",author,name,nonce,body)
      SELECT locked.id,${author},${u.name},e.val->>'nonce',e.val->>'body'
      FROM locked CROSS JOIN jsonb_array_elements(${JSON.stringify(entries)}::jsonb)
        WITH ORDINALITY AS e(val,idx) ORDER BY e.idx
      ON CONFLICT ("roomId",author,nonce) DO NOTHING RETURNING *`;
    const saved = new Map(rows.map((p) => [p.nonce, p]));
    if (rows.length) {
      this.updates.next(roomId);
      for (const p of rows) this.push.dispatch(p);
    }
    if (rows.length !== entries.length) {
      await this.room(u, roomId);
      const old = await this.db.internalPost.findMany({
        where: { roomId, author, nonce: { in: entries.map((e) => e.nonce) } },
      });
      for (const p of old) saved.set(p.nonce, p);
    }
    return entries.map((e) => {
      const p = saved.get(e.nonce);
      requireAccess(p);
      return clean(p);
    });
  }

  @Post(":id/texts")
  async burst(@Req() req: any, @Param("id") id: string, @Body() b: any) {
    const u = req.user;
    requireAccess(b?.expectedAuthor === u.id && can(u, "internal_chat.send"));
    check(
      Array.isArray(b.items) && b.items.length >= 1 && b.items.length <= 12,
    );
    const entries = b.items.map((item: any) => {
      const nonce = pick(item?.nonce),
        body = pick(item?.body);
      check(/^[a-zA-Z0-9-]{10,80}$/.test(nonce) && body && body.length <= 6000);
      return { nonce, body };
    });
    const room = await this.room(u, id);
    requireAccess(room.kind !== "notice" || admin(u));
    return this.texts(room, u, entries);
  }

  private async save(
    data: Prisma.InternalPostUncheckedCreateInput,
    report?: string,
  ) {
    const { roomId, author, nonce } = data;
    const { p, created } = await this.db.$transaction(async (tx) => {
      // Serialize writes before allocating the receipt cursor.
      const room = await tx.internalRoom.update({
        where: { id: roomId },
        data: { revision: { increment: 1 } },
      });
      if (["group", "dm"].includes(room.kind))
        requireAccess(room.members.includes(author));
      if (report !== undefined) {
        const old = await tx.internalPost.findUnique({
          where: { roomId_author_nonce: { roomId, author, nonce } },
        });
        if (old) return { p: old, created: false };
        requireAccess(room.kind === "finance" && room.branchId);
        const card = await shiftCard(tx, room.branchId!, report, roomId);
        data = {
          ...data,
          body: card.title,
          card: JSON.parse(JSON.stringify(card)),
        };
      }
      const [inserted] = await tx.internalPost.createManyAndReturn({
        data: [data],
        skipDuplicates: true,
      });
      if (inserted) return { p: inserted, created: true };
      const existing = await tx.internalPost.findUniqueOrThrow({
        where: { roomId_author_nonce: { roomId, author, nonce } },
      });
      return { p: existing, created: false };
    });
    if (created) this.push.dispatch(p);
    this.updates.next(roomId);
    return p;
  }
  @Get("shift-ledger")
  async dailyLedger(@Req() req: any, @Query("date") date: string) {
    requireAccess(admin(req.user));
    const u = await this.scope(req.user);
    const rooms = await this.db.internalRoom.findMany({
      where: { kind: "finance", branchId: { in: u.branches } },
      select: { id: true, branchId: true, title: true },
    });
    return ledger(
      this.db,
      date,
      rooms.map((r) => ({
        id: r.id,
        branchId: r.branchId!,
        name:
          u.branchRows.find((b: { id: string }) => b.id === r.branchId)?.name ||
          r.title,
      })),
    );
  }
  @Get(":id/shift-hours")
  async hours(@Req() req: any, @Param("id") id: string) {
    const room = await this.room(req.user, id, true);
    requireAccess(
      room.kind === "finance" &&
        room.branchId &&
        can(req.user, "internal_chat.send"),
    );
    return readHours(this.db, room.branchId!);
  }
  @Post(":id/shift-hours")
  async setHours(@Req() req: any, @Param("id") id: string, @Body() b: any) {
    requireAccess(admin(req.user));
    const room = await this.room(req.user, id);
    requireAccess(room.kind === "finance" && room.branchId);
    return writeHours(this.db, room.branchId!, b?.slots);
  }
  @Get(":id/shift-totals")
  async totals(@Req() req: any, @Param("id") id: string, @Query() q: any) {
    const room = await this.room(req.user, id, true);
    requireAccess(
      room.kind === "finance" &&
        room.branchId &&
        can(req.user, "internal_chat.send"),
    );
    const totals = await shiftTotals(this.db, room.branchId!, q, id);
    return can(req.user, "finance.view") ? totals : { ...totals, details: "" };
  }
  @Post(":id/posts")
  @UseInterceptors(
    FileInterceptor("file", {
      limits: {
        fileSize: 25 * 1024 * 1024,
        fields: 12,
        fieldSize: 40000,
        files: 1,
      },
    }),
  )
  async send(
    @Req() req: any,
    @Param("id") roomId: string,
    @Body() b: any,
    @UploadedFile() file?: any,
  ) {
    const u = req.user,
      r = await this.room(u, roomId, b?.shiftReport !== undefined);
    requireAccess(
      can(u, "internal_chat.send") && (r.kind !== "notice" || admin(u)),
    );
    if (b?.expectedAuthor !== undefined)
      requireAccess(b.expectedAuthor === u.id);
    const shift = b?.shiftReport !== undefined;
    if (shift) {
      requireAccess(r.kind === "finance" && r.branchId);
      check(!b.reply && !b.ref && !b.assignee && !b.body);
      validatePhoto(file);
    }
    const nonce = pick(b?.nonce),
      body = pick(b?.body),
      ref = pick(b?.ref),
      assignee = pick(b?.assignee) || null;
    check(
      /^[a-zA-Z0-9-]{10,80}$/.test(nonce) &&
        body.length <= 6000 &&
        (body || ref || file || shift),
    );
    const reply = b.reply ? postId(b.reply) : null;
    if (!reply && !file && !shift && !assignee && !ref)
      return (await this.texts(r, u, [{ nonce, body }]))[0];
    if (reply)
      check(
        await this.db.internalPost.count({
          where: { roomId, id: reply, body: { not: "" } },
        }),
      );
    const due = assignee ? new Date(pick(b.due)) : null;
    if (assignee) {
      requireAccess(can(u, "internal_chat.assign"));
      check(
        body && due && Number.isFinite(+due),
        "Nhập nội dung và hạn hoàn thành.",
      );
      const target = await this.db.staffUser.findFirst({
        where: { id: assignee, isActive: true },
        select: { id: true, roles: true, role: true, branchPermissions: true },
      });
      check(target, "Tài khoản không hoạt động.");
      const candidates = admin(target)
        ? [""]
        : target.branchPermissions.map((p) => p.branchId);
      let valid = false;
      for (const activeBranchId of candidates) {
        const person = { ...target, activeBranchId };
        if (
          !admin(person) &&
          !(await this.db.branch.count({
            where: { id: activeBranchId, isActive: true },
          }))
        )
          continue;
        if (!can(person, "menu.internal_chat")) continue;
        if (allowed(await this.scope(person), r)) {
          valid = true;
          break;
        }
      }
      check(valid, "Người nhận chưa có quyền vào kênh này.");
    }
    if (shift) {
      // A retry must return the original snapshot even after later sales.
      const saved = await this.db.internalPost.findUnique({
        where: { roomId_author_nonce: { roomId, author: u.id, nonce } },
      });
      if (saved) return clean(saved);
    }
    const card = ref ? await this.snapshot(r, ref) : undefined;
    const attachment = file ? await this.files.put(file) : null;
    try {
      const p = await this.save(
        {
          roomId,
          author: u.id,
          name: u.name,
          nonce,
          body: body || card?.title || attachment?.filename || "",
          reply,
          assignee,
          due,
          ...attachment,
          ...(card ? { card: JSON.parse(JSON.stringify(card)) } : {}),
        },
        shift ? b.shiftReport : undefined,
      );
      if (attachment && p.fileKey !== attachment.fileKey)
        await this.files.remove(attachment.fileKey).catch(() => {});
      return clean(p);
    } catch (e) {
      if (attachment)
        await this.files.remove(attachment.fileKey).catch(() => {});
      if (attachment && !(e instanceof HttpException)) {
        const trace = randomUUID().slice(0, 8);
        console.error(
          "CHAT_POST_SAVE",
          trace,
          (e as { code?: string })?.code || "unknown",
        );
        throw new ServiceUnavailableException(
          "Đã tải tệp lên nhưng chưa lưu được tin nhắn. Mã " + trace,
        );
      }
      throw e;
    }
  }
  @Header("Cache-Control", "private, no-store")
  @Header("X-Content-Type-Options", "nosniff")
  @Get(":id/file/:pid")
  async download(
    @Req() req: any,
    @Param("id") roomId: string,
    @Param("pid") pid: string,
    @Query("view") view?: string,
  ) {
    const r = await this.room(req.user, roomId, true);
    const restricted = r.kind === "finance" && !can(req.user, "finance.view");
    const p = await this.db.internalPost.findFirst({
      where: {
        roomId,
        id: postId(pid),
        ...(restricted
          ? {
              author: req.user.id,
              card: { path: ["shiftReport", "confirmed"], equals: true },
            }
          : {}),
      },
    });
    check(p?.fileKey);
    if (view === "save") {
      check(p.filename && /[.](png|jpe?g|webp)$/i.test(p.filename));
      return this.files.streamPhoto(p.fileKey);
    }
    return {
      url: await this.files.url(p.fileKey, view === "1" ? p.filename : null),
    };
  }
  @Post(":id/change") async change(
    @Req() req: any,
    @Param("id") roomId: string,
    @Body() b: any,
  ) {
    const u = req.user;
    await this.room(u, roomId);
    if (b?.action === "delete" || b?.action === "deleteMany") {
      requireAccess(admin(u));
      check(b.value === true, "Cần xác nhận xóa tin nhắn.");
      const raw = b.action === "delete" ? [b.id] : b.ids;
      check(
        Array.isArray(raw) &&
          raw.length > 0 &&
          raw.length <= 100 &&
          raw.every((i: unknown) => Number.isSafeInteger(i)),
        "Chọn từ 1 đến 100 tin nhắn.",
      );
      const ids = [...new Set<number>(raw.map(postId))];
      const removed = await this.db.$transaction(async (tx) => {
        const room = await tx.internalRoom.update({
          where: { id: roomId },
          data: { revision: { increment: 1 } },
        });
        if (["group", "dm"].includes(room.kind))
          requireAccess(room.members.includes(u.id));
        const rows = await tx.internalPost.findMany({
          where: { roomId, id: { in: ids } },
          select: { id: true, author: true, card: true, fileKey: true },
        });
        check(
          rows.length === ids.length,
          "Có tin không thuộc cuộc trò chuyện này.",
        );
        const live = rows.filter((p) => {
          const card = p.card as {
            shiftReport?: unknown;
            title?: string;
            chatV2?: { deleted?: boolean };
          } | null;
          requireAccess(
            !card?.shiftReport &&
              !(room.kind === "finance" && card?.title) &&
              p.author !== "system:chat",
          );
          return !card?.chatV2?.deleted;
        });
        // Keep nonces to prevent retries from resurrecting deleted content.
        if (live.length)
          await tx.internalPost.updateMany({
            where: { roomId, id: { in: live.map((p) => p.id) } },
            data: {
              body: "",
              reply: null,
              pinned: false,
              fileKey: null,
              filename: null,
              assignee: null,
              due: null,
              done: false,
              card: {
                chatV2: {
                  removed: true,
                  deleted: true,
                  deletedBy: u.id,
                  deletedAt: new Date().toISOString(),
                },
              },
            },
          });
        return live;
      });
      for (const id of ids) this.deleted.next({ room: roomId, id });
      this.updates.next(roomId);
      const files = removed.filter((p) => p.fileKey);
      let failed = 0;
      for (let i = 0; i < files.length; i += 6) {
        await Promise.all(
          files.slice(i, i + 6).map(async (p) => {
            try {
              await this.files.remove(p.fileKey!);
            } catch {
              failed++;
              console.warn("Chat attachment cleanup failed for post", p.id);
            }
          }),
        );
      }
      return {
        deleted: true,
        ids,
        id: ids[0],
        count: removed.length,
        cleanupFailed: failed > 0,
      };
    }
    const id = postId(b?.id);
    const result = await this.db.$transaction(async (tx) => {
      // One lock order for message writes, reactions and membership changes.
      const r = await tx.internalRoom.update({
        where: { id: roomId },
        data: { revision: { increment: 1 } },
      });
      if (["dm", "group"].includes(r.kind))
        requireAccess(r.members.includes(u.id));
      const p = await tx.internalPost.findFirst({ where: { id, roomId } });
      check(p);
      const card: any = { ...((p.card as any) || {}) },
        meta = card.chatV2 || {};
      check(!meta.removed, "Tin đã thu hồi.");
      const own = p.author === u.id,
        send = can(u, "internal_chat.send");
      const data: Prisma.InternalPostUpdateInput = {};
      switch (b.action) {
        case "pin":
          requireAccess(admin(u) || (own && send));
          check(typeof b.value === "boolean");
          data.pinned = b.value;
          break;
        case "done":
          requireAccess(
            p.assignee && (admin(u) || [p.assignee, p.author].includes(u.id)),
          );
          check(typeof b.value === "boolean");
          data.done = b.value;
          break;
        case "ack":
          requireAccess(r.kind === "notice");
          meta.ack = Array.from(new Set([...(meta.ack || []), u.id]));
          break;
        case "react": {
          requireAccess(send);
          check(
            ["❤️", "👍", "😆", "😮", "😢", "😡", "✅", "🔥"].includes(b.value),
          );
          const reactions = meta.reactions || {};
          if (reactions[u.id] === b.value) delete reactions[u.id];
          else reactions[u.id] = b.value;
          meta.reactions = reactions;
          break;
        }
        case "edit":
        case "recall": {
          requireAccess(
            own &&
              send &&
              !card.title &&
              !p.assignee &&
              !p.fileKey &&
              r.kind !== "notice" &&
              Date.now() - p.created.getTime() <= 900000,
          );
          if (b.action === "edit") {
            const text = pick(b.value);
            check(text && text.length <= 6000);
            data.body = text;
            meta.edited = true;
          } else {
            data.body = "Tin nhắn đã được thu hồi";
            data.reply = null;
            data.pinned = false;
            meta.removed = true;
            delete meta.reactions;
          }
          break;
        }
        default:
          throw new BadRequestException("Thao tác không hợp lệ.");
      }
      if (!["done", "pin"].includes(b.action))
        data.card = { ...card, chatV2: meta };
      return clean(await tx.internalPost.update({ where: { id }, data }));
    });
    this.updates.next(roomId);
    return result;
  }
  @Interval(60000) async report() {
    if (process.env.CHAT_AUTO_REPORT !== "true") return;
    const now = new Date(Date.now() + 7 * 3600000);
    if (now.getUTCHours() < 22) return;
    const day = now.toISOString().slice(0, 10);
    for (const r of await this.db.internalRoom.findMany({
      where: { kind: "finance", branch: { isActive: true } },
    })) {
      const nonce = "daily-" + day,
        author = "system:chat";
      if (
        await this.db.internalPost.findFirst({
          where: { roomId: r.id, author, nonce },
        })
      )
        continue;
      try {
        const card = await this.snapshot(r, day);
        await this.save({
          roomId: r.id,
          author,
          name: "The 1970 · Hệ thống",
          nonce,
          body: card.title,
          card: JSON.parse(JSON.stringify(card)),
        });
      } catch (e) {
        if (!(e instanceof BadRequestException)) throw e;
      }
    }
  }
}
@Module({
  imports: [AuthModule, MobilePushModule],
  controllers: [ChatController],
  providers: [ChatStorage, ChatPushService],
})
export class InternalChatModule {}
