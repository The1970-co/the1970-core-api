import { BadRequestException } from "@nestjs/common";
import type { Prisma } from "@prisma/client";
function valid(
  ok: unknown,
  reason = "Kiểm tra lại thông tin báo cáo ca.",
): asserts ok {
  if (!ok) throw new BadRequestException(reason);
}
function period(d: any) {
  valid(typeof d?.date === "string" && /^\d{4}-\d\d-\d\d$/.test(d.date));
  const date = new Date(d.date + "T00:00:00Z");
  valid(Number.isFinite(+date) && date.toISOString().startsWith(d.date));
  const hours = /^([01]\d|2[0-3]):[0-5]\d$/;
  valid(
    typeof d.start === "string" &&
      typeof d.end === "string" &&
      hours.test(d.start) &&
      hours.test(d.end) &&
      d.start < d.end,
    "Chọn giờ bắt đầu và kết thúc trong cùng ngày.",
  );
  const at = (t: string) => new Date(d.date + "T" + t + ":00+07:00");
  return { gte: at(d.start), lt: at(d.end) };
}
type Slot = { shift: string; start: string; end: string };
const suggested: Slot[] = [
  { shift: "Sáng", start: "08:00", end: "12:00" },
  { shift: "Chiều", start: "12:00", end: "18:00" },
  { shift: "Tối", start: "18:00", end: "22:00" },
];
function slotKey(branchId: string) {
  return "internal-chat.shift-hours.v1." + branchId;
}
function slots(raw: unknown): Slot[] {
  valid(
    Array.isArray(raw) && raw.length >= 1 && raw.length <= 10,
    "Cần từ 1 đến 10 ca.",
  );
  const names = new Set<string>();
  const result = raw
    .map((s) => {
      valid(
        typeof s?.shift === "string" &&
          s.shift.trim().length > 0 &&
          s.shift.length <= 40,
        "Nhập tên ca từ 1 đến 40 ký tự.",
      );
      const shift = s.shift.trim(),
        name = shift.toLocaleLowerCase("vi");
      valid(!names.has(name), "Tên ca không được trùng.");
      names.add(name);
      const { start, end } = s;
      period({ date: "2026-01-01", start, end });
      return { shift, start, end };
    })
    .sort((a, b) => a.start.localeCompare(b.start));
  for (let i = 1; i < result.length; i++)
    valid(result[i - 1].end <= result[i].start, "Các ca không được trùng giờ.");
  return result;
}
export async function readHours(db: DB, branchId: string) {
  const row = await db.systemSetting.findUnique({
    where: { key: slotKey(branchId) },
    select: { value: true },
  });
  return { slots: row ? slots(row.value) : suggested, configured: !!row };
}
export async function writeHours(db: DB, branchId: string, raw: unknown) {
  const key = slotKey(branchId),
    value = slots(raw);
  await db.systemSetting.upsert({
    where: { key },
    create: { key, value },
    update: { value },
  });
  return { slots: value, configured: true };
}
type DB = Prisma.TransactionClient;
async function reports(db: DB, rooms: string[], date: string) {
  const rows = await db.internalPost.findMany({
    where: {
      roomId: { in: rooms },
      card: { path: ["shiftReport", "date"], equals: date },
    },
    orderBy: { id: "desc" },
    select: {
      id: true,
      roomId: true,
      author: true,
      name: true,
      created: true,
      card: true,
      filename: true,
    },
  });
  return rows.flatMap(({ card, ...post }) => {
    const c = card as {
      shiftReport?: {
        confirmed: boolean;
        date: string;
        start: string;
        end: string;
        shift: string;
        remaining: number;
        schedule?: Slot[];
      };
      chatV2?: { removed?: boolean };
    } | null;
    const d = c?.shiftReport;
    return d?.confirmed &&
      !c?.chatV2?.removed &&
      Number.isSafeInteger(d.remaining)
      ? [{ ...post, report: d }]
      : [];
  });
}
function matches(s: Slot, r: Slot) {
  return s.start === r.start && s.end === r.end;
}
async function handover(
  db: DB,
  roomId: string,
  date: string,
  shift: string,
  plan: Slot[],
) {
  const index = plan.findIndex((s) => s.shift === shift);
  valid(index >= 0);
  const day = index
    ? date
    : new Date(Date.parse(date + "T00:00:00Z") - 86400000)
        .toISOString()
        .slice(0, 10);
  const rows = await reports(db, [roomId], day);
  const prior = index
    ? plan[index - 1]
    : (rows[0]?.report.schedule || plan).at(-1)!;
  const found = rows.find((x) => matches(prior, x.report));
  return {
    date: day,
    shift: found?.report.shift || prior.shift,
    opening: found?.report.remaining ?? null,
    previousId: found?.id ?? null,
    author: found?.name ?? null,
  };
}
export async function ledger(
  db: DB,
  date: string,
  rooms: { id: string; branchId: string; name: string }[],
) {
  period({ date, start: "00:00", end: "01:00" });
  const [rows, settings] = await Promise.all([
    reports(
      db,
      rooms.map((r) => r.id),
      date,
    ),
    db.systemSetting.findMany({
      where: { key: { in: rooms.map((r) => slotKey(r.branchId)) } },
      select: { key: true, value: true },
    }),
  ]);
  const past =
    date < new Date(Date.now() + 25200000).toISOString().slice(0, 10);
  return rooms
    .map((room) => {
      const records = rows.filter((x) => x.roomId === room.id);
      const configured = settings.find((s) => s.key === slotKey(room.branchId));
      const plan =
        (past && records[0]?.report.schedule) ||
        (configured ? slots(configured.value) : suggested);
      const schedule = plan.map((slot) => ({
        ...slot,
        posts: records.filter((x) => matches(slot, x.report)),
      }));
      return {
        room: room.id,
        name: room.name,
        schedule,
        other: records.filter((x) => !plan.some((s) => matches(s, x.report))),
      };
    })
    .sort((a, b) => a.name.localeCompare(b.name, "vi"));
}

async function checkedPeriod(db: DB, branchId: string, input: any) {
  const { slots } = await readHours(db, branchId);
  const slot = slots.find((s) => s.shift === input?.shift);
  valid(
    slot && slot.start === input.start && slot.end === input.end,
    "Cài đặt ca đã thay đổi. Mở lại báo cáo để lấy giờ mới.",
  );
  return {
    between: period({ date: input.date, ...slot }),
    plan: slots,
    date: input.date as string,
    shift: slot.shift,
  };
}

async function posCash(
  db: DB,
  branchId: string,
  between: ReturnType<typeof period>,
) {
  const payments = await db.payment.aggregate({
    where: {
      order: { branchId, salesChannel: "POS", status: "COMPLETED" },
      paymentSource: { type: "CASH" },
      status: { in: ["PAID", "PARTIAL"] },
      OR: [{ paidAt: between }, { paidAt: null, createdAt: between }],
    },
    _sum: { amount: true },
  });
  return Math.round(Number(payments._sum.amount || 0));
}
export async function shiftTotals(
  db: DB,
  branchId: string,
  input: unknown,
  roomId: string,
) {
  const { between, plan, date, shift } = await checkedPeriod(
    db,
    branchId,
    input,
  );
  const [carry, payments, vouchers] = await Promise.all([
    handover(db, roomId, date, shift, plan),
    posCash(db, branchId, between),
    db.cashVoucher.findMany({
      where: {
        branchId,
        status: "CONFIRMED",
        OR: [
          { confirmedAt: between },
          { confirmedAt: null, createdAt: between },
        ],
        AND: [
          {
            OR: [
              { type: "PAYMENT" },
              {
                type: null,
                direction: { in: ["OUT", "PAYMENT", "CHI", "CASH_OUT"] },
              },
            ],
          },
        ],
      },
      orderBy: { createdAt: "asc" },
      select: { category: true, title: true, amount: true },
    }),
  ]);
  return {
    carry,
    pos: payments,
    expenses: Math.round(vouchers.reduce((s, x) => s + Number(x.amount), 0)),
    details: vouchers
      .map(
        (x) =>
          (x.category || x.title || "Phiếu chi") +
          " · " +
          Math.round(Number(x.amount)).toLocaleString("vi-VN") +
          " đ",
      )
      .join("\n")
      .slice(0, 1200),
  };
}
export async function shiftCard(
  db: DB,
  branchId: string,
  raw: unknown,
  roomId: string,
) {
  valid(typeof raw === "string" && raw.length < 10000);
  let d: any;
  try {
    d = JSON.parse(raw);
  } catch {
    throw new BadRequestException("Mẫu không hợp lệ.");
  }
  const { between, plan, date, shift } = await checkedPeriod(db, branchId, d);
  valid(d.confirmed === true, "Cần xác nhận báo cáo trước khi gửi.");
  function field(key: string, max: number, required = true) {
    const t = d[key];
    valid(
      typeof t === "string" &&
        t.length <= max &&
        (!required || t.trim().length > 0),
    );
    return t.trim();
  }
  function number(key: string, max = 999999999999) {
    const n = d[key];
    valid(Number.isSafeInteger(n) && n >= 0 && n <= max);
    return n;
  }
  const expenses = number("expenses");
  const remaining = number("remaining");
  const carry = await handover(db, roomId, date, shift, plan);
  const opening = number("opening");
  valid(
    d.previousId === carry.previousId &&
      (carry.opening === null || opening === carry.opening),
    "Tiền bàn giao đã thay đổi. Chọn Sửa lại để kiểm tra số mới.",
  );
  const pos = await posCash(db, branchId, between);
  valid(
    number("pos") === pos,
    "Số tiền mặt POS đã thay đổi. Chọn Sửa lại để nhận số mới và xác nhận lại.",
  );

  return {
    title:
      "Sổ sách · Ca " +
      d.shift.toLowerCase() +
      " · " +
      d.date.split("-").reverse().join("/"),
    shiftReport: {
      date: d.date,
      shift: d.shift,
      start: d.start,
      end: d.end,
      pos,
      opening,
      previousId: carry.previousId,
      previousShift: carry.shift,
      previousDate: carry.date,
      expected: opening + pos,
      schedule: plan,
      difference: remaining - (opening + pos),
      nt: number("nt"),
      expenses,
      details: field("details", 1200, expenses > 0),
      reconciled: number("reconciled", 99999),
      exchanges: number("exchanges", 99999),
      cancelled: number("cancelled", 99999),
      fine: number("fine"),
      remaining,
      staff: field("staff", 300),
      customers: field("customers", 800),
      confirmed: true,
    },
  };
}
export function validatePhoto(f?: { originalname: string; buffer: Buffer }) {
  if (!f) return;
  const b = f.buffer;
  valid(
    (/\.jpe?g$/i.test(f.originalname) &&
      b.subarray(0, 3).equals(Buffer.from([255, 216, 255]))) ||
      (/\.png$/i.test(f.originalname) &&
        b.subarray(0, 8).equals(Buffer.from("89504e470d0a1a0a", "hex"))) ||
      (/\.webp$/i.test(f.originalname) &&
        b.toString("ascii", 0, 4) === "RIFF" &&
        b.toString("ascii", 8, 12) === "WEBP"),
    "Chọn ảnh JPG, PNG hoặc WebP.",
  );
}
