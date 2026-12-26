import { BadRequestException } from "@nestjs/common";
import { PrismaService } from "../prisma/prisma.service";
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
async function posCash(
  db: PrismaService,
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
  db: PrismaService,
  branchId: string,
  input: unknown,
) {
  const between = period(input);
  const [payments, vouchers] = await Promise.all([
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
  db: PrismaService,
  branchId: string,
  raw: unknown,
) {
  valid(typeof raw === "string" && raw.length < 10000);
  let d: any;
  try {
    d = JSON.parse(raw);
  } catch {
    throw new BadRequestException("Mẫu không hợp lệ.");
  }
  const between = period(d);
  valid(
    ["Sáng", "Chiều", "Tối", "Cả ngày", "Khác"].includes(d.shift) &&
      d.confirmed === true,
    "Cần xác nhận báo cáo trước khi gửi.",
  );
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
  const pos = await posCash(db, branchId, between);
  valid(
    number("pos") === pos,
    "Số tiền mặt POS đã thay đổi. Chọn Sửa lại, cập nhật POS và xác nhận lại.",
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
      difference: remaining - pos,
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
