import { BadRequestException, Injectable } from "@nestjs/common";
import * as XLSX from "xlsx";
import { PrismaService } from "../prisma/prisma.service";

type HeaderMap = Record<string, number>;

type ReconciliationStatus =
  | "MATCHED"
  | "MISMATCH"
  | "NOT_FOUND"
  | "MATCHED_BY_PARTIAL_DELIVERY";

type CodReference = {
  systemCodAmount: number | null;
  shipmentCodAmount: number | null;
  codReferenceSource: "SHIPMENT_SNAPSHOT" | "PARTIAL_RECORD" | "ORDER_ESTIMATE" | "UNKNOWN" | "RETURN";
};

const SAVED_MARKER = "BATCH_SAVED";
const CONFIRMED_MARKER = "USER_CONFIRMED";
const PAID_MARKER = "COD_RECONCILIATION_PAID";

@Injectable()
export class GhnCodReconciliationService {
  constructor(private readonly prisma: PrismaService) {}


  private finiteMoney(value: any): number | null {
    if (value == null || value === "") return null;
    const amount = Number(value);
    return Number.isFinite(amount) && amount >= 0 ? amount : null;
  }

  // COD ban đầu bất biến, tách khỏi COD đang đồng bộ từ hãng vận chuyển.
  // Đơn cũ không tự nhận COD hiện tại là COD lúc gửi.
  private async resolveCodReference(order: any, shipment: any, isReturn = false): Promise<CodReference> {
    if (isReturn) return { systemCodAmount: null, shipmentCodAmount: null, codReferenceSource: "RETURN" };
    const shipmentCodAmount = this.finiteMoney(shipment?.codAmount);
    const original = this.finiteMoney(shipment?.originalCodAmount);
    const tracking = String(shipment?.trackingCode || "").trim();
    if (original !== null && shipment?.originalCodCapturedAt && tracking &&
        tracking.toUpperCase() === String(shipment.originalCodTrackingCode || "").trim().toUpperCase()) {
      return { systemCodAmount: original, shipmentCodAmount, codReferenceSource: "SHIPMENT_SNAPSHOT" };
    }
    if (!order) return { systemCodAmount: null, shipmentCodAmount, codReferenceSource: "UNKNOWN" };

    // Phiếu đầu tiên là bằng chứng gần nhất còn lại về COD trước lúc giao một phần.
    const firstPartial = await this.prisma.partialDeliveryRecord.findFirst({
      where: { orderId: order.id, ...(tracking ? { OR: [
        { ghnTrackingCode: tracking }, { ghnTrackingCode: null }, { ghnTrackingCode: "" },
      ] } : {}) },
      orderBy: [{ createdAt: "asc" }, { id: "asc" }],
      select: { originalCod: true },
    });
    const recordedOriginal = this.finiteMoney(firstPartial?.originalCod);
    if (recordedOriginal !== null) {
      return { systemCodAmount: recordedOriginal, shipmentCodAmount, codReferenceSource: "PARTIAL_RECORD" };
    }

    // Số ước tính cho đơn cũ: chỉ trừ thanh toán không phải COD được ghi trước lúc tạo vận đơn.
    // Nếu không có vận đơn, dùng các khoản đã ghi nhận của đơn và vẫn đánh dấu ước tính.
    const finalAmount = this.finiteMoney(order.finalAmount);
    if (finalAmount === null) return { systemCodAmount: null, shipmentCodAmount, codReferenceSource: "UNKNOWN" };
    const cutoff = shipment?.createdAt ? new Date(shipment.createdAt).getTime() : null;
    const payments = await this.prisma.payment.findMany({
      where: { orderId: order.id, status: { in: ["PAID", "PARTIAL"] } },
      include: { paymentSource: true },
    });
    const prepayment = payments.reduce((sum, payment) => {
      const label = [payment.method, payment.paymentSource?.type, payment.paymentSource?.code, payment.paymentSource?.name]
        .map(v => String(v || "").toUpperCase()).join(" ");
      if (label.includes("COD")) return sum;
      const paidTime = new Date(payment.paidAt || payment.createdAt).getTime();
      if (cutoff !== null && (!Number.isFinite(paidTime) || paidTime > cutoff)) return sum;
      return sum + (this.finiteMoney(payment.amount) ?? 0);
    }, 0);
    return { systemCodAmount: Math.max(0, Math.round(finalAmount - prepayment)), shipmentCodAmount, codReferenceSource: "ORDER_ESTIMATE" };
  }

  private codSnapshotData(reference: CodReference) {
    return {
      systemCodAmountSnapshot: reference.systemCodAmount,
      shipmentCodAmountSnapshot: reference.shipmentCodAmount,
      codReferenceSource: reference.codReferenceSource,
    };
  }

  private savedCodReference(row: any): CodReference | null {
    if (!row.codReferenceSource) return null;
    return {
      systemCodAmount: this.finiteMoney(row.systemCodAmountSnapshot),
      shipmentCodAmount: this.finiteMoney(row.shipmentCodAmountSnapshot),
      codReferenceSource: row.codReferenceSource,
    };
  }

  // Phiếu giao 1 phần chỉ khớp khi COD thực tế = COD phiếu và COD vận đơn (nếu có).
  // Một lần sửa COD không có phiếu giải trình không được coi là khớp tự động.
  private codComparisonIssues(reference: CodReference, actual: number, partial: any): string[] {
    if (reference.codReferenceSource === "RETURN") return actual === 0 ? [] : ["COD_MISMATCH"];
    const original = reference.systemCodAmount;
    const current = reference.shipmentCodAmount;
    const adjusted = this.finiteMoney(partial?.adjustedCod);
    const changed = original !== null && current !== null && original !== current;
    if (original === null) return ["UNKNOWN_ORIGINAL_COD"];
    if (actual === original && !changed && (current === null || current === actual)) return [];
    if (adjusted !== null && actual === adjusted && (current === null || actual === current)) {
      return ["MATCHED_BY_PARTIAL_DELIVERY"];
    }
    return ["COD_MISMATCH"];
  }

  private canAssumeZeroCod(reference: CodReference) {
    return reference.systemCodAmount === 0 && reference.shipmentCodAmount === 0;
  }

  async listHistory(query: any = {}) {
    const page = Math.max(1, Number(query?.page || 1));
    const pageSize = Math.min(50, Math.max(10, Number(query?.pageSize || 20)));
    const q = String(query?.q || "").trim();
    const status = String(query?.status || "ALL").trim().toUpperCase();
    const sourceType = String(query?.sourceType || "ALL").trim().toUpperCase();
    const resultType = String(query?.resultType || "ALL").trim().toUpperCase();
    const dateFrom = String(query?.dateFrom || "").trim();
    const dateTo = String(query?.dateTo || "").trim();

    const where: any = {};

    if (status && status !== "ALL") where.status = status;
    if (sourceType && sourceType !== "ALL") where.sourceType = sourceType;

    if (dateFrom || dateTo) {
      where.createdAt = {};
      if (dateFrom) {
        const from = new Date(`${dateFrom}T00:00:00.000+07:00`);
        if (!Number.isNaN(from.getTime())) where.createdAt.gte = from;
      }
      if (dateTo) {
        const to = new Date(`${dateTo}T23:59:59.999+07:00`);
        if (!Number.isNaN(to.getTime())) where.createdAt.lte = to;
      }
      if (!Object.keys(where.createdAt).length) delete where.createdAt;
    }

    if (q) {
      where.OR = [
        { id: { contains: q, mode: "insensitive" } },
        { fileName: { contains: q, mode: "insensitive" } },
        { transferCode: { contains: q, mode: "insensitive" } },
        { note: { contains: q, mode: "insensitive" } },
      ];

      const matchedRows = await (this.prisma as any).ghnCodReconciliationRow
        .findMany({
          where: {
            OR: [
              { orderCode: { contains: q, mode: "insensitive" } },
              { customerOrderCode: { contains: q, mode: "insensitive" } },
              { ghnCode: { contains: q, mode: "insensitive" } },
              { inputCode: { contains: q, mode: "insensitive" } },
            ],
          },
          select: { batchId: true },
          take: 1000,
        })
        .catch(() => []);

      const batchIds = Array.from(
        new Set(
          (matchedRows || [])
            .map((row: any) => String(row?.batchId || "").trim())
            .filter(Boolean),
        ),
      );

      if (batchIds.length) {
        where.OR.push({ id: { in: batchIds } });
      }
    }

    const candidateBatches = await (this.prisma as any).ghnCodReconciliationBatch.findMany({
      where,
      orderBy: { createdAt: "desc" },
      take: 1000,
    });

    const candidateBatchIds = candidateBatches.map((batch: any) => String(batch.id)).filter(Boolean);
    const rows = candidateBatchIds.length
      ? await (this.prisma as any).ghnCodReconciliationRow.findMany({
          where: { batchId: { in: candidateBatchIds } },
          select: {
            id: true,
            batchId: true,
            reconciliationStatus: true,
            actionStatus: true,
            codAmount: true,
            serviceFee: true,
            totalReconcileAmount: true,
            issues: true,
            savedAt: true,
            confirmedAt: true,
            paidAt: true,
          },
        })
      : [];

    const rowsByBatchId = new Map<string, any[]>();
    rows.forEach((row: any) => {
      const key = String(row.batchId || "");
      rowsByBatchId.set(key, [...(rowsByBatchId.get(key) || []), row]);
    });

    let items = candidateBatches.map((batch: any) =>
      this.buildHistoryBatchSummary(batch, rowsByBatchId.get(String(batch.id)) || []),
    );

    if (resultType && resultType !== "ALL") {
      items = items.filter((item: any) => {
        if (resultType === "PAID") return Number(item.paidRows || 0) > 0 || String(item.status || "").toUpperCase() === "PAID";
        if (resultType === "CONFIRMED") return Number(item.confirmedRows || 0) > 0 || ["CONFIRMED", "PAID"].includes(String(item.status || "").toUpperCase());
        if (resultType === "PROBLEM") return Number(item.mismatchRows || 0) > 0;
        if (resultType === "MATCHED") return Number(item.matchedRows || 0) > 0 && Number(item.mismatchRows || 0) === 0;
        if (resultType === "NOT_FOUND") return Number(item.notFoundRows || 0) > 0;
        if (resultType === "COD_MISMATCH") return Number(item.codMismatchRows || 0) > 0;
        if (resultType === "FEE_MISMATCH") return Number(item.feeMismatchRows || 0) > 0;
        return true;
      });
    }

    const total = items.length;
    const start = (page - 1) * pageSize;
    const pagedItems = items.slice(start, start + pageSize);

    return {
      items: pagedItems,
      total,
      page,
      pageSize,
      totalPages: Math.max(1, Math.ceil(total / pageSize)),
    };
  }

  async getHistoryBatch(batchId: string) {
    const id = String(batchId || "").trim();

    if (!id) {
      throw new BadRequestException("Thiếu mã phiên đối soát.");
    }

    const batch = await (this.prisma as any).ghnCodReconciliationBatch.findUnique({
      where: { id },
    });

    if (!batch) {
      throw new BadRequestException("Không tìm thấy phiên đối soát GHN.");
    }

    const rows = await (this.prisma as any).ghnCodReconciliationRow.findMany({
      where: { batchId: id },
      orderBy: { createdAt: "asc" },
    });

    // Một số phiên nhập tay lưu được orderCode nhưng thiếu orderId/shipmentId.
    // Tra bằng mã đơn CHÍNH XÁC (Order.orderCode là unique), không dùng contains/endsWith.
    const shipmentIds: string[] = Array.from(new Set<string>(rows.map((row: any) => String(row.shipmentId || "").trim()).filter(Boolean)));
    const linkedOrderIds: string[] = Array.from(new Set<string>(rows.map((row: any) => String(row.orderId || "").trim()).filter(Boolean)));
    const orderCodes: string[] = Array.from(new Set<string>(rows.flatMap((row: any) =>
      [row.orderCode, row.customerOrderCode]
        .map((value) => String(value || "").trim())
        .filter((value) => /^ORD-[A-Za-z0-9_-]+$/i.test(value)),
    )));

    const [linkedOrders, codedOrders] = await Promise.all([
      linkedOrderIds.length ? this.prisma.order.findMany({ where: { id: { in: linkedOrderIds } } }) : Promise.resolve([]),
      orderCodes.length ? this.prisma.order.findMany({ where: { orderCode: { in: orderCodes } } }) : Promise.resolve([]),
    ]);
    const orders = Array.from(new Map([...linkedOrders, ...codedOrders].map((order) => [order.id, order])).values());
    const resolvedOrderIds = orders.map((order) => order.id);
    const [shipments, payments] = await Promise.all([
      resolvedOrderIds.length || shipmentIds.length
        ? this.prisma.shipment.findMany({ where: { OR: [
            ...(resolvedOrderIds.length ? [{ orderId: { in: resolvedOrderIds } }] : []),
            ...(shipmentIds.length ? [{ id: { in: shipmentIds } }] : []),
          ] } })
        : Promise.resolve([]),
      resolvedOrderIds.length ? this.prisma.payment.findMany({
        where: { orderId: { in: resolvedOrderIds } },
        include: { paymentSource: true },
      }) : Promise.resolve([]),
    ]);

    const orderById = new Map(orders.map((order) => [order.id, order]));
    const orderByCode = new Map(orders.map((order) => [order.orderCode, order]));
    const shipmentById = new Map<string, any>(shipments.map((shipment): [string, any] => [String(shipment.id), shipment]));
    const shipmentByOrderId = new Map<string, any>(shipments.map((shipment): [string, any] => [String(shipment.orderId), shipment]));
    const referenceCache = new Map<string, Promise<CodReference>>();
    const recordedNonCodByOrder = new Map<string, number>();
    for (const payment of payments) {
      if (!["PAID", "PARTIAL"].includes(String(payment.status || "").toUpperCase())) continue;
      const method = [payment.method, payment.paymentSource?.name, payment.paymentSource?.code, payment.paymentSource?.type]
        .map((v) => String(v || "").toUpperCase()).join(" ");
      if (method.includes("COD")) continue;
      const key = String(payment.orderId || "");
      recordedNonCodByOrder.set(key, (recordedNonCodByOrder.get(key) || 0) + Number(payment.amount || 0));
    }

    return {
      batch: this.buildHistoryBatchSummary(batch, rows),
      rows: await Promise.all(rows.map(async (row: any) => {
        const order = orderById.get(String(row.orderId || ""))
          || orderByCode.get(String(row.orderCode || "").trim())
          || orderByCode.get(String(row.customerOrderCode || "").trim());
        const shipment = shipmentById.get(String(row.shipmentId || ""))
          || (order ? shipmentByOrderId.get(order.id) : undefined);
        const key = String(shipment?.id || order?.id || row.id) + (/_PR$/i.test(row.ghnCode || "") ? "_PR" : "");
        const savedReference = this.savedCodReference(row);
        if (!savedReference && !referenceCache.has(key)) {
          referenceCache.set(key, this.resolveCodReference(order, shipment, /_PR$/i.test(row.ghnCode || "")));
        }
        const reference = savedReference || await referenceCache.get(key)!;
        const orderTotal = order ? Number(order.finalAmount || 0) : null;
        const recordedPrepayment = order ? (recordedNonCodByOrder.get(order.id) || 0) : null;
        return {
          ...this.mapHistoryRow(row),
          orderId: order?.id || row.orderId || null,
          ...reference,
          legacyCodReference: !savedReference,
          systemShippingFee: shipment ? Number(shipment.shippingFee || 0) : null,
          customerShippingFee: order ? Number(order.shippingFee || 0) : null,
          orderTotal,
          orderPaymentStatus: order?.paymentStatus || null,
          recordedPrepayment,
          outstandingAmount: orderTotal !== null && recordedPrepayment !== null
            ? Math.max(0, orderTotal - recordedPrepayment) : null,
        };
      })),
    };
  }

  private buildHistoryBatchSummary(batch: any, rows: any[] = []) {
    const totalRows = rows.length || Number(batch?.totalRows || 0);
    const paidRows = rows.filter((row) => this.isPaidHistoryRow(row)).length;
    const confirmedRows = rows.filter((row) => this.isConfirmedHistoryRow(row)).length;
    const savedRows = rows.filter((row) => this.isSavedHistoryRow(row)).length;
    const notFoundRows = rows.filter((row) => this.rowIssues(row).includes("NOT_FOUND_INTERNAL_ORDER") || String(row?.reconciliationStatus || "").toUpperCase() === "NOT_FOUND").length;
    const codMismatchRows = rows.filter((row) => this.rowIssues(row).includes("COD_MISMATCH")).length;
    const feeMismatchRows = rows.filter((row) => this.rowIssues(row).includes("FEE_MISMATCH")).length;
    const issueSummary = rows.length ? this.buildHistoryIssueSummary(rows) : [];

    return {
      id: batch.id,
      fileName: batch.fileName || null,
      transferCode: batch.transferCode || null,
      transferDate: batch.transferDate || null,
      sourceType: batch.sourceType || null,
      parserMode: batch.parserMode || null,
      status: batch.status || null,
      note: batch.note || null,
      totalRows,
      matchedRows: Number(batch.matchedRows || 0),
      mismatchRows: rows.length
        ? rows.filter((row) => this.hasBlockingHistoryIssue(row)).length
        : Number(batch.mismatchRows || 0),
      paidRows,
      confirmedRows,
      savedRows,
      notFoundRows,
      codMismatchRows,
      feeMismatchRows,
      issueSummary,
      totalCodAmount: rows.length
        ? rows.reduce((sum, row) => sum + Number(row.codAmount || 0), 0)
        : Number(batch.totalAmount || 0),
      totalFeeAmount: rows.length
        ? rows.reduce((sum, row) => sum + Number(row.serviceFee || 0), 0)
        : Number(batch.transferFee || 0),
      totalNetAmount: rows.length
        ? rows.reduce((sum, row) => sum + Number(row.totalReconcileAmount || 0), 0)
        : Number(batch.netAmount || 0),
      createdAt: batch.createdAt || null,
      savedAt: batch.savedAt || null,
      confirmedAt: batch.confirmedAt || null,
      paidAt: batch.paidAt || null,
    };
  }

  private mapHistoryRow(row: any) {
    return {
      id: row.id,
      batchId: row.batchId || null,
      orderId: row.orderId || null,
      orderCode: row.orderCode || null,
      shipmentId: row.shipmentId || null,
      ghnCode: row.ghnCode || null,
      customerOrderCode: row.customerOrderCode || null,
      ghnStatus: row.ghnStatus || null,
      codAmount: Number(row.codAmount || 0),
      serviceFee: Number(row.serviceFee || 0),
      totalReconcileAmount: Number(row.totalReconcileAmount || 0),
      reconciliationStatus: row.reconciliationStatus || null,
      issues: row.issues || [],
      actionStatus: row.actionStatus || null,
      sourceType: row.sourceType || null,
      savedAt: row.savedAt || null,
      confirmedAt: row.confirmedAt || null,
      paidAt: row.paidAt || null,
      createdAt: row.createdAt || null,
    };
  }

  private rowIssues(row: any) {
    if (Array.isArray(row?.issues)) {
      return row.issues.map((item: any) => String(item || "").trim()).filter(Boolean);
    }

    return String(row?.issues || "")
      .split(",")
      .map((item) => item.trim())
      .filter(Boolean);
  }

  private hasBlockingHistoryIssue(row: any) {
    const status = String(row?.reconciliationStatus || "").toUpperCase();
    if (status && status !== "MATCHED" && status !== "MATCHED_BY_PARTIAL_DELIVERY") return true;

    return this.rowIssues(row).some(
      (issue) =>
        ![
          "MATCHED_BY_PARTIAL_DELIVERY",
          "BATCH_SAVED",
          "USER_CONFIRMED",
          "COD_RECONCILIATION_PAID",
        ].includes(issue),
    );
  }

  private buildHistoryIssueSummary(rows: any[]) {
    const actionIssues = new Set([
      "BATCH_SAVED",
      "USER_CONFIRMED",
      "COD_RECONCILIATION_PAID",
    ]);
    const labelMap: Record<string, string> = {
      NOT_FOUND_INTERNAL_ORDER: "Không tìm thấy đơn",
      PARTIAL_RETURN: "Có mã hoàn _PR",
      MISSING_PARTIAL_DELIVERY_RECORD: "Thiếu phiếu giao 1 phần",
      PARTIAL_DELIVERY_AMOUNT_MISMATCH: "Lệch tiền giao 1 phần",
      MATCHED_BY_PARTIAL_DELIVERY: "Khớp qua giao 1 phần",
      PARTIAL_RETURN_NOT_RECEIVED: "Chưa nhập kho hoàn",
      COD_MISMATCH: "Lệch COD",
      UNKNOWN_ORIGINAL_COD: "Chưa xác định COD gốc",
      MISSING_PARTNER_COD: "Chưa có COD đối tác",
      FEE_MISMATCH: "Lệch phí",
      MISMATCH: "Lệch đối soát",
      NOT_FOUND: "Không tìm thấy đơn",
    };

    const counts = new Map<string, number>();

    rows.forEach((row) => {
      const issueSet = new Set<string>();
      this.rowIssues(row).forEach((issue) => {
        const code = String(issue || "").trim();
        if (!code || actionIssues.has(code)) return;
        // MATCHED_BY_PARTIAL_DELIVERY là tình huống đã khớp đặc biệt, không tính là lỗi chặn.
        if (code === "MATCHED_BY_PARTIAL_DELIVERY") return;
        issueSet.add(code);
      });

      const status = String(row?.reconciliationStatus || "").toUpperCase();
      if (status === "NOT_FOUND") issueSet.add("NOT_FOUND_INTERNAL_ORDER");
      if (status === "MISMATCH" && issueSet.size === 0) issueSet.add("MISMATCH");

      issueSet.forEach((code) => counts.set(code, (counts.get(code) || 0) + 1));
    });

    return Array.from(counts.entries())
      .map(([code, count]) => ({
        code,
        label: labelMap[code] || code,
        count,
      }))
      .sort((a, b) => b.count - a.count || a.label.localeCompare(b.label, "vi"));
  }

  private isSavedHistoryRow(row: any) {
    const status = String(row?.actionStatus || "").toUpperCase();
    return Boolean(row?.savedAt) || ["SAVED", "CONFIRMED", "PAID"].includes(status);
  }

  private isConfirmedHistoryRow(row: any) {
    const status = String(row?.actionStatus || "").toUpperCase();
    return Boolean(row?.confirmedAt) || ["CONFIRMED", "PAID"].includes(status);
  }

  private isPaidHistoryRow(row: any) {
    const status = String(row?.actionStatus || "").toUpperCase();
    return Boolean(row?.paidAt) || status === "PAID";
  }

  async parseExcel(file: Express.Multer.File, body: any) {
    if (!file?.buffer) {
      throw new BadRequestException("Không nhận được file Excel.");
    }

    const workbook = XLSX.read(file.buffer, {
      type: "buffer",
      cellDates: true,
    });
    const sheetName = workbook.SheetNames[0];

    if (!sheetName) {
      throw new BadRequestException("File không có sheet dữ liệu.");
    }

    const sheet = workbook.Sheets[sheetName];
    const range = XLSX.utils.decode_range(sheet["!ref"] || "A1:S1");
    const matrix = this.sheetToMatrix(sheet, range);

    const summary = this.extractSummarySmart(matrix, sheet);
    const headerResult = this.findHeaderRowSmart(matrix);
    const finalHeader = headerResult || this.getFallbackHeader();
    const parserMode = headerResult ? "SMART" : "FALLBACK_GHN_FIXED";

    const dataStartRowIndex = finalHeader.headerRowIndex + 1;
    const rows: any[] = [];

    for (let r = dataStartRowIndex; r <= range.e.r; r++) {
      const row = matrix[r] || [];
      const parsed = this.parseRow(row, finalHeader.headerMap, r + 1);

      if (!parsed.ghnOrderCode) continue;

      const code = normalize(parsed.ghnOrderCode);
      if (code.includes("ma don")) continue;
      if (code.includes("tong")) continue;
      if (code.includes("khach hang")) continue;

      rows.push(parsed);
    }

    const transferCode =
      body?.transferCode || this.detectTransferCode(matrix) || null;
    const transferDate =
      body?.transferDate || this.detectTransferDate(matrix) || null;

    const batch = await this.prisma.ghnCodReconciliationBatch.create({
      data: {
        fileName: file.originalname,
        transferCode,
        transferDate,
        totalRows: rows.length,
        totalAmount: summary.totalReconcile,
        transferFee: summary.transferFee,
        netAmount: summary.netAmount,
        parserMode,
        sourceType: "EXCEL",
        note: body?.note || null,
        status: "DRAFT",
      },
    });

    const partialReturnBaseCodes = new Set(
      rows
        .filter((r) => /_PR$/i.test(r.ghnOrderCode))
        .map((r) => r.ghnOrderCode.replace(/_PR$/i, "")),
    );

    const enrichedRows = await Promise.all(
      rows.map(async (row) => {
        const issueTypes: string[] = [];

        const isPartialReturn = /_PR$/i.test(row.ghnOrderCode);
        const baseGhnCode = isPartialReturn
          ? row.ghnOrderCode.replace(/_PR$/i, "")
          : row.ghnOrderCode;

        const hasPrInFile = partialReturnBaseCodes.has(baseGhnCode);

        const shipment = await this.prisma.shipment.findFirst({
          where: {
            OR: [
              { trackingCode: row.ghnOrderCode },
              { trackingCode: baseGhnCode },
            ],
          },
          include: { order: true },
        });

        if (!shipment?.order) {
          issueTypes.push("NOT_FOUND_INTERNAL_ORDER");
        }

        if (isPartialReturn) {
          issueTypes.push("PARTIAL_RETURN");
        }

        const partialRecord = shipment?.order
          ? await (this.prisma as any).partialDeliveryRecord.findFirst({
              where: {
                OR: [
                  { orderId: shipment.order.id },
                  { orderCode: shipment.order.orderCode },
                  { ghnTrackingCode: baseGhnCode },
                ],
              },
              orderBy: { createdAt: "desc" },
            })
          : null;

        const reference = await this.resolveCodReference(shipment?.order, shipment, isPartialReturn);
        const systemShippingFee = Number((shipment as any)?.shippingFee || 0);

        const adjustedCod = this.finiteMoney(partialRecord?.adjustedCod);
        const originalCod = this.finiteMoney(partialRecord?.originalCod);

        const applicablePartial = partialRecord &&
          (!partialRecord.ghnTrackingCode || String(partialRecord.ghnTrackingCode).toUpperCase() === baseGhnCode.toUpperCase())
          ? partialRecord : null;
        const codIssues = row.partnerCodPresent
          ? this.codComparisonIssues(reference, row.codAmount, applicablePartial)
          : [];
        const partialAmountMatched = codIssues.includes("MATCHED_BY_PARTIAL_DELIVERY");

        if (!row.partnerCodPresent && !this.canAssumeZeroCod(reference)) {
          issueTypes.push("MISSING_PARTNER_COD");
        }
        if (shipment?.order) {
          issueTypes.push(...codIssues);
          if (!isPartialReturn && hasPrInFile && !partialRecord) {
            issueTypes.push("MISSING_PARTIAL_DELIVERY_RECORD");
          }

          if (
            row.serviceFee &&
            systemShippingFee &&
            row.serviceFee !== systemShippingFee
          ) {
            issueTypes.push("FEE_MISMATCH");
          }
        }

        const returnReceivedAt = partialRecord?.returnReceivedAt || null;
        const returnReceived = Boolean(returnReceivedAt);

        if (
          (hasPrInFile || isPartialReturn || partialAmountMatched) &&
          partialRecord &&
          !returnReceived
        ) {
          issueTypes.push("PARTIAL_RETURN_NOT_RECEIVED");
        }

        const reconciliationStatus = this.getReconciliationStatus(issueTypes);

        const savedRow = await this.prisma.ghnCodReconciliationRow.create({
          data: {
            batchId: batch.id,
            orderId: shipment?.order?.id || null,
            orderCode: shipment?.order?.orderCode || null,
            shipmentId: shipment?.id || null,
            ghnCode: row.ghnOrderCode,
            customerOrderCode: row.customerOrderCode || null,
            ghnStatus: row.ghnStatus || null,
            codAmount: row.codAmount || 0,
            serviceFee: row.serviceFee || 0,
            totalReconcileAmount: row.totalReconcileAmount || 0,
            reconciliationStatus,
            issues: issueTypes,
            sourceType: "EXCEL",
            actionStatus: "DRAFT",
            partialDeliveryRecordId: partialRecord?.id || null,
            partialDeliveryAdjustedCod: adjustedCod,
            ...this.codSnapshotData(reference),
            partialReturnReceived: partialRecord ? returnReceived : null,
          },
        });

        if (shipment?.id) {
          await this.prisma.shipment.update({
            where: { id: shipment.id },
            data: {
              codReconciliationStatus: reconciliationStatus,
              codReconciledAt: new Date(),
              codReconciliationBatchId: batch.id,
              codReconciliationRowId: savedRow.id,
              codReconciliationIssue: issueTypes.join(", "),
              codReconciliationAmount: row.totalReconcileAmount || 0,
            } as any,
          });
        }

        return {
          ...row,
          reconciliationRowId: savedRow.id,
          reconciliationStatus,
          reconciledAt: savedRow.createdAt,
          internalOrderId: shipment?.order?.id || null,
          systemOrderCode: shipment?.order?.orderCode || null,
          systemOrderStatus: shipment?.order?.status || null,
          orderTotal: this.finiteMoney(shipment?.order?.finalAmount),
          ...reference,
          systemShippingFee,
          hasPrInFile,
          partialDeliveryRecordId: partialRecord?.id || null,
          partialDeliveryAdjustedCod: adjustedCod,
          partialDeliveryOriginalCod: originalCod,
          partialDeliveryMatched: partialAmountMatched,
          partialReturnReceived: returnReceived,
          partialReturnReceivedAt: returnReceivedAt,
          issueTypes,
          sourceType: "EXCEL",
          actionStatus: "DRAFT",
          savedAt: null,
          confirmedAt: null,
          paidAt: null,
          paymentSourceId: null,
          paymentAmount: 0,
        };
      }),
    );

    const matchedRows = enrichedRows.filter(
      (r) =>
        r.reconciliationStatus === "MATCHED" ||
        r.reconciliationStatus === "MATCHED_BY_PARTIAL_DELIVERY",
    ).length;

    const mismatchRows = enrichedRows.length - matchedRows;

    await this.prisma.ghnCodReconciliationBatch.update({
      where: { id: batch.id },
      data: {
        totalRows: enrichedRows.length,
        matchedRows,
        mismatchRows,
      },
    });

    return {
      batch: {
        id: batch.id,
        fileName: file.originalname,
        transferCode,
        transferDate,
        totalRows: enrichedRows.length,
        matchedRows,
        mismatchRows,
        totalCodAmount: summary.totalReconcile,
        totalFeeAmount: summary.transferFee,
        totalNetAmount: summary.netAmount,
        parserMode,
        sourceType: "EXCEL",
        status: "DRAFT",
        savedAt: null,
        confirmedAt: null,
        paidAt: null,
      },
      rows: enrichedRows,
      summary: {
        notFoundOrder: enrichedRows.filter((r) =>
          r.issueTypes.includes("NOT_FOUND_INTERNAL_ORDER"),
        ).length,
        codMismatch: enrichedRows.filter((r) =>
          r.issueTypes.includes("COD_MISMATCH"),
        ).length,
        feeMismatch: enrichedRows.filter((r) =>
          r.issueTypes.includes("FEE_MISMATCH"),
        ).length,
        partialReturn: enrichedRows.filter((r) =>
          r.issueTypes.includes("PARTIAL_RETURN"),
        ).length,
        matchedByPartialDelivery: enrichedRows.filter((r) =>
          r.issueTypes.includes("MATCHED_BY_PARTIAL_DELIVERY"),
        ).length,
        partialReturnNotReceived: enrichedRows.filter((r) =>
          r.issueTypes.includes("PARTIAL_RETURN_NOT_RECEIVED"),
        ).length,
        noMoney: 0,
      },
    };
  }


  async parseManual(body: any = {}) {
    // Mỗi dòng: MÃ_VẬN_ĐƠN [TAB hoặc | hoặc ;] COD_GHN [TAB hoặc | hoặc ;] PHÍ_GHN.
    // Chỉ có mã: không được giả định COD đối tác bằng COD nội bộ.
    const rawManual = String(body?.codesText || body?.text || body?.orderCodes || body?.codes || "");
    const manualAmountByCode = new Map<string, { cod: number; fee: number | null }>();
    for (const line of rawManual.split(/\r?\n/)) {
      const parts = line.split(/[\t|;]/).map((part) => part.trim()).filter(Boolean);
      if (parts.length < 2 || !/^[A-Z0-9_-]{5,}$/i.test(parts[0])) continue;
      const parseAmount = (value: string): number | null => {
        const normalized = value.replace(/(?:đ|vnd|\s)/gi, "").replace(/[.,]/g, "");
        return /^-?\d+$/.test(normalized) ? Number(normalized) : null;
      };
      const cod = parseAmount(parts[1]);
      if (cod === null || cod < 0) throw new BadRequestException(`COD đối tác HVC không hợp lệ tại mã ${parts[0]}`);
      const fee = parts[2] ? parseAmount(parts[2]) : null;
      if (parts[2] && (fee === null || fee < 0)) throw new BadRequestException(`Phí GHN không hợp lệ tại mã ${parts[0]}`);
      manualAmountByCode.set(parts[0].toUpperCase(), { cod, fee });
    }
    // Tránh lấy các số tiền thành mã đơn khi dán nhiều cột từ Excel.
    const parsedManualCodes = rawManual.split(/\r?\n/).flatMap((line) => {
      const parts = line.split(/[\t|;]/).map((part) => part.trim()).filter(Boolean);
      return parts.length >= 2 && /^[A-Z0-9_-]{5,}$/i.test(parts[0]) ? [parts[0]] : this.extractManualCodes(line);
    });
    const actualCodes = Array.from(new Set(parsedManualCodes)).slice(0, 500);
    if (!actualCodes.length) {
      throw new BadRequestException("Chưa có mã đơn hợp lệ để đối soát.");
    }
    const transferCode = body?.transferCode || `MANUAL_${Date.now()}`;
    const transferDate = body?.transferDate || null;

    const batch = await this.prisma.ghnCodReconciliationBatch.create({
      data: {
        fileName: `Đối soát nhập tay ${actualCodes.length} đơn`,
        transferCode,
        transferDate,
        totalRows: actualCodes.length,
        totalAmount: 0,
        transferFee: 0,
        netAmount: 0,
        parserMode: "MANUAL_INPUT",
        sourceType: "MANUAL_INPUT",
        note: body?.note || null,
        status: "DRAFT",
      },
    });

    const enrichedRows = await Promise.all(
      actualCodes.map(async (code, index) => {
        const issueTypes: string[] = [];
        const isPartialReturn = /_PR$/i.test(code);
        const baseCode = isPartialReturn ? code.replace(/_PR$/i, "") : code;
        const lookupCodes = this.buildManualLookupCodes(code);
        const baseLookupCodes = this.buildManualLookupCodes(baseCode);
        const allLookupCodes = Array.from(new Set([...lookupCodes, ...baseLookupCodes]));

        // Manual input có thể là:
        // - mã đơn nội bộ đầy đủ: ORD-1778296737260
        // - phần số của mã đơn: 1778296737260
        // - mã vận đơn GHN: GYW...
        // - mã SAPO/customerOrderCode trong file GHN
        // Vì vậy không chỉ tìm trackingCode exact, mà phải thử cả ORD-{số}, orderCode, customerOrderCode và suffix orderCode.
        const shipmentByTracking = await this.prisma.shipment.findFirst({
          where: {
            OR: allLookupCodes.flatMap((value) => [
              { trackingCode: value },
              { trackingCode: { contains: value, mode: "insensitive" as any } },
            ]),
          },
          include: { order: true },
          orderBy: { createdAt: "desc" },
        });

        let order =
          shipmentByTracking?.order ||
          (await (this.prisma as any).order
            .findFirst({
              where: {
                OR: [
                  ...allLookupCodes.map((value) => ({ orderCode: value })),
                  ...allLookupCodes.map((value) => ({ orderCode: { endsWith: value, mode: "insensitive" } })),
                  ...allLookupCodes.map((value) => ({ source: { contains: value, mode: "insensitive" } })),
                ],
              },
              orderBy: { createdAt: "desc" },
            })
            .catch(() => null));

        // Mã vận đơn SPX/AhaMove/Viettel... đôi khi chỉ được lưu trong
        // ghi chú đơn nội bộ, chưa có bản ghi Shipment tương ứng.
        // Chỉ fallback với mã HVC dài, kiểm tra token nguyên vẹn và duy nhất,
        // tuyệt đối không ghép một đoạn số/mã trùng với đơn khác.
        let matchedByOrderNote = false;
        if (!order && /^[A-Z0-9_-]{8,}$/i.test(baseCode)) {
          const noteCandidates = await this.prisma.order.findMany({
            where: { note: { contains: baseCode, mode: "insensitive" } },
            take: 10,
            orderBy: { createdAt: "desc" },
          });
          const exactMatches = noteCandidates.filter((candidate) =>
            String(candidate.note || "")
              .toUpperCase()
              .split(/[^A-Z0-9_-]+/)
              .some((token) => token === baseCode.toUpperCase()),
          );
          if (exactMatches.length === 1 && noteCandidates.length < 10) {
            order = exactMatches[0];
            matchedByOrderNote = true;
          }
        }

        const shipment =
          shipmentByTracking ||
          (order?.id
            ? await this.prisma.shipment.findFirst({
                where: { orderId: order.id },
                orderBy: { createdAt: "desc" },
                include: { order: true },
              })
            : null);

        const finalOrder = shipment?.order || order || null;

        if (!finalOrder) {
          issueTypes.push("NOT_FOUND_INTERNAL_ORDER");
        }

        if (isPartialReturn) {
          issueTypes.push("PARTIAL_RETURN");
        }

        const partialRecord = finalOrder
          ? await (this.prisma as any).partialDeliveryRecord
              .findFirst({
                where: {
                  OR: [
                    { orderId: finalOrder.id },
                    { orderCode: finalOrder.orderCode },
                    { ghnTrackingCode: baseCode },
                  ],
                },
                orderBy: { createdAt: "desc" },
              })
              .catch(() => null)
          : null;

        const reference = await this.resolveCodReference(finalOrder, shipment, isPartialReturn);
        const systemShippingFee = Number((shipment as any)?.shippingFee || 0);
        const entered = manualAmountByCode.get(code.toUpperCase());
        const codAmount = entered?.cod ?? 0;
        const serviceFee = entered?.fee ?? systemShippingFee;
        const totalReconcileAmount = codAmount - serviceFee;
        // Đơn không thu hộ (COD hệ thống = 0): 0 là giá trị hợp lệ,
        // không cần nhập lại COD đối tác chỉ để xác nhận giao dịch trả trước.
        // Riêng COD hệ thống > 0 vẫn bắt buộc có số đối tác thực tế.
        if (!entered && !this.canAssumeZeroCod(reference)) {
          issueTypes.push("MISSING_PARTNER_COD");
        } else if (entered && finalOrder) {
          const applicablePartial = partialRecord && (!partialRecord.ghnTrackingCode ||
            !shipment?.trackingCode || String(partialRecord.ghnTrackingCode).toUpperCase() === String(shipment.trackingCode).replace(/_PR$/i, "").toUpperCase())
            ? partialRecord : null;
          issueTypes.push(...this.codComparisonIssues(reference, codAmount, applicablePartial));
        }
        if (entered?.fee !== null && entered?.fee !== undefined && entered.fee !== systemShippingFee) {
          issueTypes.push("FEE_MISMATCH");
        }
        const adjustedCod = this.finiteMoney(partialRecord?.adjustedCod);
        const originalCod = this.finiteMoney(partialRecord?.originalCod);
        const returnReceivedAt = partialRecord?.returnReceivedAt || null;
        const returnReceived = Boolean(returnReceivedAt);

        if ((isPartialReturn || Boolean(partialRecord)) && partialRecord && !returnReceived) {
          issueTypes.push("PARTIAL_RETURN_NOT_RECEIVED");
        }

        const reconciliationStatus = this.getReconciliationStatus(issueTypes);

        const savedRow = await this.prisma.ghnCodReconciliationRow.create({
          data: {
            batchId: batch.id,
            orderId: finalOrder?.id || null,
            orderCode: finalOrder?.orderCode || null,
            shipmentId: shipment?.id || null,
            ghnCode: matchedByOrderNote ? code : (shipment?.trackingCode || code),
            customerOrderCode: finalOrder?.orderCode || code,
            ghnStatus:
              (shipment as any)?.shippingStatus ||
              (shipment as any)?.partnerStatus ||
              (shipment as any)?.status ||
              "Nhập tay",
            codAmount,
            serviceFee,
            totalReconcileAmount,
            reconciliationStatus,
            issues: issueTypes,
            inputCode: code,
            sourceType: "MANUAL_INPUT",
            actionStatus: "DRAFT",
            partialDeliveryRecordId: partialRecord?.id || null,
            partialDeliveryAdjustedCod: adjustedCod,
            ...this.codSnapshotData(reference),
            partialReturnReceived: partialRecord ? returnReceived : null,
          },
        });

        if (shipment?.id) {
          await this.prisma.shipment.update({
            where: { id: shipment.id },
            data: {
              codReconciliationStatus: reconciliationStatus,
              codReconciledAt: new Date(),
              codReconciliationBatchId: batch.id,
              codReconciliationRowId: savedRow.id,
              codReconciliationIssue: issueTypes.join(", "),
              codReconciliationAmount: totalReconcileAmount,
            } as any,
          });
        }

        return {
          rowNumber: index + 1,
          reconciliationRowId: savedRow.id,
          reconciliationStatus,
          reconciledAt: savedRow.createdAt,
          ghnOrderCode: matchedByOrderNote ? code : (shipment?.trackingCode || code),
          customerOrderCode: finalOrder?.orderCode || code,
          systemOrderCode: finalOrder?.orderCode || null,
          internalOrderId: finalOrder?.id || null,
          systemOrderStatus: finalOrder?.status || null,
          orderTotal: this.finiteMoney(finalOrder?.finalAmount),
          storeName:
            (finalOrder as any)?.branch?.name ||
            (finalOrder as any)?.branchName ||
            "Đối soát nhập tay",
          recipientName: (finalOrder as any)?.customerName || null,
          ghnStatus:
            (shipment as any)?.shippingStatus ||
            (shipment as any)?.partnerStatus ||
            (shipment as any)?.status ||
            "Nhập tay",
          codAmount,
          serviceFee,
          totalReconcileAmount,
          ...reference,
          systemShippingFee,
          hasPrInFile: false,
          partialDeliveryRecordId: partialRecord?.id || null,
          partialDeliveryAdjustedCod: adjustedCod,
          partialDeliveryOriginalCod: originalCod,
          partialDeliveryMatched: issueTypes.includes("MATCHED_BY_PARTIAL_DELIVERY"),
          partialReturnReceived: partialRecord ? returnReceived : null,
          partialReturnReceivedAt: returnReceivedAt,
          issueTypes,
          inputCode: code,
          sourceType: "MANUAL_INPUT",
          actionStatus: "DRAFT",
          savedAt: null,
          confirmedAt: null,
          paidAt: null,
          paymentSourceId: null,
          paymentAmount: 0,
        };
      }),
    );

    const matchedRows = enrichedRows.filter(
      (r) =>
        r.reconciliationStatus === "MATCHED" ||
        r.reconciliationStatus === "MATCHED_BY_PARTIAL_DELIVERY",
    ).length;
    const mismatchRows = enrichedRows.length - matchedRows;
    const totalCodAmount = enrichedRows.reduce(
      (sum, row) => sum + Number(row.codAmount || 0),
      0,
    );
    const totalFeeAmount = enrichedRows.reduce(
      (sum, row) => sum + Number(row.serviceFee || 0),
      0,
    );
    const totalNetAmount = enrichedRows.reduce(
      (sum, row) => sum + Number(row.totalReconcileAmount || 0),
      0,
    );

    await this.prisma.ghnCodReconciliationBatch.update({
      where: { id: batch.id },
      data: {
        totalRows: enrichedRows.length,
        matchedRows,
        mismatchRows,
        totalAmount: totalCodAmount,
        transferFee: totalFeeAmount,
        netAmount: totalNetAmount,
      },
    });

    return {
      batch: {
        id: batch.id,
        fileName: `Đối soát nhập tay ${actualCodes.length} đơn`,
        transferCode,
        transferDate,
        totalRows: enrichedRows.length,
        matchedRows,
        mismatchRows,
        totalCodAmount,
        totalFeeAmount,
        totalNetAmount,
        parserMode: "MANUAL_INPUT",
        sourceType: "MANUAL_INPUT",
        status: "DRAFT",
        savedAt: null,
        confirmedAt: null,
        paidAt: null,
      },
      rows: enrichedRows,
      summary: {
        notFoundOrder: enrichedRows.filter((r) =>
          r.issueTypes.includes("NOT_FOUND_INTERNAL_ORDER"),
        ).length,
        codMismatch: enrichedRows.filter((r) => r.issueTypes.includes("COD_MISMATCH")).length,
        feeMismatch: 0,
        partialReturn: enrichedRows.filter((r) =>
          r.issueTypes.includes("PARTIAL_RETURN"),
        ).length,
        matchedByPartialDelivery: enrichedRows.filter((r) =>
          r.issueTypes.includes("MATCHED_BY_PARTIAL_DELIVERY"),
        ).length,
        partialReturnNotReceived: enrichedRows.filter((r) =>
          r.issueTypes.includes("PARTIAL_RETURN_NOT_RECEIVED"),
        ).length,
        noMoney: 0,
      },
    };
  }

  async updatePartnerCod(rowId: string, body: any = {}) {
    const raw = body?.codAmount;
    if (raw === null || raw === undefined || String(raw).trim() === "") {
      throw new BadRequestException("Nhập số tiền COD đối tác HVC, kể cả 0đ.");
    }
    const codAmount = Number(String(raw).replace(/[,\s]/g, ""));
    if (!Number.isSafeInteger(codAmount) || codAmount < 0) {
      throw new BadRequestException("COD đối tác HVC phải là số nguyên không âm.");
    }
    const row = await this.prisma.ghnCodReconciliationRow.findUnique({ where: { id: rowId } });
    if (!row) throw new BadRequestException("Không tìm thấy dòng đối soát.");
    if (["CONFIRMED", "PAID"].includes(String(row.actionStatus || "").toUpperCase()) || row.confirmedAt || row.paidAt) {
      throw new BadRequestException("Dòng đã xác nhận/thanh toán không được sửa COD.");
    }
    const shipment = row.shipmentId
      ? await this.prisma.shipment.findUnique({ where: { id: row.shipmentId } })
      : null;
    const order = row.orderId
      ? await this.prisma.order.findUnique({ where: { id: row.orderId } })
      : shipment ? await this.prisma.order.findUnique({ where: { id: shipment.orderId } }) : null;
    const reference = this.savedCodReference(row) || await this.resolveCodReference(order, shipment, /_PR$/i.test(row.ghnCode || ""));
    const issues = this.rowIssues(row).filter((issue) =>
      !["MISSING_PARTNER_COD", "COD_MISMATCH", "MATCHED_BY_PARTIAL_DELIVERY", "PARTIAL_DELIVERY_AMOUNT_MISMATCH", "UNKNOWN_ORIGINAL_COD"].includes(issue),
    );
    if (!issues.includes("NOT_FOUND_INTERNAL_ORDER")) {
      issues.push(...this.codComparisonIssues(reference, codAmount,
        row.partialDeliveryRecordId ? { adjustedCod: row.partialDeliveryAdjustedCod } : null));
    }
    const reconciliationStatus = this.getReconciliationStatus(issues);
    const serviceFee = Number(row.serviceFee || 0);
    const totalReconcileAmount = codAmount - serviceFee;
    const updated = await this.prisma.ghnCodReconciliationRow.update({
      where: { id: rowId },
      data: { codAmount, totalReconcileAmount, reconciliationStatus, issues, ...this.codSnapshotData(reference),
        actionNote: `COD đối tác HVC nhập tay: ${codAmount}đ${body?.note ? ` - ${String(body.note).slice(0, 300)}` : ""}` },
    });
    if (row.shipmentId) {
      await this.prisma.shipment.update({ where: { id: row.shipmentId }, data: {
        codReconciliationStatus: reconciliationStatus,
        codReconciliationIssue: issues.join(", "),
        codReconciliationAmount: totalReconcileAmount,
      } as any });
    }
    await this.recalculateBatchTotals(row.batchId);
    return { ok: true, rowId, codAmount, serviceFee, totalReconcileAmount,
      reconciliationStatus, issueTypes: issues, ...reference, legacyCodReference: false };
  }

  async saveBatch(batchId: string, body: any = {}) {
    const rowIds = this.normalizeIdList(body?.rowIds);
    const rows = await this.findReconciliationRows(batchId, rowIds, body?.scope);

    if (!rows.length) {
      throw new BadRequestException("Không có dòng đối soát để lưu.");
    }

    const now = new Date();
    const actorId = this.getActorId(body);

    await (this.prisma as any).ghnCodReconciliationRow.updateMany({
      where: { id: { in: rows.map((row: any) => row.id) } },
      data: {
        actionStatus: "SAVED",
        savedAt: now,
        savedById: actorId,
        actionNote: body?.note || null,
      },
    });

    await (this.prisma as any).ghnCodReconciliationBatch.update({
      where: { id: batchId },
      data: {
        status: "SAVED",
        savedAt: now,
        savedById: actorId,
        note: body?.note || undefined,
      },
    });

    await this.recalculateBatchTotals(batchId);

    return {
      ok: true,
      batchId,
      actionStatus: "SAVED",
      savedAt: now,
      affectedRows: rows.length,
      affectedRowIds: rows.map((row: any) => row.id),
      message: `Đã lưu ${rows.length} dòng đối soát GHN vào database.`,
      note: body?.note || null,
    };
  }

  private async assertActualCodPresent(rows: any[]) {
    for (const row of rows.filter(r => this.rowIssues(r).includes("MISSING_PARTNER_COD"))) {
      let reference = this.savedCodReference(row);
      if (!reference && row.shipmentId) {
        const shipment = await this.prisma.shipment.findUnique({ where: { id: row.shipmentId }, include: { order: true } });
        reference = await this.resolveCodReference(shipment?.order, shipment, /_PR$/i.test(row.ghnCode || ""));
      }
      if (!reference || !this.canAssumeZeroCod(reference)) {
        throw new BadRequestException("Có đơn chưa nhập COD GHN thực tế. Nhập số thực (kể cả 0đ) trước khi xác nhận.");
      }
    }
  }

  async confirmBatch(batchId: string, body: any = {}) {
    const rowIds = this.normalizeIdList(body?.rowIds);
    const rows = await this.findReconciliationRows(batchId, rowIds, body?.scope);

    if (!rows.length) {
      throw new BadRequestException("Không có dòng đối soát để xác nhận.");
    }

    await this.assertActualCodPresent(rows);

    // Phiên nhập tay có thể lưu mã đơn mà thiếu orderId/shipmentId.
    // Định danh lại theo mã đơn CHÍNH XÁC trước khi chốt, không tạo vận đơn giả.
    const pendingCodes: string[] = Array.from(new Set<string>(rows.flatMap((row: any) => [row.orderCode, row.customerOrderCode]
      .map((v: unknown) => String(v || "").trim()).filter((v: string) => /^ORD-[a-z0-9_-]+$/i.test(v)))));
    const resolvedOrders = pendingCodes.length ? await this.prisma.order.findMany({
      where: { orderCode: { in: pendingCodes } }, select: { id: true, orderCode: true },
    }) : [];
    const orderByCode = new Map(resolvedOrders.map((o) => [o.orderCode, o.id]));
    const effectiveOrderIds: string[] = Array.from(new Set<string>(rows.map((row: any) => String(row.orderId || orderByCode.get(String(row.orderCode || "")) || orderByCode.get(String(row.customerOrderCode || "")) || "")).filter((value: string) => Boolean(value))));
    const resolvedShipments = effectiveOrderIds.length ? await this.prisma.shipment.findMany({
      where: { orderId: { in: effectiveOrderIds } }, select: { id: true, orderId: true, carrier: true },
    }) : [];
    const shipmentByOrderId = new Map(resolvedShipments.map((s) => [s.orderId, s]));
    const effectiveRows = rows.map((row: any) => {
      const orderId = String(row.orderId || orderByCode.get(String(row.orderCode || "")) || orderByCode.get(String(row.customerOrderCode || "")) || "");
      const shipment = shipmentByOrderId.get(orderId);
      // Chỉ liên kết vận đơn GHN; đơn không có vận đơn vẫn được lưu trạng thái phiên.
      return { ...row, orderId: orderId || null,
        shipmentId: row.shipmentId || (shipment && String(shipment.carrier || "").toUpperCase().includes("GHN") ? shipment.id : null) };
    });
    // Gắn lại khóa để sau này quản lý từ trang đơn hàng không bị mất trạng thái.
    await Promise.all(effectiveRows.filter((row: any) => row.orderId && (!rows.find((r: any) => r.id === row.id)?.orderId || (!rows.find((r: any) => r.id === row.id)?.shipmentId && row.shipmentId)))
      .map((row: any) => (this.prisma as any).ghnCodReconciliationRow.update({
        where: { id: row.id }, data: { orderId: row.orderId, ...(row.shipmentId ? { shipmentId: row.shipmentId } : {}) },
      })));

    const now = new Date();
    const actorId = this.getActorId(body);
    const ids = rows.map((row: any) => row.id);

    await (this.prisma as any).ghnCodReconciliationRow.updateMany({
      where: { id: { in: ids } },
      data: {
        actionStatus: "CONFIRMED",
        savedAt: now,
        savedById: actorId,
        confirmedAt: now,
        confirmedById: actorId,
        actionNote: body?.note || null,
      },
    });

    await Promise.all(
      effectiveRows
        .filter((row: any) => row.shipmentId)
        .map((row: any) =>
          this.prisma.shipment.update({
            where: { id: row.shipmentId },
            data: {
              codReconciliationStatus: "CONFIRMED",
              codReconciledAt: now,
              codReconciliationBatchId: batchId,
              codReconciliationRowId: row.id,
              codReconciliationIssue: Array.isArray(row.issues) ? row.issues.join(", ") : String(row.issues || ""),
              codReconciliationAmount: Number(row.totalReconcileAmount || 0),
            } as any,
          }),
        ),
    );

    // Xác nhận đối soát GHN nghĩa là COD đã được đối chiếu với phiên GHN và
    // không còn là "Chờ đối soát COD" trên danh sách đơn. Vì vậy cập nhật
    // trạng thái thanh toán đơn + ghi nhận payment COD_GHN ngay ở bước xác nhận.
    await Promise.all(
      effectiveRows
        .filter((row: any) => row.orderId)
        .map((row: any) =>
          this.syncOrderCodPaymentAfterReconciliation(
            row,
            now,
            body?.paymentSourceId || null,
            body?.paymentNote || body?.note || "Xác nhận đối soát COD GHN",
          ),
        ),
    );

    await (this.prisma as any).ghnCodReconciliationBatch.update({
      where: { id: batchId },
      data: {
        status: "CONFIRMED",
        savedAt: now,
        savedById: actorId,
        confirmedAt: now,
        confirmedById: actorId,
        note: body?.note || undefined,
      },
    });

    await this.recalculateBatchTotals(batchId);

    return {
      ok: true,
      batchId,
      actionStatus: "CONFIRMED",
      savedAt: now,
      confirmedAt: now,
      affectedRows: rows.length,
      affectedRowIds: ids,
      message: `Đã xác nhận ${rows.length} dòng đối soát GHN, cập nhật đơn hàng sang đã thanh toán và lưu vào database.`,
    };
  }

  async markBatchPaid(batchId: string, body: any = {}) {
    const rowIds = this.normalizeIdList(body?.rowIds);
    const rows = await this.findReconciliationRows(batchId, rowIds, body?.scope);

    if (!rows.length) {
      throw new BadRequestException("Không có dòng đối soát để thanh toán.");
    }
    await this.assertActualCodPresent(rows);

    const now = new Date();
    const actorId = this.getActorId(body);
    const ids = rows.map((row: any) => row.id);
    const totalAmount = rows.reduce(
      (sum: number, row: any) => sum + Number(row.totalReconcileAmount || 0),
      0,
    );

    await Promise.all(
      rows.map((row: any) =>
        (this.prisma as any).ghnCodReconciliationRow.update({
          where: { id: row.id },
          data: {
            actionStatus: "PAID",
            savedAt: row.savedAt || now,
            savedById: row.savedById || actorId,
            confirmedAt: row.confirmedAt || now,
            confirmedById: row.confirmedById || actorId,
            paidAt: now,
            paidById: actorId,
            paymentSourceId: body?.paymentSourceId || row.paymentSourceId || null,
            paymentAmount: Number(row.totalReconcileAmount || 0),
            paymentNote: body?.paymentNote || body?.note || null,
            actionNote: body?.note || null,
          },
        }),
      ),
    );

    await Promise.all(
      rows
        .filter((row: any) => row.shipmentId)
        .map((row: any) =>
          this.prisma.shipment.update({
            where: { id: row.shipmentId },
            data: {
              codReconciliationStatus: "PAID",
              codReconciledAt: now,
              codReconciliationBatchId: batchId,
              codReconciliationRowId: row.id,
              codReconciliationIssue: Array.isArray(row.issues) ? row.issues.join(", ") : String(row.issues || ""),
              codReconciliationAmount: Number(row.totalReconcileAmount || 0),
            } as any,
          }),
        ),
    );

    await Promise.all(
      rows
        .filter((row: any) => row.orderId)
        .map((row: any) =>
          this.syncOrderCodPaymentAfterReconciliation(row, now, body?.paymentSourceId || null, body?.paymentNote || body?.note || null),
        ),
    );

    await (this.prisma as any).ghnCodReconciliationBatch.update({
      where: { id: batchId },
      data: {
        status: "PAID",
        savedAt: now,
        savedById: actorId,
        confirmedAt: now,
        confirmedById: actorId,
        paidAt: now,
        paidById: actorId,
        paymentSourceId: body?.paymentSourceId || null,
        paymentAmount: totalAmount,
        paymentNote: body?.paymentNote || body?.note || null,
        note: body?.note || undefined,
      },
    });

    await this.recalculateBatchTotals(batchId);

    return {
      ok: true,
      batchId,
      actionStatus: "PAID",
      savedAt: now,
      confirmedAt: now,
      paidAt: now,
      affectedRows: rows.length,
      affectedRowIds: ids,
      totalAmount,
      message: `Đã ghi nhận thanh toán ${rows.length} dòng đối soát GHN và lưu vào database.`,
    };
  }


  async deleteRows(rowIdsInput: any, batchId?: string) {
    const rowIds = this.normalizeIdList(rowIdsInput);

    if (!rowIds.length) {
      throw new BadRequestException("Chọn ít nhất 1 dòng đối soát để xóa.");
    }

    const where: any = { id: { in: rowIds } };
    if (batchId) where.batchId = batchId;

    const rows = await (this.prisma as any).ghnCodReconciliationRow.findMany({
      where,
      select: {
        id: true,
        batchId: true,
        shipmentId: true,
        actionStatus: true,
        confirmedAt: true,
        paidAt: true,
      },
    });

    if (rows.some((row: any) => row.confirmedAt || row.paidAt || ["CONFIRMED", "PAID"].includes(String(row.actionStatus || "").toUpperCase()))) {
      throw new BadRequestException("Không được xóa dòng đối soát đã xác nhận hoặc đã thanh toán.");
    }

    if (!rows.length) {
      throw new BadRequestException("Không tìm thấy dòng đối soát cần xóa.");
    }

    const affectedBatchIds: string[] = Array.from(
      new Set<string>(rows.map((row: any) => String(row.batchId || "")).filter(Boolean)),
    );
    const shipmentIds: string[] = Array.from(
      new Set<string>(rows.map((row: any) => String(row.shipmentId || "")).filter(Boolean)),
    );

    if (shipmentIds.length) {
      await (this.prisma as any).shipment
        .updateMany({
          where: { id: { in: shipmentIds } },
          data: {
            codReconciliationStatus: null,
            codReconciledAt: null,
            codReconciliationBatchId: null,
            codReconciliationRowId: null,
            codReconciliationIssue: null,
            codReconciliationAmount: null,
          },
        })
        .catch(() => null);
    }

    await (this.prisma as any).ghnCodReconciliationRow.deleteMany({
      where: { id: { in: rows.map((row: any) => row.id) } },
    });

    await Promise.all(
      affectedBatchIds.map((id) => this.recalculateBatchTotals(id)),
    );

    return {
      ok: true,
      deletedRows: rows.length,
      deletedRowIds: rows.map((row: any) => row.id),
      affectedBatchIds,
      message: `Đã xóa ${rows.length} dòng đối soát GHN.`,
    };
  }

  async deleteBatch(batchId: string) {
    const id = String(batchId || "").trim();

    if (!id) {
      throw new BadRequestException("Thiếu mã phiên đối soát cần xóa.");
    }

    const batch = await (this.prisma as any).ghnCodReconciliationBatch.findUnique({
      where: { id },
    });

    if (!batch) {
      throw new BadRequestException("Không tìm thấy phiên đối soát cần xóa.");
    }

    const rows = await (this.prisma as any).ghnCodReconciliationRow.findMany({
      where: { batchId: id },
      select: {
        id: true,
        shipmentId: true,
      },
    });

    const shipmentIds = Array.from(
      new Set(rows.map((row: any) => String(row.shipmentId || "")).filter(Boolean)),
    );

    if (shipmentIds.length) {
      await (this.prisma as any).shipment
        .updateMany({
          where: { id: { in: shipmentIds } },
          data: {
            codReconciliationStatus: null,
            codReconciledAt: null,
            codReconciliationBatchId: null,
            codReconciliationRowId: null,
            codReconciliationIssue: null,
            codReconciliationAmount: null,
          },
        })
        .catch(() => null);
    }

    await (this.prisma as any).ghnCodReconciliationRow.deleteMany({
      where: { batchId: id },
    });

    await (this.prisma as any).ghnCodReconciliationBatch.delete({
      where: { id },
    });

    return {
      ok: true,
      batchId: id,
      deletedRows: rows.length,
      message: `Đã xóa phiên đối soát GHN và ${rows.length} dòng liên quan.`,
    };
  }

  private async syncOrderCodPaymentAfterReconciliation(
    row: any,
    paidAt: Date,
    paymentSourceId?: string | null,
    note?: string | null,
  ) {
    const orderId = String(row?.orderId || "").trim();

    if (!orderId) return;

    const paymentAmount = Number(row?.codAmount ?? 0);
    const transactionRef = `COD_GHN_RECONCILIATION:${row.id}`;
    const legacyTransactionRef = `GHN_COD_RECONCILIATION:${row.id}`;

    // COD = 0 không phải bằng chứng đã nhận tiền chuyển khoản.
    // Xác nhận đối soát COD không tự đánh dấu PAID cho đơn đã trả trước.
    if (paymentAmount <= 0) return;

    // COD > 0: ghi nhận thanh toán COD; trạng thái thanh toán cuối cùng
    // cần được đối chiếu với tổng nghĩa vụ thanh toán của đơn.


    const existedPayment = await (this.prisma as any).payment
      .findFirst({
        where: {
          orderId,
          OR: [{ transactionRef }, { transactionRef: legacyTransactionRef }],
        },
        select: { id: true },
      })
      .catch(() => null);

    if (existedPayment?.id) {
      await (this.prisma as any).payment
        .update({
          where: { id: existedPayment.id },
          data: {
            amount: paymentAmount,
            method: "COD_GHN",
            status: "PAID",
            paidAt,
            paymentSourceId: paymentSourceId || undefined,
            note: note || "Thanh toán COD GHN từ đối soát",
          },
        })
        .catch(() => null);
      return;
    }

    await (this.prisma as any).payment
      .create({
        data: {
          orderId,
          method: "COD_GHN",
          amount: paymentAmount,
          status: "PAID",
          paidAt,
          transactionRef,
          paymentSourceId: paymentSourceId || undefined,
          note: note || "Thanh toán COD GHN từ đối soát",
        },
      })
      .catch(() => null);
  }

  private async findReconciliationRows(
    batchId: string,
    rowIds: string[] = [],
    scope?: string,
  ) {
    const where: any = { batchId };

    if (rowIds.length) {
      where.id = { in: rowIds };
    } else if (scope && scope !== "all") {
      if (scope === "matched") {
        where.reconciliationStatus = {
          in: ["MATCHED", "MATCHED_BY_PARTIAL_DELIVERY"],
        };
      }

      if (scope === "problem") {
        where.reconciliationStatus = {
          notIn: ["MATCHED", "MATCHED_BY_PARTIAL_DELIVERY"],
        };
      }

      if (scope === "not_found") {
        where.reconciliationStatus = "NOT_FOUND";
      }
    }

    const rows = await (this.prisma as any).ghnCodReconciliationRow.findMany({
      where,
    });

    return rows;
  }

  private async markRows(rows: any[], markers: string[]) {
    await Promise.all(
      rows.map((row: any) =>
        (this.prisma as any).ghnCodReconciliationRow.update({
          where: { id: row.id },
          data: {
            issues: this.mergeIssues(row.issues, markers),
          },
        }),
      ),
    );
  }

  private mergeIssues(existing: any, markers: string[]) {
    const base = Array.isArray(existing)
      ? existing.map((item) => String(item || "").trim()).filter(Boolean)
      : String(existing || "")
          .split(",")
          .map((item) => item.trim())
          .filter(Boolean);

    return Array.from(new Set([...base, ...markers]));
  }

  private async recalculateBatchTotals(batchId: string) {
    const rows = await (this.prisma as any).ghnCodReconciliationRow.findMany({
      where: { batchId },
    });

    const matchedRows = rows.filter((row: any) => {
      const status = String(row.reconciliationStatus || "");
      return status === "MATCHED" || status === "MATCHED_BY_PARTIAL_DELIVERY";
    }).length;

    await (this.prisma as any).ghnCodReconciliationBatch
      .update({
        where: { id: batchId },
        data: {
          totalRows: rows.length,
          matchedRows,
          mismatchRows: rows.length - matchedRows,
        },
      })
      .catch(() => null);
  }


  private getActorId(body: any) {
    return String(body?.actorId || body?.userId || body?.staffId || "").trim() || null;
  }

  private normalizeIdList(input: any) {
    if (!Array.isArray(input)) return [];
    return Array.from(
      new Set(input.map((item) => String(item || "").trim()).filter(Boolean)),
    );
  }

  private buildManualLookupCodes(input: any) {
    const raw = String(input || "").trim();
    if (!raw) return [];

    const cleaned = raw.replace(/["'`<>()[\]{}]/g, "").trim();
    const upper = cleaned.toUpperCase();
    const noPr = upper.replace(/_PR$/i, "");
    const values = new Set<string>();

    [cleaned, upper, noPr].forEach((value) => {
      if (value) values.add(value);
    });

    // User thường paste mỗi phần số của mã ORD-..., ví dụ 1778296737260.
    // Bổ sung ORD-{number} để bắt đúng đơn nội bộ và lấy được shipment/COD/phí.
    if (/^\d{8,}$/.test(noPr)) {
      values.add(`ORD-${noPr}`);
    }

    // Nếu paste SAPO..._819497 thì vẫn giữ raw nhưng thêm phần trước dấu phân cách để dò rộng.
    const parts = noPr.split(/[_\-]/g).filter((x) => x.length >= 6);
    parts.forEach((part) => values.add(part));

    return Array.from(values).filter(Boolean);
  }

  private extractManualCodes(input: any) {
    const raw = Array.isArray(input) ? input.join("\n") : String(input || "");
    const directMatches = raw.match(/(?:ORD-[A-Z0-9_-]+|SAPO[A-Z0-9_-]+|[A-Z]{2,}[A-Z0-9]{4,}(?:_PR)?)/gi) || [];
    const tokenMatches = raw
      .split(/[\s,;|]+/g)
      .map((item) => item.replace(/["'`<>()[\]{}]/g, "").trim())
      .filter(Boolean);

    return Array.from(new Set([...directMatches, ...tokenMatches]))
      .map((item) => item.trim())
      .filter((item) => {
        const value = item.toUpperCase();
        if (value.length < 5) return false;
        if (value.startsWith("ORD-")) return true;
        if (value.startsWith("SAPO")) return true;
        if (!/[0-9]/.test(value)) return false;
        if (!/^[A-Z0-9_-]+$/.test(value)) return false;
        return value.length >= 7;
      })
      .slice(0, 500);
  }

  private getReconciliationStatus(issueTypes: string[]): ReconciliationStatus {
    if (issueTypes.includes("NOT_FOUND_INTERNAL_ORDER")) return "NOT_FOUND";

    const blockingIssues = issueTypes.filter(
      (x) => x !== "MATCHED_BY_PARTIAL_DELIVERY",
    );

    if (
      issueTypes.includes("MATCHED_BY_PARTIAL_DELIVERY") &&
      blockingIssues.length === 0
    ) {
      return "MATCHED_BY_PARTIAL_DELIVERY";
    }

    if (issueTypes.length === 0) return "MATCHED";

    return "MISMATCH";
  }

  private sheetToMatrix(sheet: XLSX.WorkSheet, range: XLSX.Range) {
    const matrix: any[][] = [];

    for (let r = range.s.r; r <= range.e.r; r++) {
      const row: any[] = [];

      for (let c = range.s.c; c <= range.e.c; c++) {
        const addr = XLSX.utils.encode_cell({ r, c });
        const cell = sheet[addr];
        row.push(cell ? (cell.v ?? "") : "");
      }

      matrix.push(row);
    }

    return matrix;
  }

  private extractSummarySmart(matrix: any[][], sheet: XLSX.WorkSheet) {
    let totalReconcile = 0;
    let transferFee = 0;
    let netAmount = 0;

    for (const row of matrix.slice(0, 60)) {
      for (let c = 0; c < row.length; c++) {
        const label = normalize(row[c]);

        if (label === "tong doi soat") {
          totalReconcile = this.findNextMoneyValue(row, c);
        }

        if (label === "phi chuyen khoan cod") {
          transferFee = this.findNextMoneyValue(row, c);
        }

        if (label === "thuc nhan") {
          netAmount = this.findNextMoneyValue(row, c);
        }
      }
    }

    if (!totalReconcile) totalReconcile = toMoneyNumber(sheet["B10"]?.v ?? 0);
    if (!transferFee) transferFee = toMoneyNumber(sheet["B12"]?.v ?? 0);
    if (!netAmount) netAmount = toMoneyNumber(sheet["B14"]?.v ?? 0);

    return { totalReconcile, transferFee, netAmount };
  }

  private findNextMoneyValue(row: any[], labelIndex: number) {
    for (let i = labelIndex + 1; i < row.length; i++) {
      const raw = row[i];
      if (raw === null || raw === undefined || raw === "") continue;

      const parsed = toMoneyNumber(raw);

      if (parsed !== 0 || String(raw).trim() === "0") {
        return parsed;
      }
    }

    return 0;
  }

  private findHeaderRowSmart(
    matrix: any[][],
  ): { headerRowIndex: number; headerMap: HeaderMap } | null {
    for (let rowIndex = 1; rowIndex < matrix.length; rowIndex++) {
      const parentRow = matrix[rowIndex - 1] || [];
      const row = matrix[rowIndex] || [];

      const normalizedRow = row.map((cell) => normalize(cell));
      const normalizedParent = parentRow.map((cell) => normalize(cell));

      const findCurrent = (keywords: string[]) =>
        normalizedRow.findIndex((cell) =>
          keywords.some((keyword) => cell.includes(keyword)),
        );

      const findParent = (keywords: string[]) =>
        normalizedParent.findIndex((cell) =>
          keywords.some((keyword) => cell.includes(keyword)),
        );

      const ghnOrderCodeIndex = findCurrent(["ma don ghn"]);
      const customerOrderCodeIndex = findCurrent(["ma don khach hang"]);

      if (ghnOrderCodeIndex < 0 || customerOrderCodeIndex < 0) continue;

      const headerMap: HeaderMap = {
        stt: findCurrent(["stt"]),
        ghnOrderCode: ghnOrderCodeIndex,
        customerOrderCode: customerOrderCodeIndex,
        storeName: findCurrent(["cua hang"]),
        recipientName: findCurrent(["nguoi nhan"]),
        recipientAddress: findCurrent(["dia chi nhan", "dia chi"]),
        createdDate: findCurrent(["ngay tao"]),
        deliveredDate: findCurrent(["ngay giao", "ngay giao/tra"]),
        ghnStatus: findCurrent(["trang thai"]),
        codAmount: findParent(["tien cod"]),
        failedDeliveryAmount: findParent(["giao that bai"]),
        prepaidAmount: findParent(["da thanh toan truoc"]),
        promotionAmount: findParent(["khuyen mai"]),
        shippingFee: findParent(["phi giao hang"]),
        redeliveryFee: findParent(["phi giao lai"]),
        insuranceFee: findParent(["phi khai gia"]),
        returnFee: findParent(["phi hoan hang"]),
        serviceFee: normalizedParent.reduce((last, cell, i) => cell.includes("phi dich vu") ? i : last, -1),
        totalReconcileAmount: findParent(["tong doi soat"]),
      };

      const ok =
        headerMap.ghnOrderCode >= 0 &&
        headerMap.customerOrderCode >= 0 &&
        headerMap.storeName >= 0 &&
        headerMap.ghnStatus >= 0 &&
        headerMap.codAmount >= 0 &&
        headerMap.serviceFee >= 0 &&
        headerMap.totalReconcileAmount >= 0;

      if (ok) return { headerRowIndex: rowIndex, headerMap };
    }

    return null;
  }

  private getFallbackHeader(): {
    headerRowIndex: number;
    headerMap: HeaderMap;
  } {
    return {
      headerRowIndex: 20,
      headerMap: {
        stt: 0,
        ghnOrderCode: 1,
        customerOrderCode: 2,
        storeName: 3,
        recipientName: 4,
        recipientAddress: 5,
        createdDate: 6,
        deliveredDate: 7,
        ghnStatus: 8,
        codAmount: 10,
        failedDeliveryAmount: 11,
        prepaidAmount: 12,
        promotionAmount: 13,
        shippingFee: 14,
        redeliveryFee: 15,
        insuranceFee: 16,
        returnFee: 17,
        serviceFee: 20,
        totalReconcileAmount: 21,
      },
    };
  }

  private parseRow(row: any[], headerMap: HeaderMap, rowNumber: number) {
    const value = (field: string) => {
      const index = headerMap[field];
      if (index === undefined || index < 0) return "";
      return row[index] ?? "";
    };

    const ghnOrderCode = cleanText(value("ghnOrderCode"));

    return {
      rowNumber,
      stt: cleanText(value("stt")),
      ghnOrderCode,
      customerOrderCode: cleanText(value("customerOrderCode")),
      storeName: cleanText(value("storeName")),
      recipientName: cleanText(value("recipientName")),
      recipientAddress: cleanText(value("recipientAddress")),
      createdDate: cleanText(value("createdDate")),
      deliveredDate: cleanText(value("deliveredDate")),
      ghnStatus: cleanText(value("ghnStatus")),
      codAmount: toMoneyNumber(value("codAmount")),
      partnerCodPresent: value("codAmount") !== "" && value("codAmount") !== null && value("codAmount") !== undefined,
      failedDeliveryAmount: toMoneyNumber(value("failedDeliveryAmount")),
      prepaidAmount: toMoneyNumber(value("prepaidAmount")),
      promotionAmount: toMoneyNumber(value("promotionAmount")),
      shippingFee: toMoneyNumber(value("shippingFee")),
      redeliveryFee: toMoneyNumber(value("redeliveryFee")),
      insuranceFee: toMoneyNumber(value("insuranceFee")),
      returnFee: toMoneyNumber(value("returnFee")),
      serviceFee: toMoneyNumber(value("serviceFee")),
      totalReconcileAmount: toMoneyNumber(value("totalReconcileAmount")),
      partialReturnBaseCode: /_PR$/i.test(ghnOrderCode)
        ? ghnOrderCode.replace(/_PR$/i, "")
        : null,
    };
  }

  private detectTransferCode(matrix: any[][]) {
    for (const row of matrix.slice(0, 20)) {
      const joined = row.map((x) => cleanText(x)).join(" ");
      const found = joined.match(/COD_\d+_\d+/i);
      if (found?.[0]) return found[0];
    }

    return null;
  }

  private detectTransferDate(matrix: any[][]) {
    for (const row of matrix.slice(0, 20)) {
      for (let i = 0; i < row.length; i++) {
        const label = normalize(row[i]);
        if (label === "ngay") return cleanText(row[i + 1]);
      }
    }

    return null;
  }
}

function normalize(input: any) {
  return String(input || "")
    .trim()
    .toLowerCase()
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .replace(/[*:：]/g, "")
    .replace(/\r?\n/g, " ")
    .replace(/\s+/g, " ");
}

function cleanText(input: any) {
  return String(input || "").trim();
}

function toMoneyNumber(input: any) {
  if (input === null || input === undefined || input === "") return 0;

  const raw = String(input)
    .replace(/[₫đĐ,\s]/g, "")
    .replace(/\((.*?)\)/g, "-$1")
    .trim();

  const parsed = Number(raw);
  return Number.isFinite(parsed) ? parsed : 0;
}
