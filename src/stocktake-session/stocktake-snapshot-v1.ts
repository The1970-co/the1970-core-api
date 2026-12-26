import type { Prisma, StocktakeResultItem } from "@prisma/client";
import type { PrismaService } from "../prisma/prisma.service";

type SessionState = {
  id: string;
  branchId: string;
  status: string;
  snapshotPurgedAt?: Date | null;
};

type SnapshotReader = Pick<Prisma.TransactionClient, "stocktakeSnapshot">;

export function isSnapshotClosed(session: Pick<SessionState, "status" | "snapshotPurgedAt">) {
  return Boolean(session.snapshotPurgedAt) ||
    ["FINISHED", "APPLIED", "CANCELLED"].includes(String(session.status || "").trim().toUpperCase());
}

export async function hasStocktakeSnapshot(db: SnapshotReader, sessionId: string, branchId: string) {
  return Boolean(await db.stocktakeSnapshot.findFirst({
    where: { sessionId, branchId },
    select: { id: true },
  }));
}

export type SnapshotOutcome = "existing" | "created" | "empty" | "closed" | "missing";

/**
 * Existing snapshots are immutable. Only the slow path takes a session row
 * lock, so scans of initialized sessions do not serialize on this lock.
 * All callers use this same database-level guard, even across Core replicas.
 */
export async function ensureStocktakeSnapshotV1(
  db: PrismaService,
  session: SessionState,
): Promise<SnapshotOutcome> {
  if (isSnapshotClosed(session)) return "closed";
  if (!session.branchId) throw new Error("Phiên kiểm chưa có chi nhánh, không thể tạo snapshot kiểm kho.");

  if (await hasStocktakeSnapshot(db, session.id, session.branchId)) return "existing";

  return db.$transaction<SnapshotOutcome>(async (tx) => {
    const rows = await tx.$queryRaw<SessionState[]>`
      SELECT "id", "branchId", "status", "snapshotPurgedAt"
      FROM "StocktakeSession"
      WHERE "id" = ${session.id}
      FOR UPDATE
    `;
    const current = rows[0];
    if (!current || current.branchId !== session.branchId) return "missing";
    if (isSnapshotClosed(current)) return "closed";

    // A competing request may have initialized the snapshot while we waited.
    if (await hasStocktakeSnapshot(tx, current.id, current.branchId)) return "existing";

    const inventoryItems = await tx.inventoryItem.findMany({
      where: { branchId: current.branchId },
      select: { variantId: true, branchId: true, availableQty: true },
    });
    if (!inventoryItems.length) return "empty";

    await tx.stocktakeSnapshot.createMany({
      data: inventoryItems.map((item) => ({
        sessionId: current.id,
        branchId: item.branchId,
        variantId: item.variantId,
        snapshotQty: Number(item.availableQty || 0),
      })),
      skipDuplicates: true,
    });
    return "created";
  }, { isolationLevel: "ReadCommitted", maxWait: 10000, timeout: 30000 });
}

/**
 * Stored results are the historical source of truth, not current inventory.
 * Reconstruct the summary contract using values recorded at apply time.
 * The original movement total is not stored separately; derive it from
 * afterApplyQty - countedQty when available (unknown SKU: no movement).
 */
export function summaryFromStoredStocktakeResultV1(items: StocktakeResultItem[]) {
  return items.map((item) => {
    const snapshotQty = Number(item.snapshotQty || 0);
    const counted = Number(item.countedQty || 0);
    const diff = Number(item.diffQty ?? counted - snapshotQty);
    const finalQty = item.variantId
      ? Number(item.afterApplyQty ?? (item.beforeApplyQty == null ? counted : item.beforeApplyQty + diff))
      : counted;
    const eventCount = Number(item.eventCount || 0);
    return {
      variantId: item.variantId,
      workerId: item.workerId,
      sku: item.sku,
      counted,
      countedQty: counted,
      status: item.status,
      events: eventCount,
      eventCount,
      zone: item.zone,
      areaId: item.areaId,
      rackId: item.rackId,
      rackCode: item.rackCode,
      locationCode: item.locationCode,
      lastScannedAt: item.lastScannedAt,
      snapshotQty,
      system: snapshotQty,
      diff,
      movementDuringStocktake: finalQty - counted,
      finalQty,
    };
  });
}
