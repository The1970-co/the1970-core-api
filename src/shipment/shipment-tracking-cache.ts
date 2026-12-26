import { createHash } from "node:crypto";
import type { Prisma } from "@prisma/client";

type TrackingCacheInput = {
  shipmentId: string;
  carrier: string;
  trackingCode: string;
  payloadJson: any;
  normalizedJson: any;
  fetchedAt: Date;
  expiresAt: Date;
};

type TrackingCacheClient = Pick<
  Prisma.TransactionClient,
  "$executeRaw" | "shipmentTrackingCache"
>;

// Preserve JSON semantics: object key order is not significant in PostgreSQL
// JSONB, but array order, values, missing fields and nulls are significant.
// Dates are serialized by JSON.stringify via toJSON. Nonrepresentable values
// fall back to the original Prisma create path rather than being normalized away.
function canonicalJson(value: unknown): string | undefined {
  return JSON.stringify(value, (_key, nested) => {
    if (typeof nested === "number" && !Number.isFinite(nested)) {
      throw new TypeError("Non-finite JSON number");
    }
    if (nested !== null && typeof nested === "object" && !Array.isArray(nested)) {
      return Object.fromEntries(
        Object.keys(nested).sort().map((key) => [key, nested[key]]),
      );
    }
    return nested;
  });
}

/**
 * Cache only. Never changes Shipment, Order or ShipmentTimelineEvent.
 *
 * V1 is deliberately conservative: insert a new, namespaced row for each
 * distinct (shipment, carrier, tracking code, raw JSON, normalized JSON).
 * Repeated identical content updates only the freshness of that V1 row.
 * Historical CUID rows and all distinct payloads remain untouched.
 */
export async function saveShipmentTrackingCache(
  tx: TrackingCacheClient,
  data: TrackingCacheInput,
): Promise<void> {
  const carrier = String(data.carrier || "").toUpperCase();
  if (
    process.env.SHIPMENT_TRACKING_CACHE_DEDUPE_ENABLED === "false" ||
    (!carrier.includes("GHN") && !carrier.includes("AHAMOVE")) ||
    !data.shipmentId ||
    !data.trackingCode ||
    data.payloadJson == null ||
    data.normalizedJson == null
  ) {
    await tx.shipmentTrackingCache.create({ data });
    return;
  }

  let payload: string | undefined;
  let normalized: string | undefined;
  try {
    payload = canonicalJson(data.payloadJson);
    normalized = canonicalJson(data.normalizedJson);
  } catch {
    // Preserve legacy behavior for data outside ordinary JSON. Do not suppress
    // database errors or attempt a second write in an aborted transaction.
    await tx.shipmentTrackingCache.create({ data });
    return;
  }
  if (payload === undefined || normalized === undefined) {
    await tx.shipmentTrackingCache.create({ data });
    return;
  }

  const id = "stc-v1-" + createHash("sha256").update(JSON.stringify([
    data.shipmentId,
    data.carrier,
    data.trackingCode,
    payload,
    normalized,
  ])).digest("hex");

  // Uses the existing TEXT primary key and JSONB columns, no schema migration.
  // Parameterized values only. One atomic statement, including on concurrent
  // calls. Preserve payload/normalized JSON and never update legacy CUID rows.
  // UTC ISO strings cast to the existing TIMESTAMP(3) (without time zone).
  // A slower, older fetch must not move the cache's freshness backwards.
  await tx.$executeRaw`
    INSERT INTO "ShipmentTrackingCache" (
      "id", "shipmentId", "carrier", "trackingCode",
      "payloadJson", "normalizedJson", "fetchedAt", "expiresAt"
    ) VALUES (
      ${id}, ${data.shipmentId}, ${data.carrier}, ${data.trackingCode},
      CAST(${payload} AS jsonb), CAST(${normalized} AS jsonb),
      CAST(${data.fetchedAt.toISOString()} AS timestamp(3)),
      CAST(${data.expiresAt.toISOString()} AS timestamp(3))
    )
    ON CONFLICT ("id") DO UPDATE SET
      "fetchedAt" = EXCLUDED."fetchedAt",
      "expiresAt" = EXCLUDED."expiresAt"
    WHERE "ShipmentTrackingCache"."fetchedAt" < EXCLUDED."fetchedAt"
  `;
}
