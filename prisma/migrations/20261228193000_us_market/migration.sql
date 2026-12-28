CREATE TABLE "UsMarketConfig" (
  "id" TEXT NOT NULL PRIMARY KEY,
  "enabled" BOOLEAN NOT NULL DEFAULT false,
  "branchId" TEXT NOT NULL DEFAULT '',
  "shippingCents" INTEGER NOT NULL DEFAULT 0 CHECK ("shippingCents" >= 0),
  "policyConfirmed" BOOLEAN NOT NULL DEFAULT false,
  "updatedAt" TIMESTAMP(3) NOT NULL
);
CREATE TABLE "UsMarketGrant" (
  "staffId" TEXT NOT NULL PRIMARY KEY,
  "grantedBy" TEXT NOT NULL,
  "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE "UsProductPrice" (
  "productId" TEXT NOT NULL PRIMARY KEY,
  "cents" INTEGER NOT NULL CHECK ("cents" > 0),
  "updatedAt" TIMESTAMP(3) NOT NULL
);
CREATE TABLE "UsOrder" (
  "id" TEXT NOT NULL PRIMARY KEY,
  "tokenHash" TEXT NOT NULL,
  "branchId" TEXT NOT NULL,
  "status" TEXT NOT NULL DEFAULT 'PENDING',
  "items" JSONB NOT NULL,
  "address" JSONB NOT NULL,
  "subtotalCents" INTEGER NOT NULL,
  "shippingCents" INTEGER NOT NULL,
  "totalCents" INTEGER NOT NULL CHECK ("totalCents" > 0 AND "totalCents" = "subtotalCents" + "shippingCents"),
  "merchantId" TEXT NOT NULL,
  "paypalOrderId" TEXT,
  "captureId" TEXT,
  "feeCents" INTEGER,
  "netCents" INTEGER,
  "review" TEXT,
  "carrier" TEXT,
  "tracking" TEXT,
  "paidAt" TIMESTAMP(3),
  "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
  "updatedAt" TIMESTAMP(3) NOT NULL
);
CREATE UNIQUE INDEX "UsOrder_tokenHash_key" ON "UsOrder"("tokenHash");
CREATE UNIQUE INDEX "UsOrder_paypalOrderId_key" ON "UsOrder"("paypalOrderId");
CREATE UNIQUE INDEX "UsOrder_captureId_key" ON "UsOrder"("captureId");
CREATE INDEX "UsOrder_status_createdAt_idx" ON "UsOrder"("status","createdAt");
-- Prevent domestic legacy orders from being created at the designated US inventory branch.
CREATE FUNCTION "us_block_legacy_order_branch"() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW."branchId" IS NOT NULL AND EXISTS (
    SELECT 1 FROM "UsMarketConfig" WHERE "id"='US' AND "branchId"<>'' AND "branchId"=NEW."branchId"
  ) THEN RAISE EXCEPTION 'Dedicated US inventory branch cannot accept legacy orders';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER "us_block_legacy_order_branch" BEFORE INSERT OR UPDATE OF "branchId" ON "Order"
FOR EACH ROW EXECUTE FUNCTION "us_block_legacy_order_branch"();

-- Stock allocated to US is still existing InventoryItem stock. Prevent manual
-- adjustments/transfers from reducing the physically available stock below holds.
CREATE FUNCTION "us_guard_inventory_hold"() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF EXISTS (SELECT 1 FROM "UsMarketConfig" WHERE "id"='US' AND "branchId"<>'' AND "branchId"=OLD."branchId") THEN
    IF TG_OP='DELETE' THEN
      IF OLD."reservedQty">0 THEN RAISE EXCEPTION 'US stock has active payment holds'; END IF;
      RETURN OLD;
    END IF;
    IF NEW."availableQty"<NEW."reservedQty" OR NEW."reservedQty"<0 THEN
      RAISE EXCEPTION 'US stock adjustment conflicts with payment holds';
    END IF;
    IF (NEW."branchId"<>OLD."branchId" OR NEW."variantId"<>OLD."variantId") AND OLD."reservedQty">0 THEN
      RAISE EXCEPTION 'US stock has active payment holds';
    END IF;
  END IF;
  IF TG_OP='DELETE' THEN RETURN OLD; END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER "us_guard_inventory_hold" BEFORE UPDATE OR DELETE ON "InventoryItem"
FOR EACH ROW EXECUTE FUNCTION "us_guard_inventory_hold"();
