-- AlterEnum
ALTER TYPE "InventoryMovementType" ADD VALUE 'STORAGE_LOCATION';

-- AlterTable
ALTER TABLE "InventoryMovement" ADD COLUMN     "storageTagChange" JSONB;

-- CreateTable
CREATE TABLE "ProductStorageTags" (
    "productId" TEXT NOT NULL,
    "branchId" TEXT NOT NULL,
    "tags" TEXT[],

    CONSTRAINT "ProductStorageTags_pkey" PRIMARY KEY ("productId","branchId")
);

-- CreateIndex
CREATE INDEX "ProductStorageTags_branchId_idx" ON "ProductStorageTags"("branchId");

-- AddForeignKey
ALTER TABLE "ProductStorageTags" ADD CONSTRAINT "ProductStorageTags_productId_fkey" FOREIGN KEY ("productId") REFERENCES "Product"("id") ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "ProductStorageTags" ADD CONSTRAINT "ProductStorageTags_branchId_fkey" FOREIGN KEY ("branchId") REFERENCES "Branch"("id") ON DELETE CASCADE ON UPDATE CASCADE;
