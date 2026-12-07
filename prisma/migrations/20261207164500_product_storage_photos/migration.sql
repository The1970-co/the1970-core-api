BEGIN;

CREATE TABLE "ProductStoragePhoto" (
    "productId" TEXT NOT NULL,
    "branchId" TEXT NOT NULL,
    "id" TEXT NOT NULL,
    "position" INTEGER NOT NULL,
    "photo" BYTEA NOT NULL,
    CONSTRAINT "ProductStoragePhoto_pkey" PRIMARY KEY ("productId", "branchId", "id"),
    CONSTRAINT "ProductStoragePhoto_productId_branchId_fkey" FOREIGN KEY ("productId", "branchId")
        REFERENCES "ProductStorageTags"("productId", "branchId") ON DELETE CASCADE ON UPDATE CASCADE
);

INSERT INTO "ProductStoragePhoto" ("productId", "branchId", "id", "position", "photo")
SELECT "productId", "branchId", COALESCE("photoVersion", md5("photo")), 0, "photo"
FROM "ProductStorageTags"
WHERE "photo" IS NOT NULL;

ALTER TABLE "ProductStorageTags" DROP COLUMN "photo", DROP COLUMN "photoVersion";

COMMIT;
