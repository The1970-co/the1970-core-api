-- CreateTable
CREATE TABLE "InspirationPhoto" (
    "id" TEXT NOT NULL,
    "postId" TEXT NOT NULL,
    "imageUrl" TEXT NOT NULL,
    "permalink" TEXT NOT NULL,
    "caption" TEXT NOT NULL,
    "postedAt" TIMESTAMP(3) NOT NULL,
    "visible" BOOLEAN NOT NULL DEFAULT false,
    "status" TEXT NOT NULL DEFAULT 'PENDING',
    "candidates" JSONB NOT NULL DEFAULT '[]',
    "approvedIds" TEXT[] DEFAULT ARRAY[]::TEXT[],
    "fingerprint" TEXT,
    "updatedAt" TIMESTAMP(3) NOT NULL,

    CONSTRAINT "InspirationPhoto_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "InspirationIndex" (
    "id" TEXT NOT NULL,
    "listingId" TEXT NOT NULL,
    "imageUrl" TEXT NOT NULL,
    "fingerprint" TEXT NOT NULL,
    "vector" JSONB,

    CONSTRAINT "InspirationIndex_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "InspirationSyncState" (
    "id" TEXT NOT NULL,
    "cursor" TEXT,
    "completed" BOOLEAN NOT NULL DEFAULT false,
    "lastSync" TIMESTAMP(3),

    CONSTRAINT "InspirationSyncState_pkey" PRIMARY KEY ("id")
);

-- CreateIndex
CREATE INDEX "InspirationPhoto_visible_postedAt_id_idx" ON "InspirationPhoto"("visible", "postedAt", "id");

-- CreateIndex
CREATE INDEX "InspirationPhoto_status_idx" ON "InspirationPhoto"("status");

-- CreateIndex
CREATE INDEX "InspirationPhoto_postId_idx" ON "InspirationPhoto"("postId");

-- CreateIndex
CREATE INDEX "InspirationIndex_listingId_idx" ON "InspirationIndex"("listingId");
