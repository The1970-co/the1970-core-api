-- AlterEnum
ALTER TYPE "WebsitePublishStatus" ADD VALUE 'SCHEDULED';

-- AlterTable
ALTER TABLE "WebsiteProduct" ADD COLUMN     "scheduledAt" TIMESTAMP(3);

-- CreateIndex
CREATE INDEX "WebsiteProduct_status_scheduledAt_idx" ON "WebsiteProduct"("status", "scheduledAt");
