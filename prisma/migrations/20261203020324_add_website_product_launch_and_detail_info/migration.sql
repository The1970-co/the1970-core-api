-- AlterTable
ALTER TABLE "WebsiteProduct" ADD COLUMN     "detailInfo" JSONB NOT NULL DEFAULT '{}',
ADD COLUMN     "launchAt" TIMESTAMP(3);
