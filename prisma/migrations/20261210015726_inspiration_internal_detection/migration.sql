-- AlterTable
ALTER TABLE "InspirationPhoto" ADD COLUMN     "internalAnalyzedAt" TIMESTAMP(3),
ADD COLUMN     "internalCandidates" JSONB NOT NULL DEFAULT '[]';
