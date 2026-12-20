-- Additive: keep original library, playlists, schedules, legacy pairings and all business data.
CREATE TABLE "MusicDevice" (
  "id" TEXT NOT NULL,
  "secretHash" TEXT NOT NULL,
  "branchId" TEXT NOT NULL,
  "staffId" TEXT NOT NULL,
  "staffName" TEXT NOT NULL,
  "staffCode" TEXT NOT NULL,
  "staffRole" TEXT NOT NULL,
  "sessionId" TEXT NOT NULL,
  "browser" TEXT NOT NULL,
  "platform" TEXT NOT NULL,
  "label" TEXT NOT NULL,
  "lastSeenAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
  "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
  "updatedAt" TIMESTAMP(3) NOT NULL,
  CONSTRAINT "MusicDevice_pkey" PRIMARY KEY ("id"),
  CONSTRAINT "MusicDevice_branchId_fkey" FOREIGN KEY ("branchId") REFERENCES "Branch"("id") ON DELETE CASCADE ON UPDATE CASCADE
);
CREATE UNIQUE INDEX "MusicDevice_secretHash_key" ON "MusicDevice"("secretHash");
CREATE INDEX "MusicDevice_branchId_lastSeenAt_idx" ON "MusicDevice"("branchId", "lastSeenAt");
CREATE INDEX "MusicDevice_sessionId_idx" ON "MusicDevice"("sessionId");
ALTER TABLE "MusicStore" ADD COLUMN "selectedDeviceId" TEXT;
CREATE UNIQUE INDEX "MusicStore_selectedDeviceId_key" ON "MusicStore"("selectedDeviceId");
ALTER TABLE "MusicStore" ADD CONSTRAINT "MusicStore_selectedDeviceId_fkey"
  FOREIGN KEY ("selectedDeviceId") REFERENCES "MusicDevice"("id") ON DELETE SET NULL ON UPDATE CASCADE;
