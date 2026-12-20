-- Additive: only new music tables, no existing table data changes.
CREATE TABLE "MusicTrack" (
  "id" TEXT NOT NULL, "title" TEXT NOT NULL, "artist" TEXT NOT NULL DEFAULT '', "genre" TEXT NOT NULL DEFAULT '',
  "source" TEXT NOT NULL DEFAULT 'OWN', "license" TEXT NOT NULL, "sourceUrl" TEXT,
  "objectKey" TEXT NOT NULL, "contentType" TEXT NOT NULL, "sizeBytes" INTEGER NOT NULL,
  "duration" DOUBLE PRECISION NOT NULL DEFAULT 0, "sha256" TEXT, "status" TEXT NOT NULL DEFAULT 'PENDING',
  "favorite" BOOLEAN NOT NULL DEFAULT false, "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP, "updatedAt" TIMESTAMP(3) NOT NULL,
  CONSTRAINT "MusicTrack_pkey" PRIMARY KEY ("id")
);
CREATE UNIQUE INDEX "MusicTrack_objectKey_key" ON "MusicTrack"("objectKey");
CREATE UNIQUE INDEX "MusicTrack_sha256_key" ON "MusicTrack"("sha256");
CREATE INDEX "MusicTrack_status_source_idx" ON "MusicTrack"("status","source");
CREATE TABLE "MusicPlaylist" (
  "id" TEXT NOT NULL, "name" TEXT NOT NULL, "description" TEXT NOT NULL DEFAULT '', "shuffle" BOOLEAN NOT NULL DEFAULT false,
  "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP, "updatedAt" TIMESTAMP(3) NOT NULL,
  CONSTRAINT "MusicPlaylist_pkey" PRIMARY KEY ("id")
);
CREATE UNIQUE INDEX "MusicPlaylist_name_key" ON "MusicPlaylist"("name");
CREATE TABLE "MusicPlaylistItem" (
  "id" TEXT NOT NULL, "playlistId" TEXT NOT NULL, "trackId" TEXT NOT NULL, "position" INTEGER NOT NULL,
  CONSTRAINT "MusicPlaylistItem_pkey" PRIMARY KEY ("id"),
  CONSTRAINT "MusicPlaylistItem_playlistId_fkey" FOREIGN KEY ("playlistId") REFERENCES "MusicPlaylist"("id") ON DELETE CASCADE ON UPDATE CASCADE,
  CONSTRAINT "MusicPlaylistItem_trackId_fkey" FOREIGN KEY ("trackId") REFERENCES "MusicTrack"("id") ON DELETE RESTRICT ON UPDATE CASCADE
);
CREATE UNIQUE INDEX "MusicPlaylistItem_playlistId_trackId_key" ON "MusicPlaylistItem"("playlistId","trackId");
CREATE INDEX "MusicPlaylistItem_playlistId_position_idx" ON "MusicPlaylistItem"("playlistId","position");
CREATE TABLE "MusicStore" (
  "branchId" TEXT NOT NULL, "enabled" BOOLEAN NOT NULL DEFAULT false, "deviceHash" TEXT, "deviceName" TEXT,
  "leaseId" TEXT, "leaseUntil" TIMESTAMP(3), "heartbeatAt" TIMESTAMP(3), "mode" TEXT NOT NULL DEFAULT 'MANUAL',
  "manualPlaylistId" TEXT, "manualPlaying" BOOLEAN NOT NULL DEFAULT true, "schedule" JSONB NOT NULL DEFAULT '[]',
  "effectivePlaylistId" TEXT, "desiredPlaying" BOOLEAN NOT NULL DEFAULT false, "pauseUntil" TIMESTAMP(3),
  "volume" INTEGER NOT NULL DEFAULT 55, "cursor" INTEGER NOT NULL DEFAULT 0, "revision" INTEGER NOT NULL DEFAULT 0,
  "actualRevision" INTEGER NOT NULL DEFAULT -1, "actualStatus" TEXT NOT NULL DEFAULT 'OFFLINE', "actualTrackId" TEXT,
  "actualPosition" DOUBLE PRECISION NOT NULL DEFAULT 0, "lastError" TEXT, "updatedAt" TIMESTAMP(3) NOT NULL,
  CONSTRAINT "MusicStore_pkey" PRIMARY KEY ("branchId"),
  CONSTRAINT "MusicStore_branchId_fkey" FOREIGN KEY ("branchId") REFERENCES "Branch"("id") ON DELETE CASCADE ON UPDATE CASCADE
);
CREATE INDEX "MusicStore_enabled_idx" ON "MusicStore"("enabled");
