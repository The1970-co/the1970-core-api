BEGIN;
CREATE TABLE "InternalRoom" (
 id TEXT PRIMARY KEY, key TEXT NOT NULL, kind TEXT NOT NULL, title TEXT NOT NULL,
 "branchId" TEXT REFERENCES "Branch"(id) ON DELETE RESTRICT ON UPDATE CASCADE,
 "departmentId" TEXT, members TEXT[] DEFAULT ARRAY[]::TEXT[], revision INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX "InternalRoom_key_key" ON "InternalRoom"(key);
CREATE UNIQUE INDEX "InternalRoom_branchId_kind_key" ON "InternalRoom"("branchId",kind);
CREATE TABLE "InternalPost" (
 id SERIAL PRIMARY KEY, "roomId" TEXT NOT NULL REFERENCES "InternalRoom"(id) ON DELETE CASCADE ON UPDATE CASCADE,
 author TEXT NOT NULL, name TEXT NOT NULL, nonce TEXT NOT NULL, body TEXT NOT NULL, reply INTEGER,
 pinned BOOLEAN NOT NULL DEFAULT false, "fileKey" TEXT, filename TEXT, card JSONB, assignee TEXT, due TIMESTAMP(3),
 done BOOLEAN NOT NULL DEFAULT false, created TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX "InternalPost_roomId_author_nonce_key" ON "InternalPost"("roomId",author,nonce);
CREATE INDEX "InternalPost_roomId_id_idx" ON "InternalPost"("roomId",id);
CREATE TABLE "InternalRead" (
 "roomId" TEXT NOT NULL REFERENCES "InternalRoom"(id) ON DELETE CASCADE ON UPDATE CASCADE,
 "staffId" TEXT NOT NULL, last INTEGER NOT NULL, PRIMARY KEY ("roomId","staffId")
);
COMMIT;
