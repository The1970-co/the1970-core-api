CREATE TABLE "WorkSchedulePerson" (
 "id" TEXT PRIMARY KEY, "name" TEXT NOT NULL, "code" TEXT NOT NULL UNIQUE,
 "mainBranchId" TEXT, "accountId" TEXT UNIQUE, "fingerprintCode" TEXT UNIQUE,
 "isActive" BOOLEAN NOT NULL DEFAULT true, "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
 "updatedAt" TIMESTAMP(3) NOT NULL
);
CREATE INDEX "WorkSchedulePerson_mainBranchId_isActive_idx" ON "WorkSchedulePerson"("mainBranchId","isActive");
CREATE TABLE "WorkScheduleRequest" (
 "id" TEXT PRIMARY KEY, "weekStart" TEXT NOT NULL, "personId" TEXT NOT NULL,
 "requesterId" TEXT NOT NULL, "baseRevision" INTEGER NOT NULL, "proposal" JSONB NOT NULL,
 "branchIds" TEXT[] NOT NULL, "reason" TEXT NOT NULL, "status" TEXT NOT NULL DEFAULT 'PENDING',
 "decisionBy" TEXT, "decisionAt" TIMESTAMP(3), "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX "WorkScheduleRequest_status_weekStart_idx" ON "WorkScheduleRequest"("status","weekStart");
CREATE INDEX "WorkScheduleRequest_requesterId_createdAt_idx" ON "WorkScheduleRequest"("requesterId","createdAt");
CREATE TABLE "WorkScheduleAttendance" (
 "id" TEXT PRIMARY KEY, "weekStart" TEXT NOT NULL, "personId" TEXT NOT NULL, "minutes" INTEGER NOT NULL,
 "updatedBy" TEXT NOT NULL, "updatedAt" TIMESTAMP(3) NOT NULL,
 CONSTRAINT "WorkScheduleAttendance_weekStart_personId_key" UNIQUE ("weekStart","personId"),
 CONSTRAINT "WorkScheduleAttendance_minutes_check" CHECK ("minutes" >= 0 AND "minutes" <= 10080)
);
-- Existing V1 staff IDs are retained as person IDs. No V1 schedule rows are deleted.
INSERT INTO "WorkSchedulePerson" ("id","name","code","mainBranchId","accountId","isActive","updatedAt")
SELECT s."id", s."name", s."code", s."branchId", s."id", s."isActive", CURRENT_TIMESTAMP
FROM "StaffUser" s
WHERE EXISTS (
 SELECT 1 FROM "WorkScheduleWeek" w
 CROSS JOIN LATERAL jsonb_array_elements(COALESCE(w."draft"->'assignments','[]'::jsonb) || COALESCE(w."published"->'assignments','[]'::jsonb)) a
 WHERE a->>'staffId' = s."id"
);
CREATE UNIQUE INDEX "WorkScheduleRequest_one_pending" ON "WorkScheduleRequest"("weekStart","requesterId") WHERE "status" = 'PENDING';
