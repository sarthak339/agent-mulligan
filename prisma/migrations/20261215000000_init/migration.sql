-- CreateSchema
CREATE SCHEMA IF NOT EXISTS "public";

-- CreateEnum
CREATE TYPE "DeadLetterKind" AS ENUM ('stuck_undo', 'in_doubt', 'blocked_by_pivot');

-- CreateEnum
CREATE TYPE "DeadLetterStatus" AS ENUM ('open', 'resolved');

-- CreateEnum
CREATE TYPE "ApprovalStatus" AS ENUM ('pending', 'approved', 'denied', 'expired');

-- CreateTable
CREATE TABLE "saga_journal" (
    "id" BIGSERIAL NOT NULL,
    "saga_id" TEXT NOT NULL,
    "ts" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "event" TEXT NOT NULL,
    "step" INTEGER,
    "tool" TEXT,
    "args" JSONB,
    "result" JSONB,
    "idempotency_key" TEXT,
    "reversibility" TEXT,
    "data" JSONB,

    CONSTRAINT "saga_journal_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "saga_checkpoint" (
    "saga_id" TEXT NOT NULL,
    "step" INTEGER NOT NULL,
    "memory" JSONB NOT NULL,
    "digest" TEXT NOT NULL,
    "store_refs" JSONB NOT NULL DEFAULT '{}',
    "journal_id" BIGINT,
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "saga_checkpoint_pkey" PRIMARY KEY ("saga_id","step")
);

-- CreateTable
CREATE TABLE "agent_lesson" (
    "id" TEXT NOT NULL,
    "agent_id" TEXT NOT NULL,
    "saga_id" TEXT,
    "lesson" TEXT NOT NULL,
    "data" JSONB,
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "agent_lesson_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "dead_letter" (
    "id" TEXT NOT NULL,
    "saga_id" TEXT NOT NULL,
    "step" INTEGER,
    "tool" TEXT NOT NULL,
    "kind" "DeadLetterKind" NOT NULL,
    "error" TEXT NOT NULL,
    "owner" TEXT,
    "idempotency_key" TEXT,
    "args" JSONB,
    "result" JSONB,
    "status" "DeadLetterStatus" NOT NULL DEFAULT 'open',
    "resolution" TEXT,
    "resolved_by" TEXT,
    "resolved_at" TIMESTAMPTZ(3),
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "dead_letter_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "approval_request" (
    "id" TEXT NOT NULL,
    "saga_id" TEXT,
    "tool" TEXT NOT NULL,
    "args" JSONB NOT NULL,
    "reason" TEXT NOT NULL,
    "policy" TEXT,
    "status" "ApprovalStatus" NOT NULL DEFAULT 'pending',
    "decided_by" TEXT,
    "note" TEXT,
    "expires_at" TIMESTAMPTZ(3) NOT NULL,
    "decided_at" TIMESTAMPTZ(3),
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "approval_request_pkey" PRIMARY KEY ("id")
);

-- CreateIndex
CREATE INDEX "saga_journal_saga_id_id_idx" ON "saga_journal"("saga_id", "id");

-- CreateIndex
CREATE INDEX "saga_journal_idempotency_key_idx" ON "saga_journal"("idempotency_key");

-- CreateIndex
CREATE UNIQUE INDEX "saga_checkpoint_journal_id_key" ON "saga_checkpoint"("journal_id");

-- CreateIndex
CREATE INDEX "agent_lesson_agent_id_created_at_idx" ON "agent_lesson"("agent_id", "created_at");

-- CreateIndex
CREATE INDEX "dead_letter_status_created_at_idx" ON "dead_letter"("status", "created_at");

-- CreateIndex
CREATE INDEX "dead_letter_saga_id_idx" ON "dead_letter"("saga_id");

-- CreateIndex
CREATE INDEX "approval_request_status_created_at_idx" ON "approval_request"("status", "created_at");

-- AddForeignKey
ALTER TABLE "saga_checkpoint" ADD CONSTRAINT "saga_checkpoint_journal_id_fkey" FOREIGN KEY ("journal_id") REFERENCES "saga_journal"("id") ON DELETE RESTRICT ON UPDATE CASCADE;


-- ---------------------------------------------------------------------------
-- Hand-written: what the Prisma schema cannot express.
-- ---------------------------------------------------------------------------

-- Fast lookup of open sagas (saga_start without saga_end).
CREATE INDEX "saga_journal_open_sagas_idx" ON "saga_journal" ("saga_id")
  WHERE "event" IN ('saga_start', 'saga_end');

-- The journal is append-only: records are never edited or deleted, for any role.
CREATE OR REPLACE FUNCTION mulligan_journal_append_only() RETURNS trigger AS $$
BEGIN
  RAISE EXCEPTION 'saga_journal is append-only (% refused)', TG_OP;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER "saga_journal_no_update_delete"
  BEFORE UPDATE OR DELETE ON "saga_journal"
  FOR EACH ROW EXECUTE FUNCTION mulligan_journal_append_only();

CREATE TRIGGER "saga_journal_no_truncate"
  BEFORE TRUNCATE ON "saga_journal"
  FOR EACH STATEMENT EXECUTE FUNCTION mulligan_journal_append_only();

-- Checkpoints are written once too.
CREATE TRIGGER "saga_checkpoint_no_update_delete"
  BEFORE UPDATE OR DELETE ON "saga_checkpoint"
  FOR EACH ROW EXECUTE FUNCTION mulligan_journal_append_only();

-- Also remove the privileges from the application role (replace app_role with yours):
-- REVOKE UPDATE, DELETE, TRUNCATE ON "saga_journal", "saga_checkpoint" FROM app_role;
