import { existsSync } from "node:fs";
import { defineConfig } from "prisma/config";

// Prisma 7 no longer reads .env itself; load it if present (Node >= 20.12).
if (existsSync(".env") && typeof process.loadEnvFile === "function") process.loadEnvFile(".env");

export default defineConfig({
  schema: "prisma/schema.prisma",
  migrations: { path: "prisma/migrations" },
  // Only `prisma migrate` / `db` commands need it; `prisma generate` works without a database.
  datasource: { url: process.env.DATABASE_URL ?? "" },
});
