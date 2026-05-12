/**
 * Diagnostic helper: verifies DATABASE_URL visibility and PostgreSQL connectivity.
 * Run from api-gateway cwd: npm run debug:db
 */
import dotenv from "dotenv";

import { existsSync, readFileSync } from "node:fs";

import { resolve } from "node:path";

import pg from "pg";



function redactConnectionString(raw: string | undefined): string {

  if (raw === undefined) {

    return "<undefined>";

  }

  try {

    const url = new URL(raw);

    if (url.password) {

      url.password = "****";

    }

    return url.toString();

  } catch {

    return raw.replace(/:([^:@/]+?)@/, ":****@");

  }

}



function databaseUrlFromEnvFile(envPath: string): string | undefined {

  if (!existsSync(envPath)) {

    return undefined;

  }

  const text = readFileSync(envPath, "utf8");

  const match = /^DATABASE_URL\s*=\s*(.+?)(?:\r?\n|$)/m.exec(text);

  if (!match?.[1]) {

    return undefined;

  }

  return match[1].trim().replace(/^["']|["']$/g, "");

}



const cwd = process.cwd();

const envPath = resolve(cwd, ".env");

const envFileDirect = databaseUrlFromEnvFile(envPath);



console.log(JSON.stringify({ cwd, dotenv_path: envPath, dotenv_exists: existsSync(envPath) }, null, 2));

console.log("[process.env DATABASE_URL BEFORE dotenv]", redactConnectionString(process.env.DATABASE_URL));

console.log("[raw DATABASE_URL from .env file (parsed)]", redactConnectionString(envFileDirect));



dotenv.config({ path: envPath, override: true });



console.log("[process.env DATABASE_URL AFTER dotenv override]", redactConnectionString(process.env.DATABASE_URL));



const databaseUrl = process.env.DATABASE_URL;

if (!databaseUrl?.trim()) {

  console.error("No DATABASE_URL in process.env after loading .env — check cwd and api-gateway/.env");

  process.exit(1);

}



const client = new pg.Client({

  connectionString: databaseUrl,

  connectionTimeoutMillis: 8000,

});



try {

  await client.connect();

  const res = await client.query("SELECT 1 AS ok");

  console.log("[pg.Client] Connected; query:", res.rows);

} catch (err) {

  console.error("[pg.Client] Connection failed:", err);

  process.exit(1);

} finally {

  await client.end();

}


