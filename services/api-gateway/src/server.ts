import { loadEnv } from "./config/env.js";
import { buildApp } from "./app.js";

const env = loadEnv();
const app = await buildApp(env);

let shuttingDown = false;

async function gracefulShutdown(signal: string): Promise<void> {
  app.log.info({ evt: "shutdown.signal", signal }, "graceful shutdown");
  try {
    await app.close();
    process.exit(0);
  } catch (err) {
    app.log.error({ err }, "shutdown error");
    process.exit(1);
  }
}

for (const sig of ["SIGINT", "SIGTERM"] as const) {
  process.once(sig, () => {
    if (shuttingDown) {
      return;
    }
    shuttingDown = true;
    void gracefulShutdown(sig);
  });
}

try {
  await app.listen({ port: env.PORT, host: env.HOST });
  app.log.info(`Listening on http://${env.HOST}:${env.PORT}`);
} catch (err) {
  app.log.error(err);
  process.exit(1);
}
