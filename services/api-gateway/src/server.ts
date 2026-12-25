
import dotenv from "dotenv";
import { resolve } from "node:path";

dotenv.config({
  path: resolve(process.cwd(), "../../.env"),
});

const start = async () => {
  const { buildApp } = await import("./app.js");
  const { checkDatabaseConnection, pool } = await import(
    "./config/database.js"
  );

  const app = await buildApp();

  try {
    const isDatabaseConnected = await checkDatabaseConnection();

    if (!isDatabaseConnected) {
      throw new Error("Cannot start AETHER API without PostgreSQL");
    }

    const port = Number(process.env.PORT ?? 3000);
    const host = process.env.HOST ?? "127.0.0.1";

    await app.listen({ port, host });
  } catch (error) {
    app.log.error(error);
    await app.close();
    await pool.end();
    process.exit(1);
  }
};

start();
