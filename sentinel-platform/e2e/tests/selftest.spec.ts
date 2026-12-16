import { test, expect } from "@playwright/test";
import { once } from "node:events";
import { createServer } from "node:http";
import { asUser } from "../fixtures/user";

test("identity is sent on API requests only and preserves other headers", async ({ page }) => {
  const server = createServer((request, response) => {
    if (request.url === "/") {
      response.writeHead(200, { "content-type": "text/html" });
      response.end("<!doctype html><title>Header test</title>");
      return;
    }
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify(request.headers));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const address = server.address();
    if (!address || typeof address === "string") {
      throw new Error("Header test server has no TCP address");
    }
    await asUser(page, "triage-test");
    await page.goto(`http://127.0.0.1:${address.port}/`);
    const headers = await page.evaluate(async () => {
      const options = { headers: { "x-existing": "preserved" } };
      const api = await fetch("/api/echo", options);
      const other = await fetch("/echo", options);
      return { api: await api.json(), other: await other.json() };
    });
    expect(headers.api["x-user"]).toBe("triage-test");
    expect(headers.api["x-existing"]).toBe("preserved");
    expect(headers.other["x-user"]).toBeUndefined();
    expect(headers.other["x-existing"]).toBe("preserved");
  } finally {
    await new Promise<void>((resolve, reject) => {
      server.close((error) => error ? reject(error) : resolve());
    });
  }
});
