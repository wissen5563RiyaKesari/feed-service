import type { Page } from "@playwright/test";

export async function asUser(page: Page, uid: string): Promise<void> {
  if (!uid.trim()) {
    throw new Error("User identity must not be empty");
  }
  await page.route("**/api/**", async (route) => {
    await route.fallback({
      headers: { ...route.request().headers(), "x-user": uid },
    });
  });
}

export function configuredUser(name: "TRIAGE_USER" | "NON_TRIAGE_USER"): string {
  const uid = process.env[name]?.trim();
  if (!uid) {
    throw new Error(`${name} must be set for the console test`);
  }
  return uid;
}
