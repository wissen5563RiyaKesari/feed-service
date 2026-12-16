import { test, expect, type Page } from "@playwright/test";
import { asUser, configuredUser } from "../fixtures/user";

const editEvent = "LO-G1222-20261102";
const discardEvent = "TF-99999999";

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

async function openCase(page: Page, eventKey: string): Promise<void> {
  await page.goto("/");
  await page.getByLabel(/search/i).fill(eventKey);
  await page.getByRole("link", { name: eventKey }).click();
}

test.describe("AT-10 Hospital console", () => {
  test.beforeAll(async ({ request, baseURL }) => {
    if (!baseURL) {
      throw new Error("Console base URL is not configured");
    }
    let response;
    try {
      response = await request.get(baseURL, { timeout: 5000 });
    } catch (error) {
      if (error instanceof Error && /ECONNREFUSED|ENOTFOUND|EHOSTUNREACH|ENETUNREACH/.test(error.message)) {
        const reason = `Console unreachable at ${baseURL}; AT-10 requires sentinel-console`;
        console.warn(reason);
        test.skip(true, reason);
      }
      throw error;
    }
    expect(response.ok(), `Console returned HTTP ${response.status()} at ${baseURL}`).toBeTruthy();
  });

  test("refuses a non-TRIAGE user and records review, edit, replay and discard", async ({ browser, page, baseURL }) => {
    const triage = configuredUser("TRIAGE_USER");
    const nonTriage = configuredUser("NON_TRIAGE_USER");
    if (triage === nonTriage) {
      throw new Error("TRIAGE_USER and NON_TRIAGE_USER must be different");
    }

    const nonTriageContext = await browser.newContext({ baseURL, serviceWorkers: "block" });
    try {
      const outsider = await nonTriageContext.newPage();
      await asUser(outsider, nonTriage);
      await openCase(outsider, editEvent);
      await outsider.getByRole("button", { name: /start review/i }).click();
      await expect(outsider.getByRole("alert")).toContainText(/forbidden|not authori[sz]ed|permission denied/i);
      await expect(outsider.getByText("NEW", { exact: true })).toBeVisible();
    } finally {
      await nonTriageContext.close();
    }

    await asUser(page, triage);
    await openCase(page, editEvent);
    await page.getByRole("button", { name: /start review/i }).click();
    const payload = page.getByLabel(/payload/i);
    const record: unknown = JSON.parse(await payload.inputValue());
    if (!isRecord(record) || !isRecord(record.mandatory)) {
      throw new Error("Editable payload must contain a mandatory object");
    }
    record.mandatory.ownerUid = "u53119";
    await payload.fill(JSON.stringify(record, null, 2));
    await page.getByRole("button", { name: /save/i }).click();
    await page.getByRole("button", { name: /^replay$/i }).click();
    await expect(page.getByText("REPLAYED", { exact: true })).toBeVisible();
    const audit = page.getByRole("region", { name: /audit trail/i });
    await expect(audit.getByText(/review/i)).toBeVisible();
    await expect(audit.getByText(/edit/i)).toBeVisible();
    await expect(audit.getByText(/replay/i)).toBeVisible();

    await openCase(page, discardEvent);
    await page.getByRole("button", { name: /start review/i }).click();
    await page.getByLabel(/discard reason/i).fill("Discarded per manifest: NO_OPEN_EVENT");
    await page.getByRole("button", { name: /^discard$/i }).click();
    await expect(page.getByText("DISCARDED", { exact: true })).toBeVisible();
    const discardAudit = page.getByRole("region", { name: /audit trail/i });
    await expect(discardAudit.getByText(/review/i)).toBeVisible();
    await expect(discardAudit.getByText(/discard/i)).toBeVisible();
  });
});
