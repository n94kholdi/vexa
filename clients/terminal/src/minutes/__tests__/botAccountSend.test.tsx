/** Meetings page send-bot with saved bot accounts: choosing an account includes `bot_account` in
 *  `POST /api/bots`; leaving Automatic omits it so meeting-api picks the default. */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";

const store = vi.hoisted(() => ({ meetings: [] as unknown[] }));
vi.mock("../../surfaces/liveMeetings", () => ({
  useLiveMeetings: () => store.meetings, useLiveMeetingsLoaded: () => true, refreshMeetings: vi.fn(),
}));
import { MeetingsPage } from "../shell2/MeetingsPage";

const WORK = "a".repeat(32);
const COMPANY = "b".repeat(32);
const ACCOUNTS = [
  { id: WORK, owner: "user:7", platform: "google", display_name: "Work Google", state: "ok", usable: true, mine: true },
  { id: COMPANY, owner: "company", platform: "google", display_name: "Company Google", state: "ok", usable: true, mine: false },
];
const calls: { url: string; init?: RequestInit }[] = [];

beforeEach(() => {
  calls.length = 0;
  globalThis.fetch = vi.fn(async (url: unknown, init?: RequestInit) => {
    const u = String(url);
    calls.push({ url: u, init });
    if (u === "/api/bot-accounts") return new Response(JSON.stringify({ accounts: ACCOUNTS }), { status: 200 });
    if (u === "/api/bots" && init?.method === "POST") return new Response(JSON.stringify({ id: 1 }), { status: 201 });
    return new Response(JSON.stringify({}), { status: 200 });
  }) as unknown as typeof fetch;
});
afterEach(() => { cleanup(); vi.restoreAllMocks(); });

const LINK = "https://meet.google.com/abc-defg-hij";
const posts = () => calls.filter((c) => c.url === "/api/bots" && c.init?.method === "POST");

describe("Meetings page — choose the bot account", () => {
  it("sends the picked saved account as bot_account", async () => {
    render(<MeetingsPage />);
    fireEvent.change(screen.getByLabelText("Send Vexa to a meeting"), { target: { value: LINK } });
    const select = await screen.findByLabelText("Bot account") as HTMLSelectElement;
    await waitFor(() => expect(select.options).toHaveLength(3));
    fireEvent.change(select, { target: { value: COMPANY } });
    fireEvent.click(screen.getByRole("button", { name: "Send" }));
    await waitFor(() => expect(posts()).toHaveLength(1));
    expect(JSON.parse(String(posts()[0].init?.body))).toMatchObject({
      platform: "google_meet", native_meeting_id: "abc-defg-hij", bot_account: COMPANY,
    });
  });

  it("leaves Automatic alone: no bot_account field", async () => {
    render(<MeetingsPage />);
    fireEvent.change(screen.getByLabelText("Send Vexa to a meeting"), { target: { value: LINK } });
    await screen.findByLabelText("Bot account");
    fireEvent.click(screen.getByRole("button", { name: "Send" }));
    await waitFor(() => expect(posts()).toHaveLength(1));
    expect(JSON.parse(String(posts()[0].init?.body))).not.toHaveProperty("bot_account");
  });
});
