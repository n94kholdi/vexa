/** Saved bot accounts on a send-bot action: the picker lists usable accounts for the meeting's
 *  platform and the chosen id rides `POST /bots` as `bot_account`. */
import { afterEach, describe, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { BotAccountPicker } from "../BotAccountPicker";
import { botAccountField, botAccountPlatform, usableBotAccounts, type SavedBotAccount } from "../botAccounts";

const WORK = "a".repeat(32);
const COMPANY = "b".repeat(32);
const ZOOM = "c".repeat(32);
const SIGNED_OUT = "d".repeat(32);

const ACCOUNTS: SavedBotAccount[] = [
  { id: WORK, owner: "user:7", platform: "google", display_name: "Work Google", state: "ok", usable: true, mine: true },
  { id: COMPANY, owner: "company", platform: "google", display_name: "Company Google", state: "ok", usable: true, mine: false },
  { id: ZOOM, owner: "user:7", platform: "zoom", display_name: "My Zoom", state: "ok", usable: true },
  { id: SIGNED_OUT, owner: "user:7", platform: "google", display_name: "Old Google", state: "signed_out", usable: true },
];

afterEach(() => { cleanup(); vi.unstubAllGlobals(); });

describe("bot account fields on POST /bots", () => {
  it("maps meeting platforms to bot-account platforms", () => {
    expect(botAccountPlatform("google_meet")).toBe("google");
    expect(botAccountPlatform("teams")).toBe("microsoft");
    expect(botAccountPlatform("zoom")).toBe("zoom");
    expect(botAccountPlatform("jitsi")).toBeNull();
  });
  it("keeps signed-in, usable accounts on the same platform", () => {
    expect(usableBotAccounts(ACCOUNTS, "google_meet").map((a) => a.id)).toEqual([WORK, COMPANY]);
    expect(usableBotAccounts(ACCOUNTS, "zoom").map((a) => a.id)).toEqual([ZOOM]);
    expect(usableBotAccounts(ACCOUNTS, "teams")).toEqual([]);
  });
  it("omits bot_account when automatic, and names the chosen id otherwise", () => {
    expect(botAccountField("")).toEqual({});
    expect(botAccountField(COMPANY)).toEqual({ bot_account: COMPANY });
  });
});

describe("BotAccountPicker", () => {
  it("shows a choice only for two or more usable accounts and reports the picked id", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => new Response(JSON.stringify({ accounts: ACCOUNTS }), { status: 200 })));
    const picked: string[] = [];
    render(<BotAccountPicker platform="google_meet" value="" onChange={(id) => picked.push(id)} />);
    const select = await screen.findByLabelText("Bot account") as HTMLSelectElement;
    await waitFor(() => expect(select.options).toHaveLength(3));
    expect([...select.options].map((o) => o.textContent)).toEqual([
      "Automatic (newest)", "Work Google", "Company Google (Company)",
    ]);
    fireEvent.change(select, { target: { value: COMPANY } });
    expect(picked[picked.length - 1]).toBe(COMPANY);
  });
  it("renders nothing when only one usable account fits the meeting", async () => {
    const f = vi.fn(async () => new Response(JSON.stringify({ accounts: ACCOUNTS }), { status: 200 }));
    vi.stubGlobal("fetch", f);
    render(<BotAccountPicker platform="zoom" value="" onChange={() => {}} />);
    await waitFor(() => expect(f).toHaveBeenCalledWith("/api/bot-accounts", { cache: "no-store" }));
    expect(screen.queryByLabelText("Bot account")).toBeNull();
  });
});
