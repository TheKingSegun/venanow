// VenaNow server jobs that a browser cannot do on its own, as one Supabase Edge Function.
//   POST {action: "market"}  today's dollar rate (open.er-api.com) and, when NGX_PRICE_URL is set,
//                            share prices for the caller's NGX holdings. Stored for everyone.
//   POST {action: "scan", image: base64 JPEG}  read balances from a screenshot of an investment
//                            app with Claude, when ANTHROPIC_API_KEY is set. Nothing is saved.
// Statements are not read here: the web app reads them on the person's device.
import { createClient } from "jsr:@supabase/supabase-js@2";

const ORIGINS = (Deno.env.get("ALLOWED_ORIGINS") ?? "https://venanow-8ax0.netlify.app,http://localhost:5173").split(",");
const cors = (origin: string | null) => ({
  "Access-Control-Allow-Origin": origin && ORIGINS.includes(origin) ? origin : ORIGINS[0],
  "Access-Control-Allow-Headers": "authorization, x-client-info, apikey, content-type",
  "Access-Control-Allow-Methods": "POST, OPTIONS",
  "Vary": "Origin",
});
const json = (body: unknown, status: number, origin: string | null) =>
  new Response(JSON.stringify(body), { status, headers: { ...cors(origin), "Content-Type": "application/json" } });

const SCAN_PROMPT = `This is a screenshot from an investment or savings app.
List every holding or balance shown, with its current value. Ignore charts, ads and returns
shown as percentages. Reply with JSON only:
{"items": [{"label": "name as shown", "value": 1234.56, "currency": "NGN" or "USD"}]}
Use the currency symbol shown (₦ is NGN, $ is USD). Values are numbers without commas.`;

async function getJson(url: string, headers: Record<string, string> = {}) {
  const r = await fetch(url, { headers, signal: AbortSignal.timeout(15000) });
  if (!r.ok) throw new Error(`${url} answered ${r.status}`);
  return r.json();
}
function pick(body: any, ...names: string[]): any {
  for (const n of names) if (body?.[n] != null) return body[n];
  return body?.data && typeof body.data === "object" ? pick(body.data, ...names) : null;
}
function similarity(a: string, b: string) {
  // share of letter pairs in common, plus a bonus when a 4+ letter word of the label is in the name
  const pairs = (s: string) => new Set([...s].slice(1).map((c, i) => s[i] + c));
  const A = pairs(a.toLowerCase()), B = pairs(b.toLowerCase());
  let n = 0; for (const p of A) if (B.has(p)) n++;
  const base = A.size + B.size ? (2 * n) / (A.size + B.size) : 0;
  const bonus = (a.toLowerCase().match(/[a-z]{4,}/g) ?? []).some((w) => b.toLowerCase().includes(w)) ? 0.3 : 0;
  return base + bonus;
}

Deno.serve(async (req) => {
  const origin = req.headers.get("Origin");
  if (req.method === "OPTIONS") return new Response("ok", { headers: cors(origin) });
  if (req.method !== "POST") return json({ error: "Use POST." }, 405, origin);

  const url = Deno.env.get("SUPABASE_URL")!;
  const asUser = createClient(url, Deno.env.get("SUPABASE_ANON_KEY")!, {
    global: { headers: { Authorization: req.headers.get("Authorization") ?? "" } },
  });
  const { data: auth } = await asUser.auth.getUser();
  if (!auth?.user) return json({ error: "Sign in again." }, 401, origin);
  const admin = createClient(url, Deno.env.get("SUPABASE_SERVICE_ROLE_KEY")!);

  let body: any = {};
  try { body = await req.json(); } catch { /* empty body */ }

  if (body.action === "market") {
    // the caller's own holdings, read with their own rights
    const { data: holdings } = await asUser.from("holdings").select("kind,symbol");
    const symbols = [...new Set((holdings ?? []).filter((h: any) => h.kind === "ngx" && h.symbol).map((h: any) => String(h.symbol).toUpperCase()))];
    let fx = false, quotes = 0;
    try {
      const b = await getJson(Deno.env.get("FX_URL") ?? "https://open.er-api.com/v6/latest/USD");
      const day = b.time_last_update_unix ? new Date(b.time_last_update_unix * 1000).toISOString().slice(0, 10) : new Date().toISOString().slice(0, 10);
      const { error } = await admin.from("fx_rates").upsert({ pair: "USD/NGN", rate_date: day, rate: Number(b.rates.NGN), source: "open.er-api.com" }, { onConflict: "pair,rate_date" });
      fx = !error;
    } catch (e) { console.warn("fx", e); }
    const template = Deno.env.get("NGX_PRICE_URL");
    if (template && symbols.length) {
      const key = Deno.env.get("NGX_PRICE_KEY");
      const rows = [];
      for (const s of symbols) {
        try {
          const b = await getJson(template.replace("{symbol}", s), key ? { Authorization: `Bearer ${key}` } : {});
          const price = pick(b, "latest_close", "close", "price", "last");
          if (price == null) continue;
          rows.push({ symbol: s, quote_date: String(pick(b, "trade_date", "date", "as_of") ?? new Date().toISOString()).slice(0, 10), price: Number(price), currency: "NGN", source: "ngx-provider" });
        } catch (e) { console.warn("ngx", s, e); }
      }
      if (rows.length) { const { error } = await admin.from("price_quotes").upsert(rows, { onConflict: "symbol,quote_date" }); if (!error) quotes = rows.length; }
    }
    const note = template || !symbols.length ? null : "Share prices need a market data provider; shares are valued at what you paid until one is set.";
    return json({ fx, quotes, note }, 200, origin);
  }

  if (body.action === "scan") {
    const key = Deno.env.get("ANTHROPIC_API_KEY");
    if (!key) return json({ error: "Reading screenshots is not switched on yet. Enter the values by hand for now." }, 503, origin);
    const image = String(body.image ?? "");
    if (!image || image.length > 14_000_000) return json({ error: "Send one screenshot under 10 MB." }, 413, origin);
    const r = await fetch("https://api.anthropic.com/v1/messages", {
      method: "POST", signal: AbortSignal.timeout(90000),
      headers: { "x-api-key": key, "anthropic-version": "2023-06-01", "content-type": "application/json" },
      body: JSON.stringify({ model: Deno.env.get("ANTHROPIC_MODEL") ?? "claude-sonnet-5-5", max_tokens: 2000, messages: [{ role: "user", content: [
        { type: "image", source: { type: "base64", media_type: "image/jpeg", data: image } }, { type: "text", text: SCAN_PROMPT }] }] }),
    });
    if (!r.ok) return json({ error: "Could not read that image. Try a clear screenshot of the portfolio screen." }, 422, origin);
    const out = await r.json();
    const text = (out.content ?? []).filter((b: any) => b.type === "text").map((b: any) => b.text).join("");
    const m = text.match(/\{[\s\S]*\}/);
    const { data: holdings } = await asUser.from("holdings").select("id,name,kind");
    const mine = (holdings ?? []).filter((h: any) => h.kind !== "ngx");
    const items = [];
    for (const it of (m ? JSON.parse(m[0]).items ?? [] : [])) {
      const value = Number(it.value);
      if (!Number.isFinite(value)) continue;
      const label = String(it.label ?? "").slice(0, 80);
      let best = null, score = 0;
      for (const h of mine) { const s = similarity(label, h.name); if (s > score) { best = h.id; score = s; } }
      items.push({ label, value, currency: String(it.currency).toUpperCase() === "USD" ? "USD" : "NGN", holding_id: score >= 0.55 ? best : null });
    }
    return json({ items, note: "Check each value and the holding it belongs to before saving." }, 200, origin);
  }

  return json({ error: "Unknown action." }, 400, origin);
});
