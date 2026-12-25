# NEXFX-AI — Project State

> Last updated: 2026-12-25
> Shared handoff document for ChatGPT, Claude, and the project owner.
> Repository: https://github.com/muhammetdabul/NEXFX-Al
> Live site: https://muhammetdabul.github.io/NEXFX-Al/

## 1. Working rules

- Continue the existing repository and deployed project; do not rebuild from scratch.
- Keep every task within the scope explicitly agreed with the owner.
- Do not publish, deploy, change Cloudflare settings, or modify sensitive configuration without explicit approval.
- Never put API keys, tokens, or secrets in source files, commits, prompts, or this document.
- At the start of each new project session, read this file and verify the actual repository state.
- After each meaningful task, update this file with completed work, decisions, changed paths, tests/evidence, open issues, and the next step.
- Do not claim a task is complete unless its result has been verified.
- Distinguish proposed, implemented, tested, and deployed work.

## 2. Project overview

NEXFX-AI is an existing multi-market analysis website. Target markets include Crypto, Forex, Gold & Metals, and Stocks.

Existing analysis areas confirmed by the owner:
- Technical analysis
- Manual analysis
- Recommendation text

There is no separately confirmed automatic-analysis section. A future idea is a chart assistant that identifies/draws support, resistance, targets, and zones, and monitors trades/automated mechanisms. Do not implement these ideas unless requested.

The owner wants a free or near-zero-cost approach until the project has users/revenue. Market-data redistribution and commercial-use rights must be verified with each provider; proxying or hiding a provider name does not grant redistribution rights.

## 3. Forex data status

Core pairs:
- EUR/USD
- GBP/USD
- USD/JPY
- USD/CHF
- AUD/USD

Timeframes in scope: 1m, 5m, 15m, 30m, 1h, 4h, 1d.

Known status from owner updates and prior repository review; re-verify before changing code:
- **Finnhub:** Owner reported Forex is connected through Finnhub WebSocket. Performance versus MT5 has not yet been conclusively measured during an open-market test. Do not claim sub-second latency without measurements.
- **BiQuote:** Previously retained as fallback. Owner reported quote age around 7–9 seconds and inconsistent freshness. Do not remove until a replacement is proven.
- **SiftingIO:** Owner stated it was removed from the project. Do not assume it remains active.
- **Tiingo FX Interbank:** Candidate for evaluation. Owner created an account, but had not yet extracted an API token as of this update. Do not switch production traffic to Tiingo until coverage, Bid/Ask, candle completeness, update latency, stability, plan limits, and redistribution terms are verified.

Immediate Forex priority: validate feed freshness and accuracy against MT5. During a feed-validation task, avoid unrelated changes to analysis logic, recommendation wording, or other site features.

## 4. Centralized data architecture (proposal, not confirmed as implemented)

The owner wants shared collection and reuse so visitors do not each consume provider quota independently.

Proposed direction:
- One permitted upstream WebSocket connection to the selected provider, subject to provider terms and plan limits.
- Cloudflare Worker plus Durable Object as coordination and fan-out layer.
- Shared latest-quote state and appropriate persistent storage/cache for historical candles.
- Coalescing identical history requests and incrementally updating the active candle.
- Track source, timestamp, receivedAt, and quote age.
- Controlled fallback to Finnhub if the primary source disconnects.
- Monitor upstream/downstream connections, request and transfer usage, storage, quote-age P50/P95, reconnects, and missing candles.

This is an architectural proposal, not a claim that all components are deployed. WebSocket is a transport, not a database. Durable Object memory alone is not permanent storage. Provider quotas and redistribution licenses still apply.

## 5. Repository and deployment observations

Repository: `muhammetdabul/NEXFX-Al`
Default branch verified during this documentation task: `main`.

Latest repository commit verified during this task:
- SHA: `4041d21fd78489179fd6697b9d5e2532eb6dfd65`
- Date: 2026-12-25 12:25:20 UTC
- Message: `v3.12.1: drop market-close spread defaults; those symbols use the live spread`
- URL: https://github.com/muhammetdabul/NEXFX-Al/commit/4041d21fd78489179fd6697b9d5e2532eb6dfd65

Prior review notes (verify before relying on them):
- GitHub `relay-index.js` contained a Cloudflare Worker/Durable Object relay using Finnhub WebSocket and the `FINNHUB_KEY` secret.
- The relay was designed to share upstream prices with site clients and included Forex candle-recording logic.
- The GitHub version appeared newer than the deployed Cloudflare Worker at the time of review; the deployed Worker did not appear to include all retry/fallback and recorder updates in GitHub.
- Cloudflare Worker name observed: `nexfx-al`.
- Cloudflare billing/subscription details were not verified because billing-read access was unavailable.
- The site is hosted through GitHub Pages; no Cloudflare Pages project was identified in the prior review.

These are historical observations, not a guarantee of current deployment state. Inspect source and deployment before changes. Do not deploy merely because GitHub contains newer code.

## 6. Recent code change and decisions

The latest reviewed commit (`4041d21...`) updated spread handling for trade recommendations:
- Trade recommendation approval uses `nexfxSpreadForTrade(symbol)`.
- The helper uses user settings/defaults where available and otherwise attempts a live Forex quote for spread.
- Several broad market-closed spread defaults were removed.
- Build stamp was updated to v3.12.1.

This records the reviewed commit; no application source was changed during this documentation task.

The owner adopted `prompt-master v1.8.2` as an ongoing working method. Apply relevant principles by task:
- Define objective, scope, allowed files/actions, and stop conditions.
- Reduce repetition and rework.
- Use measurable acceptance criteria and report actual test evidence.
- Keep secrets out of prompts and code.
- For prompts targeting a known AI tool, provide one ready-to-use prompt without unnecessary explanation.
- Adapt the method rather than applying it mechanically to unrelated/simple tasks.

## 7. Changes made in this documentation task

- Prepared `PROJECT_STATE.md` as the shared project handoff/state document.

No application source files, Worker code, deployment settings, or market-data integrations were changed in this task.

## 8. Tests and verification

- Confirmed `PROJECT_STATE.md` was absent from the default branch before creation (GitHub contents API returned 404).
- Verified default branch `main` and its head commit before preparing this documentation file.
- The GitHub connection was re-authorized. Repository access and push permission were verified; `PROJECT_STATE.md` was confirmed absent from `main` immediately before upload.
- No application tests, live market-feed tests, MT5 comparisons, or deployment checks were run; this task only prepares documentation.

## 9. Open items

1. Verify that the new `PROJECT_STATE.md` commit is present on the repository default branch.
2. At the next code session, inspect the latest commit and relevant files; do not rely solely on this summary.
3. Re-inspect the current Forex data flow and deployed Worker before changing a source.
4. During open Forex-market hours, compare Finnhub with MT5 for quote freshness, Bid/Ask, spread, and candle alignment across the five core pairs and agreed timeframes.
5. Obtain any Tiingo token securely; never paste it into chat or commit it. Verify official plan limits, product coverage, WebSocket/REST constraints, and redistribution terms before integration.
6. Decide whether Tiingo is suitable for internal testing and/or public display only after those checks.
7. Reconcile GitHub Worker source with deployed Cloudflare Worker only after explicit, scoped approval.
8. Design shared caching/storage/fan-out only after confirming provider terms and Cloudflare capabilities/limits.

## 10. Startup and handoff procedure

1. Read this file first.
2. Inspect the latest GitHub commit and relevant files.
3. Confirm the owner's current task and scope.
4. Identify allowed and prohibited changes.
5. Perform only the agreed work and run relevant tests.
6. Update this file with factual results, exact changed paths, commit/deployment references, and remaining work.
7. Clearly distinguish completed, tested, deployed, and proposed work.
