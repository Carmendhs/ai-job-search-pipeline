# AI job-search pipeline

A daily, unattended pipeline that finds job offers by **function** (what the role actually does), not by job title, filters them against a candidate's non-negotiables, researches each employer's culture, and emails a short list: **APPLY**, **INVESTIGATE** or **DISCARD**, each with a reason.

I designed it (process, rules, decision logic and evaluation method) and built it with AI assistance (Claude). It runs on Google Cloud Run, triggered by Cloud Scheduler every weekday morning.

## Why

Job titles are unreliable. A "Business Systems Analyst" can be pure maintenance, while an untitled "RevOps (Data & AI Ops)" role can be exactly the systems design work I want. Generic job alerts surface hundreds of offers a week and very few fit. The pipeline does the first two hours of screening every morning, and explains every decision so I can check it.

## How it works

```mermaid
flowchart LR
    S[Cloud Scheduler<br/>weekdays 08:40] --> R[Cloud Run]
    R --> P[Target-company portals<br/>Greenhouse / Workable APIs]
    R --> G[Google Jobs<br/>16 function-based queries]
    P --> F1
    G --> D{Already seen?<br/>older than 30 days?}
    D -- no --> F1[Phase 1<br/>deterministic rules]
    F1 -- pass --> F2[Phase 2<br/>LLM evaluation]
    F2 --> A[Culture report<br/>public evidence]
    A --> W[(Google Sheet)]
    W --> E[Email digest]
```

**Phase 1: deterministic rules (free, instant, testable).** Location and commute, hidden hiring-country restrictions ("we can hire candidates based in UK, Ireland…"), mandatory technical degrees (unless the ad accepts equivalent experience), language level, role type, excluded companies, duplicates and stale offers. Only one small model call remains here, for company size and intermediaries, and it only runs if the free rules pass.

**Phase 2: model evaluation (paid, only for survivors).** A smaller model judges whether the role is design-and-build or maintenance, whether it is body-shopping, and whether there is real ownership. It must give one concrete doubt to return INVESTIGATE; otherwise uncertainty means DISCARD. A larger model writes an evidence-based culture report on the employer, separating facts from inferences and rating its own confidence.

### Design decisions

- **Rules in code, judgement in the model.** Early versions let the model decide everything; it invented language requirements and flipped decisions between runs. Anything that can be expressed as a rule moved to code, and a phase-1 doubt can never be upgraded to APPLY by the model.
- **Cheapest check first.** Every rule that runs before the model is a model call that is never paid for.
- **Fail visibly.** Failed offers are not marked as seen, so they are retried the next day. Each run logs a one-line summary (offers seen, saved, failed, timed out) readable without re-running anything.
- **One run at a time.** Max one instance, concurrency one, no scheduler retries: no duplicate rows, no duplicate cost.
- **Private endpoint.** The service requires authentication; only the scheduler's service account can invoke it. API keys live in Secret Manager, never in code.

## Testing

Changes do not ship on the strength of a few hand-written examples.

- `tests/test_rules.py`: unit tests for every rule. Most cases are the wording of a real offer that was once misclassified, added before the fix.
- `tests/regression.py`: re-runs the rules over every real offer the pipeline has seen (100+ ads, exported from the results sheet and kept out of the repo) and lists every verdict that changed against the last approved baseline. A change ships only when every listed difference is intended.

```bash
pip install pytest && pytest -q
python tests/regression.py        # needs sheet exports in data/
```

## Setup

1. Create a Google Sheet and share it with the Cloud Run service account.
2. Store `claude-api-key`, `serpapi-key`, `gmail-user` and `gmail-app-password` in Secret Manager.
3. Deploy `main.py` to Cloud Run (entry point `run_pipeline`) with env vars `SPREADSHEET_ID` and `GCP_PROJECT_ID`, max instances 1, concurrency 1, timeout 540 s.
4. Require authentication and grant *Cloud Run Invoker* to the scheduler's service account.
5. Create a Cloud Scheduler job with an OIDC token, attempt deadline 10 min and 0 retries.

The candidate profile, target companies and non-negotiables live as configuration at the top of `main.py` and in the prompts.

## What I'd do next

- Rotate the query order daily, so a slow search provider never starves the same queries.
- Add a small labelled set for phase 2 (design vs. maintenance) to measure the model's judgement, not just the rules.
