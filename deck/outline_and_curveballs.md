# Deck outline and speaker notes

Slides: https://claude.ai/artifact/5enrrh8mqFDMN5iBQvKUvm (private until shared)


## 1. Fraud models that ship before fraud moves on


> Open: thank them for the discovery call, say we listened and came back with something working on their kind of data. One line on Solution Bricks: a Databricks partner that packages risk modeling and decisioning into an accelerator that runs in the customer's own workspace. Set expectations: 10 minutes context, 15 minutes demo, then results, plan and questions.


## 2. Agenda


> Keep this quick. Ask if anything changed since last time, or if anyone new joined who needs context. Confirm time: we have 60 minutes.


## 3. What we heard from your team


> Read back their words, not ours. Check: did we get this right? Is anything missing? The +22%, 1 in 9 and 6–7 months are the mock discovery numbers; adjust if the panel gives different ones. Land the point: the model cycle is the bottleneck, and it drives both losses and false declines.


## 4. Most of the cycle is handoffs, not modeling


> Walk the bar left to right. The blue part is real modeling work; we make it faster but it stays. The orange part is where the time goes: documentation written after the fact, IT recoding every variable from SAS into the production stack, then testing that the recoded numbers match. RiskBricks removes the recode entirely and shrinks validation, because the documentation is generated from the same metadata the model uses. Six weeks is for a new model; a strategy or cut-off change can ship the same day. Be careful not to promise one day for a new model: validation still happens.


## 5. A fraud model starts losing value the day it is built


> This is the core argument. Fraud patterns shift: card testers move merchants, account-takeover crews change scripts. A model built on January data and deployed in July is scoring July fraud with January knowledge. Their own example: Gini 0.50 in development, 0.30 once deployed. If deployment takes five weeks instead of six months, the model goes live while the pattern is still current, and a quarterly refresh becomes realistic instead of a yearly project. Ask: how often would you refresh if each refresh took weeks, not months?


## 6. Six months in the queue is about $11M a year


> Keep the math simple and transparent; invite them to challenge it. The detection numbers at a fixed review rate come from the shape of a typical gains curve: a stronger model concentrates fraud in the top 1% of scores. The point is not the exact $10.8M; it is that delay has a monthly price tag, roughly $0.9M here, so even shaving three months is worth more than the platform. If the Business Leader pushes: the pilot measures this with a shadow-mode challenger on live traffic.


## 7. One platform from Kafka to the decision API


> Left to right. Their sources stay where they are: Kafka streams come in through Lakeflow pipelines, the Oracle core through Lakeflow Connect CDC, case outcomes as batch. Everything lands governed in Unity Catalog, including our variable registry and feature tables. RiskBricks is a Databricks App, so it runs inside their workspace and their security boundary; no data leaves. Serving has three doors: a real-time decision API on Model Serving, online features in Lakebase refreshed by the stream (this replaces the Redis copy), and precomputed variables for engines like FICO or SAS that keep making the final call. We do not ask them to replace their decision engine on day one.


## 8. Six steps, one governed flow


> This is the map for the demo; each card is a tab in the app. Mention the human in the loop: Genie drafts variables and SQL, but the data scientist approves, and binning overrides are recorded with who made them. That is what model validation needs to see.


## 9. Write it once: development code is production code


> This is the slide that answers "why not just use our current stack faster". Today the same variable exists three times: SAS for development, Exadata for batch, Redis for online. Each copy drifts. Here the variable is written once; production differs only in physical names, which a mapping view handles. Notebook 05 in the repo runs the feature SQL against a production-named table through the mapping and compares every row: zero differences. If they keep FICO or SAS as the decision engine, it can call our API or read variables we precompute into a table or Lakebase.


## 10. From ingested data to a decision API


> Switch to the app. Demo path: 1) Auto-detect with Genie, point at streaming vs CDC vs batch and the label source. 2) Pick the card-testing example, generate, show point-in-time SQL and the fraud rate jump at 2+ small CNP transactions; add to feature store. Do the new-device one too. 3) ABT: toggle 30 vs 60 days and show labels captured 64% vs 97%; run. 4) Variable selection: NEW tags on our variables; open cnt_cnp_small_10m, drag a cut, show IV change; Expose Logic, show the UC function. 5) Scorecard A: OOT Gini about 0.82; register. 6) Strategy: move the decline slider and watch detection vs false declines; Dev → Prod tab, 0 rows differ; Deploy, send a card-testing sample, show DECLINE with reason codes. Back to slides.


## 11. Results with other issuers


> Tell one story well rather than three briefly; the regional issuer maps best to Meridian. 18 months to 3 months is the whole program: platform, data landing, variable library and the first model. After that, each model refresh took about five weeks. If the CTO asks what was hardest: data access approvals and getting model validation to accept generated documentation; we solved the second by involving validation from week one. These are fictional for the role-play; say so if asked directly.


## 12. A 90-day pilot, measured on your traffic


> Low-risk shape: nothing customer-facing changes until week 13, and only if the numbers say so. Parallel run with Exadata and Redis proves we are not breaking anything. Ask them to co-own the success criteria; a pilot without agreed metrics never ends. Pricing: Databricks consumption plus a fixed-fee pilot; give a number only if you have one approved.


## 13. What we need from you to start


> Close with a clear ask, not a summary. Pause and let them respond. If they hesitate on data access, offer to start on synthetic data shaped like theirs (like today's demo) while security approvals run.


## 14. Curveball questions


> Back-pocket slides. Don't present them; jump here only if a question comes up and you want the visual.


## 15. “Why should I believe this pays back?”

- **Why can’t our SAS and FICO teams just work faster?** They aren’t slow; the handoffs are. Most of the six months is recoding, re-documenting and redeploying. We remove the recode. Your people and your decision engine stay.
- **How do I know the $10.8M is real?** It’s a model of your numbers, not a promise. The pilot runs a challenger in shadow mode on live traffic, so your own fraud and false declines decide.
- **Doesn’t faster mean more model risk?** Speed comes from automation, not skipped steps. Every variable, binning override and ABT is versioned, and validation reads the exact code that runs.
- **What does it cost and when do we see value?** Databricks consumption plus a fixed-fee pilot. First value lands in weeks 3–6: card-testing variables live before the full model ships.

> Business Leader wants money and risk. Longer answers: (1) 16 of 28 weeks are handoffs; we keep their SAS skills, Python and SQL are first-class, and FICO or SAS can stay the decision engine by calling our API or reading precomputed variables. (2) Offer to build the business case with their finance team on pilot data. (3) SR 11-7: champion/challenger, shadow mode, documentation generated from lineage, approvals before promotion. (4) Only quote a price if approved; otherwise say we size it after discovery of volumes.


## 16. “How does this fit my architecture?”

- **We just renewed Oracle Exadata. Why move?** Don’t rip it out. Lakeflow Connect reads Oracle by CDC and Lakehouse Federation can query it in place. We move the feature workloads first and retire as contracts allow.
- **Is it fast enough for authorization?** Scoring doesn’t run on Spark. Model Serving answers in tens of milliseconds with online features from Lakebase, kept fresh by the stream within seconds.
- **Aren’t we just swapping one lock-in for another?** Open formats (Delta, Iceberg), SQL and Python, open-source MLflow. The generated scorers are plain SQL and dependency-free Python that run anywhere.
- **What about PCI and security?** Tokenized card numbers only, Unity Catalog column masks and row filters, private networking, customer-managed keys and audit logs. We confirm PCI scope with your security team.

> CTO probes fit and risk. Longer answers: (1) Phase: federate first, then CDC, then move compute; Exadata keeps serving what it serves well. (2) Latency budget: switch to decision engine is typically 50-100 ms; our call is one hop with a Lakebase lookup; for sub-second stream features use streaming or real-time mode; the auth switch keeps a fallback rule if the call times out. (3) Lock-in: data stays in their cloud storage in open formats. (4) Don't claim certifications you can't cite: say Databricks publishes its compliance programs (PCI-DSS on supported clouds) and we'd verify with their account team. Separate PCI workspace or catalog if needed.


## 17. “How does this actually run in production?”

- **How does ‘no recoding’ work if prod names differ?** Variables use logical names. A mapping view per environment binds them to physical tables, and the same SQL runs. We prove it with a row-by-row comparison: 0 differences.
- **What if a stream is late or a source breaks?** Pipeline expectations quarantine bad records. The online store keeps the last good value with its timestamp, and the API falls back to a rule decision if features are stale.
- **How do we promote and roll back?** Asset Bundles in your Git and CI. Models move by Unity Catalog aliases (@challenger to @champion) behind an approval; rollback moves the alias back.
- **What if Genie writes the wrong SQL?** Genie drafts, a person approves. It works from Unity Catalog metadata and certified examples; every variable is profiled on data and reviewed before it reaches the library.

> VP Engineering cares about operations. Longer answers: (1) Point to notebook 05 in the repo. (2) Lakeflow Declarative Pipelines expectations, quarantine tables, watermarks for late data, monitoring and alerts on freshness; the decision API returns reason codes and a degraded-mode flag. (3) Dev, test, prod workspaces or catalogs; bundles deploy pipelines, jobs, app and endpoints; Unity Catalog grants separate who builds and who promotes. (4) Genie is a productivity layer, not an approver; the registry keeps owner and version, and pull requests can gate changes.


## 18. “Is the demo too good to be true?”

- **A Gini of 0.82 is too good. Is the data rigged?** It’s synthetic, built with look-alike legitimate behaviour and fraud that hides in normal spend. Real models usually score lower; the workflow is the point, and the pilot uses your data.
- **Device age has an IV above 3. Isn’t that leakage?** The app flags it on purpose. It’s known at authorization time, since the device is registered first, and point-in-time joins guarantee the model never sees the future.
- **Why scorecards and not gradient boosting?** Scorecards give reason codes validators accept on day one. The same ABT feeds boosted challengers in MLflow, and the strategy can combine both.
- **Why a partner? Isn’t this just Databricks?** Databricks is the engine. We package the risk-specific steps: performance windows, binning, scorecards, strategy and validation documents. It runs in your workspace; no data leaves.

> Expect the panel to test whether you understand your own demo. Extra points: labels arrive late, so the ABT uses a performance window and a maturity filter (30 days captures 64% of labels, 60 days 97%). Out-of-time validation is a later month, not a random split. Card-present fraud is only about 0.16% of CP authorizations in the data, so Model B has fewer events; with real data we would pool months or use a challenger with more history. If asked about the Dataiku-style binning UI: same concept, rebuilt natively on Databricks; optbinning is open source.
