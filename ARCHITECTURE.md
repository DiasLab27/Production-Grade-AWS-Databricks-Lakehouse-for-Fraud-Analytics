# Fraud Analytics Lakehouse on AWS: Architecture on One Page

> Portfolio project on a public dataset. It contains the pipelines, infrastructure code, access rules and tests. The repository holds **no evidence of a deployed run** and no performance or cost measurement.

**Reading time.** Two minutes: sections 1 and 2. Ten minutes: the whole page.

## 1. Context

A card issuer receives a transaction file every day. Fraud, risk and business teams need reliable indicators from it: where fraud happens, which cardholders are at risk, which merchants need attention.

| Difficulty | Why it matters |
|---|---|
| Fraud is rare: 7,506 rows out of 1,296,675 (0.58 %) | A few lost or duplicated rows change the result |
| The file contains card numbers, names, birth dates and addresses | Most users must never see them |
| Files can contain missing keys, unexpected values and repeated rows | Errors must be visible, not silently mixed with good data |
| Several teams use the same data | One definition of each indicator, with different access rights |

**The goal:** turn a raw daily file into three governed tables that a fraud or business team can use directly.

**Data.** Public [Kaggle dataset](https://www.kaggle.com/datasets/kartik2112/fraud-detection/data) of card transactions, in USD, for the United States. It is not included in the repository.

## 2. The solution

![Platform architecture: a daily card transaction file lands in Amazon S3, flows through Bronze, Silver and Gold pipelines on Databricks, and serves four user groups under Unity Catalog](docs/diagrams/platform-architecture.png)

**In plain words.** The original file is kept. Every row is checked: a row without an ID, a card number, a valid amount or a valid date goes to quarantine. Good rows are cleaned, enriched and deduplicated, and part of the personal data is removed. Then three tables answer the business questions. Each team sees only what its role allows.

**For a technical reader**

| Part | Responsibility |
|---|---|
| Amazon S3 | One bucket per layer, versioned, encrypted, public access blocked |
| Auto Loader | Loads only new files, keeps unexpected columns in a rescue column |
| Bronze pipeline | Four blocking checks, three warnings, quarantine table with the reason |
| Silver pipeline | Dates, age, customer to merchant distance, `APPLY CHANGES` on the transaction ID |
| Gold pipeline | `daily_fraud_summary`, `cardholder_360`, `merchant_performance` |
| Unity Catalog | Four groups, masks on card number and name in Silver, audit schema |
| Terraform and bundles | Terraform for the foundations, bundles for pipelines and jobs |

The code uses the names Delta Live Tables, Databricks Asset Bundles and `APPLY CHANGES`. Databricks now calls them Lakeflow Spark Declarative Pipelines, Declarative Automation Bundles and Auto CDC.

### What happens to one transaction

![One example transaction followed through five steps: received, checked in Bronze, enriched in Silver, deduplicated, measured in Gold, with a table of who can read which data](docs/diagrams/transaction-journey.png)

The birth date becomes an age. The street and ZIP code disappear. The card number stays in Silver, masked for everyone except data engineers. In Gold, a token replaces it: the same card always gives the same token, and nobody can go back to the number without the key.

## 3. Why these choices

### Scalability

| Choice | Why | Limit and proof needed |
|---|---|---|
| Three separate pipelines | Each layer can be sized, restarted and changed alone | Fixed at two workers today. Autoscaling needs a load test |
| Auto Loader | Work follows the new files, not the full history | Directory listing suits one file a day. For very many files, use file notifications |
| Distance computed with native Spark functions | No Python function called row by row | Compare on a larger volume |
| Tables partitioned by date | Queries on recent days read less data | At this volume, small partitions may cost more than they save. Liquid Clustering is to be compared |

**Where it stops.** This is daily analytics. Blocking a payment while it happens needs another path, with streaming and a scoring service.

### Robustness

| Choice | Why | Limit and proof needed |
|---|---|---|
| Quarantine with a reason | A rejected row can be explained and corrected | Rejected rows need an owner who reviews them |
| One row per transaction ID | A repeated row is not counted twice, and a correction in a later file replaces the first version | An old file sent again counts as the most recent |
| Gold recomputed in full | A correction in Silver reaches every indicator | Cost grows with history |
| Each layer waits for the previous one | No indicator computed on a failed load. Two retries, five minutes apart | Alert addresses are placeholders |
| Versioned buckets | A deleted or replaced file can be recovered | Recovery time must be tested |

### Cost

No cost is given, because none was measured. These are the levers present in the code.

| Choice | Why | Limit and proof needed |
|---|---|---|
| Daily run instead of always on | Compute is paid during the run only | Data is up to one day old |
| Spot machines with fallback on the shared cluster | Lower price, and the work continues if spot capacity disappears | An interruption makes the run longer |
| Cluster stops after 30 idle minutes | No payment for a forgotten cluster | A shorter delay may be enough |
| Raw files move to cheaper storage after 90 and 365 days | History is kept at a lower price | Reading archived files takes time and has a price |

### Optimisation

| Choice | Effect |
|---|---|
| Explicit schema | No time spent guessing types, and a stable contract |
| Automatic file optimisation in Delta | Fewer small files, faster reads |
| Incremental Bronze and Silver | Only new rows are processed |
| Indicators computed once in Gold | Dashboards do not repeat heavy calculations |

### Security and personal data

| Choice | Why | Limit and proof needed |
|---|---|---|
| Five personal fields dropped in Silver | Data that is absent cannot leak | Bronze and raw files still hold them, with restricted access |
| Token instead of the card number in Gold | The widest audience never has access to a table that holds the number | The key must be saved. A new key gives new tokens |
| Masks applied by the catalogue in Silver | The rule follows the table, not the dashboard | The pipeline identity must be in the engineers group, or it reads masked numbers |
| No password in delivery | Short-lived identities cannot be stolen from the settings | Trust rules to be created in each environment |
| Access by group | Rights follow the role | To be tested with real users of each group |

## 4. What I considered and did not choose

| Alternative | Why not here | When it is the better answer |
|---|---|---|
| Hand-written Spark jobs | Checks, dependencies and restarts must be built by hand | Very specific processing that declarative pipelines do not support |
| Always-on streaming | One file a day does not justify permanent compute | Events that arrive all day and decisions in minutes |
| Full history of each transaction (SCD Type 2) | Reports need the correct state, not each version | An audit that must show every change |
| Plain batch read of the folder | Reads all files at each run, and a table that is rewritten cannot feed Silver as a stream | A small folder that is fully replaced each time |

Full reasoning: [decision records](docs/decisions.md)

## 5. Possible extensions

| Extension | What it adds | Condition |
|---|---|---|
| File notifications | No folder listing | A large number of files |
| Fraud model | A score for each transaction, trained on Silver and tracked in MLflow | Enough recent labelled fraud, and a team that acts on the score |
| Streaming path | Alerts in minutes | A clear use for the alert and an on-call team |
| External token service | The card number leaves Silver too | A service to operate and its access policy |
| Serverless compute | No cluster to size | Cost and features compared on the same workload |

## 6. Honest status

| Question | Answer |
|---|---|
| Is it running? | No evidence of a run is stored in the repository. Workspace addresses are placeholders and the schedule is paused |
| Is it tested? | Offline, yes: the real pipeline files run on local Spark, and Terraform has its own tests. Run `make lint`, `make test-unit` and `make infra-test`. Not yet on a workspace |
| Can it go to production? | **Not yet.** The points below come first |

**Known limits, in order of priority**

| Point | Next step |
|---|---|
| Never run on a real workspace: the last checks need one | Deploy to Dev, run twice, and compare the row counts |
| Capacity and cost are unknown | Measure one month of history, then size the clusters |
| The erasure script has only run offline, and source files are rewritten by hand | Run the [procedure](governance/erasure_procedure.md) on Dev with a test card |
| Workspace addresses, alert addresses and cloud identifiers are placeholders | Fill them in for each environment |

## Go deeper

[Data flow](docs/data_flow.md) · [Decisions](docs/decisions.md) · [Data classification](governance/data_classification.md) · [Access rules](governance/grants.sql) · [Erasure procedure](governance/erasure_procedure.md) · [Infrastructure](infrastructure/README.md) · [Same project on Azure](https://github.com/DiasLab27/Enterprise-Azure-Databricks-Lakehouse-with-Auto-Loader-and-Medallion-Architecture)

Product names and logos belong to their owners and are used only to identify the technologies.
