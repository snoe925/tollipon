# Working on Tollipon

Start with [the roadmap](docs/roadmap.md). Read your task and the documents it names. Check the issue for an existing claim and record your host alias and branch before starting. Use one isolated checkout per task.

Follow the [one-way replication decision](docs/decisions/0001-one-way-replication.md). Keep the first full-scan test independent of checkpoint work. For incremental tasks, read the [checkpoint contract](docs/source-checkpoints.md) before coding.

Keep changes within scope. Report missing decisions in the issue with a concrete failing example. Never access production databases or commit credentials. Use disposable fixtures. Clean up only resources belonging to your run.

Submit a branch and PR linked to the issue. Include commands, results, host architecture, skipped checks and remaining risks. Preserve acceptance tests. An independent reviewer checks the diff and evidence before merge.

Any runner may execute a task. See [task format](docs/task-format.md) and [principles](docs/principles.md).

The [planning and review log](docs/planning-and-review.md) records responsibilities, decisions and review checkpoints. The planning lead maintains tasks and reviews changes; Grok owns implementation and code merges.
