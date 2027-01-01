# Task format

Use Markdown with a metadata block between `---` delimiters. Include id, depends_on (task IDs that must merge before dispatch), capabilities (required host features), complexity and risk. The body defines scope, deliverables and observable checks. Keep runtime status in the issue.

The policy tasks starting at T018 use a JSON object in that block. Python workers can read it with `json.loads`. This preserves compatibility with the YAML front matter in T001–T017. Task metadata is internal to planning. Table owners define refresh choices [in Python](table-policies.md).

A dispatcher selects ready issues with merged dependencies and a matching host. Record the task ID, base commit, branch, host alias and claim time. Before retrying, check for an existing PR and ensure the old worker has stopped. Escalate after two failed attempts with logs stripped of secrets.

Each PR records exact commands for reproduction. Start with manual review. Route ambiguous specifications and destructive operations to the owner.
