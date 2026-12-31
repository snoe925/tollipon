# Task format

Use Markdown with YAML front matter. Include id, depends_on (merged task IDs), capabilities (required host features), complexity and risk. The body defines scope, deliverables and observable checks. Keep runtime status in the issue.

A dispatcher selects ready issues with merged dependencies and a matching host. Record the task ID, base commit, branch, host alias and claim time. Before retrying, check for an existing PR and ensure the old worker has stopped. Escalate after two failed attempts with logs stripped of secrets.

Each PR records exact commands for reproduction. Start with manual review. Route ambiguous specifications and destructive operations to the owner.
