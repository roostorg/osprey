# Operate

The Operate section contains tools for running bulk labeling jobs and reviewing their results. These operations can affect a large number of entities at once, so Osprey includes safeguards to help prevent unintended impact.

> [!WARNING]
> **File uploads** from the Bulk Actions page are still in development. To label from a query, use Bulk Edit Labels on the Query page.

## Bulk Actions

Bulk Actions let you apply a label to every entity matching the current query; useful when you've identified a clear pattern and want to act on many entities at once.

> [!WARNING]
> A false positive in a bulk action can label a large number of entities incorrectly. **Always review the entity count before confirming a job.**

### Starting a bulk action

Open **Bulk Edit Labels** from the entity dimension in the Query page. The drawer uses your current query, including any entity filter. After submission, use the returned task ID to monitor the job in **Bulk Job History**.

Query bulk labeling requires a configured labels provider and a running bulk-label sink. The sink shares the UI API's database and rules configuration. Run the sink in a separate terminal once the example Docker Compose stack is up.

```sh
docker compose exec osprey-ui-api uv run python3.11 -m osprey.worker.cli.sinks run-bulk-label-sink --no-pooled
```

The caller needs `CAN_BULK_LABEL`, unrestricted `CAN_VIEW_EVENTS_BY_ACTION`, `CAN_VIEW_EVENTS_BY_ENTITY` and `CAN_MUTATE_ENTITIES`, and `CAN_MUTATE_LABELS` for the chosen label. The sink reruns the query after submission.

![The Bulk Edit Labels form for roughly 9,800 entities matching a query, with label name, status, reason, and expiration fields](../images/bulk-label.png)

Before submitting, Osprey shows a count of how many unique entities will be labeled. Review this number carefully to understand the impact of your bulk action.

> For scripted or bulk labeling from the command line (e.g., importing label lists from external sources), see `apply-label` and `bulk-apply-label` in the [CLI Reference](../development/cli-reference.md#osprey-cli-apply-label).

Each labeling job takes:
- The label to apply and its status
- A reason (required for all labeling operations)
- An optional expiration

Standard bulk jobs are limited to 100,000 entities; the form has a checkbox to remove the limit for callers with `CAN_BULK_LABEL_WITH_NO_LIMIT`.

### Monitoring jobs

The Bulk Actions page shows a table of all jobs with their ID, status, progress percentage, the user who created them, and when they were created. Jobs that are still running show a cancel button.

The page polls for updates automatically; you don't need to refresh to see progress.

## Bulk Job History

The Bulk Job History page provides a detailed view of past bulk jobs.

![The empty Bulk Job History page: a task ID search field on the left and a Find Single Bulk Job panel on the right](../images/bulk-job-history.png)

The page has two columns:
- Recent bulk jobs with status, progress, and summary statistics; filterable by task ID
- Detailed view of a single job, including its full results and logs

To look up a specific job, enter its task ID in the search field. Each bulk job has a unique ID that's logged when the job is created.
