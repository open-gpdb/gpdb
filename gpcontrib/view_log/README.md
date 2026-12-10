# view_log

The extension logs direct references to ordinary views during Greenplum query analysis in the session that loads it.

## Limitations
- **Master Only**: Logs are written only on the Coordinator/Master node.
- **Presence-based**: A view is logged if it appears in the query's Range Table (`RTE_RELATION`) during parse analysis. This means the view is logged even if the optimizer later removes it via partition pruning or constant folding, provided it was initially part of the logical plan.
- **No Execution Guarantee**: Logging occurs in `post_parse_analyze_hook`. It confirms the view was referenced, not necessarily that data was fetched from its underlying tables.

The journal at `pg_log/view.log` is tab-separated. Backslashes, tabs, and line breaks in names are escaped.

View names are schema-qualified with SQL identifier quoting where needed.
The user field records the connection user, including after `SET ROLE`.
Repeated executions of a prepared statement only produce new entries if the
statement is analyzed again.

## Installation

Load the extension in the current session:

```
LOAD '$libdir/view_log';
```
