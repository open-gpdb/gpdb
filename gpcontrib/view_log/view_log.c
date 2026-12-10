#include "postgres.h"

#include <sys/stat.h>
#include <unistd.h>

#include "access/htup_details.h"
#include "catalog/pg_class.h"
#include "catalog/pg_namespace.h"
#include "cdb/cdbvars.h"
#include "lib/stringinfo.h"
#include "libpq/libpq-be.h"
#include "nodes/nodeFuncs.h"
#include "parser/analyze.h"
#include "storage/fd.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/syscache.h"

PG_MODULE_MAGIC;

#define LOG_FILE_NAME "pg_log/view.log"

void _PG_init(void);

static post_parse_analyze_hook_type next_post_parse_analyze_hook = NULL;

static void log_views_from_rtable(Query *query);

static void
write_to_log(const char* str)
{
    int         f;
    size_t      len = strlen(str);
    const char *ptr = str;

    f = OpenTransientFile(LOG_FILE_NAME, O_WRONLY | O_APPEND | O_CREAT,
                          S_IRUSR | S_IWUSR);
    if (f < 0)
    {
        ereport(WARNING, (errcode_for_file_access(),
                errmsg("could not open file %s: %m", LOG_FILE_NAME)));
        return;
    }

    while (len > 0)
    {
        ssize_t written = write(f, ptr, len);

        if (written <= 0)
        {
            if (errno == EINTR)
                continue;
            ereport(WARNING, (errcode_for_file_access(),
                    errmsg("could not write to file %s: %m",
                           LOG_FILE_NAME)));
            CloseTransientFile(f);
            return;
        }
        ptr    += written;
        len    -= written;
    }

    CloseTransientFile(f);
}

static void
append_log_field(StringInfo line, const char *value)
{
    for (; *value; value++)
    {
        switch (*value)
        {
            case '\\':
                appendStringInfoString(line, "\\\\");
                break;
            case '\t':
                appendStringInfoString(line, "\\t");
                break;
            case '\n':
                appendStringInfoString(line, "\\n");
                break;
            case '\r':
                appendStringInfoString(line, "\\r");
                break;
            default:
                appendStringInfoChar(line, *value);
                break;
        }
    }
}

static bool
find_sublink_walker(Node *node, void *context)
{
    if (node == NULL)
        return false;

    if (IsA(node, Query))
    {
        log_views_from_rtable((Query *) node);
        return false;
    }

    return expression_tree_walker(node, find_sublink_walker, context);
}

static void
log_views_from_rtable(Query *query)
{
    ListCell   *lc;

    foreach(lc, query->rtable)
    {
        RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

        if (rte->rtekind == RTE_SUBQUERY)
        {
            log_views_from_rtable(rte->subquery);
            continue;
        }

        if (rte->rtekind == RTE_RELATION)
        {
            HeapTuple       tp;
            Form_pg_class   classtuple;

            tp = SearchSysCache1(RELOID, ObjectIdGetDatum(rte->relid));
            if (!HeapTupleIsValid(tp))
                continue;

            classtuple = (Form_pg_class) GETSTRUCT(tp);

            if (classtuple->relkind == RELKIND_VIEW)
            {
                /*
                 * Log line format:
                 *
                 *   YYYY-MM-DD HH:MM:SS.ffffff TZ \t user \t con<session_id> \t schema.viewname \n
                 *
                 * Identifiers are quoted as needed before escaping TSV fields.
                 */
                StringInfoData line;
                struct timeval tv;
                pg_time_t   stamp_time;
                struct pg_tm *local_time;
                char        date[32];
                char        zone[64];
                HeapTuple   nspTuple;
                char        nspNameBuf[NAMEDATALEN];
                const char *nspName;
                char        *qualified_name;

                gettimeofday(&tv, NULL);
                stamp_time = (pg_time_t) tv.tv_sec;
                local_time = pg_localtime(&stamp_time, log_timezone);
                pg_strftime(date, sizeof(date), "%Y-%m-%d %H:%M:%S", local_time);
                pg_strftime(zone, sizeof(zone), "%Z", local_time);

                initStringInfo(&line);
                appendStringInfo(&line, "%s.%06d %s\t", date, (int) tv.tv_usec, zone);
                append_log_field(&line, MyProcPort->user_name);
                appendStringInfo(&line, "\tcon%d\t", gp_session_id);

                nspTuple = SearchSysCache1(NAMESPACEOID,
                        ObjectIdGetDatum(classtuple->relnamespace));
                if (HeapTupleIsValid(nspTuple))
                {
                    strlcpy(nspNameBuf,
                            NameStr(((Form_pg_namespace) GETSTRUCT(nspTuple))->nspname),
                            sizeof(nspNameBuf));
                    ReleaseSysCache(nspTuple);
                    nspName = nspNameBuf;
                }
                else
                    nspName = "unknown";

                qualified_name = quote_qualified_identifier(nspName,
                                                            NameStr(classtuple->relname));
                append_log_field(&line, qualified_name);
                pfree(qualified_name);
                appendStringInfoChar(&line, '\n');

                write_to_log(line.data);
                pfree(line.data);
            }
            ReleaseSysCache(tp);
            continue;
        }

        if (rte->rtekind == RTE_TABLEFUNCTION)
            find_sublink_walker((Node *) rte->subquery, NULL);

        if (rte->rtekind == RTE_FUNCTION || rte->rtekind == RTE_TABLEFUNCTION)
            find_sublink_walker((Node *) rte->functions, NULL);
        else if (rte->rtekind == RTE_VALUES)
            find_sublink_walker((Node *) rte->values_lists, NULL);
    }

    find_sublink_walker((Node *) query->targetList, NULL);
    find_sublink_walker((Node *) query->returningList, NULL);
    find_sublink_walker((Node *) query->windowClause, NULL);
    if (query->jointree)
        find_sublink_walker((Node *) query->jointree, NULL);
    find_sublink_walker((Node *) query->havingQual, NULL);
    find_sublink_walker((Node *) query->limitCount, NULL);
    find_sublink_walker((Node *) query->limitOffset, NULL);

    foreach(lc, query->cteList)
    {
        CommonTableExpr *cte = (CommonTableExpr *) lfirst(lc);
        if (cte->ctequery && IsA(cte->ctequery, Query))
            log_views_from_rtable((Query *) cte->ctequery);
    }
}

static void
view_log_post_parse_analyze_hook(ParseState *pstate, Query *query)
{
    Query *contained_query = query->utilityStmt
        ? UtilityContainsQuery(query->utilityStmt)
        : NULL;

    log_views_from_rtable(contained_query ? contained_query : query);

    if (next_post_parse_analyze_hook)
        (*next_post_parse_analyze_hook)(pstate, query);
}

void
_PG_init(void)
{
    if (Gp_role == GP_ROLE_EXECUTE)
        return;

    next_post_parse_analyze_hook = post_parse_analyze_hook;
    post_parse_analyze_hook = view_log_post_parse_analyze_hook;
}
