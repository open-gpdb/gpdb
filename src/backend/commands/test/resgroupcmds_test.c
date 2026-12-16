#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
#include "cmockery.h"

#include "../resgroupcmds.c"
#include "utils/memutils.h"

/*
 * Helper: simulate running on the coordinator (dispatcher).
 */
static void
set_role_coordinator(void)
{
	GpIdentity.segindex = MASTER_CONTENT_ID;
}

/*
 * Helper: simulate running on a segment.
 */
static void
set_role_segment(void)
{
	GpIdentity.segindex = 0;
}

/*
 * NULL input must raise an ERROR.
 */
static void
test__getCpuSetByRole_null_input(void **state)
{
	PG_TRY();
	{
		getCpuSetByRole(NULL);
		fail_msg("expected ereport(ERROR) for NULL cpuset");
	}
	PG_CATCH();
	{
		FlushErrorState();
	}
	PG_END_TRY();
}

/*
 * cpuset without a separator: same value must be returned
 * regardless of the role.
 */
static void
test__getCpuSetByRole_no_separator(void **state)
{
	const char *input = "0-7";
	char *result;

	set_role_coordinator();
	result = getCpuSetByRole(input);
	assert_string_equal(result, "0-7");

	set_role_segment();
	result = getCpuSetByRole(input);
	assert_string_equal(result, "0-7");
}

/*
 * cpuset with a separator, called as coordinator:
 * must return the part BEFORE the ';'.
 */
static void
test__getCpuSetByRole_with_separator_as_coordinator(void **state)
{
	const char *input = "0-7;0-15";
	char *result;

	set_role_coordinator();
	result = getCpuSetByRole(input);
	assert_string_equal(result, "0-7");
}

/*
 * cpuset with a separator, called as segment:
 * must return the part AFTER the ';'.
 */
static void
test__getCpuSetByRole_with_separator_as_segment(void **state)
{
	const char *input = "0-7;0-15";
	char *result;

	set_role_segment();
	result = getCpuSetByRole(input);
	assert_string_equal(result, "0-15");
}

int
main(int argc, char *argv[])
{
	cmockery_parse_arguments(argc, argv);

	const UnitTest tests[] = {
		unit_test(test__getCpuSetByRole_null_input),
		unit_test(test__getCpuSetByRole_no_separator),
		unit_test(test__getCpuSetByRole_with_separator_as_coordinator),
		unit_test(test__getCpuSetByRole_with_separator_as_segment)
	};

	MemoryContextInit();

	return run_tests(tests);
}
