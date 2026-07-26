subdir=src/backend/commands
top_builddir=../../../..
include $(top_builddir)/src/Makefile.global

TARGETS=tablecmds resgroupcmds

include $(top_builddir)/src/backend/mock.mk

tablecmds.t: \
	$(MOCK_DIR)/backend/access/aocs/aocs_compaction_mock.o

resgroupcmds.t: $(MOCK_DIR)/backend/utils/fmgr/fmgr_mock.o
