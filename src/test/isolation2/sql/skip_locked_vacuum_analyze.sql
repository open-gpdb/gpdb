-- Scenario to test SKIP_LOCKED usage

1: create table tp(id integer) 
DISTRIBUTED by (id)
PARTITION by RANGE (id)
(START (1) END (1000) EVERY (100), DEFAULT PARTITION extra);
1: insert into tp select generate_series(1,550);
1: insert into tp select generate_series(640,660);
1: begin;
1: lock table tp_1_prt_3;

2: set statement_timeout = '30s';
2: vacuum SKIP_LOCKED tp;
2: select exists(select 1 from pg_stat_last_operation where objid = 'tp_1_prt_2'::regclass and staactionname = 'VACUUM') and not exists(select 1 from pg_stat_last_operation where objid = 'tp_1_prt_3'::regclass and staactionname = 'VACUUM') as skipped;
2: vacuum (FULL, SKIP_LOCKED) tp_1_prt_3;

1: rollback;

1: begin;
1: lock table tp_1_prt_3 in access share mode;
2: vacuum full skip_locked tp_1_prt_3;
2: select count(*) from pg_stat_last_operation where objid = 'tp_1_prt_3'::regclass and staactionname = 'VACUUM' and stasubtype = 'FULL';
2: vacuum skip_locked tp_1_prt_3;
2: select count(*) from pg_stat_last_operation where objid = 'tp_1_prt_3'::regclass and staactionname = 'VACUUM';
1: rollback;

2: vacuum full skip_locked tp_1_prt_3;
2: select count(*) from pg_stat_last_operation where objid = 'tp_1_prt_3'::regclass and staactionname = 'VACUUM' and stasubtype = 'FULL';

1: create table bitmap_vacuum_skip_locked (id integer) with (appendonly=false) distributed by (id);
1: create index on bitmap_vacuum_skip_locked using bitmap (id);
1: set gp_autostats_mode = none;
1: begin;
1: insert into bitmap_vacuum_skip_locked values (1);
2: vacuum skip_locked bitmap_vacuum_skip_locked;
2: select count(*) from pg_stat_last_operation where objid = 'bitmap_vacuum_skip_locked'::regclass and staactionname = 'VACUUM';
1: rollback;
1: drop table bitmap_vacuum_skip_locked;

1: analyze SKIP_LOCKED tp;

1: create extension gp_aux_catalog;
1: alter extension gp_aux_catalog update to '1.1';

1: begin;
1: lock table tp_1_prt_3;
2: analyze SKIP_LOCKED tp;
1: rollback;

2: vacuum (SKIP_LOCKED, ANALYZE) tp_1_prt_3;

1:drop table tp;
