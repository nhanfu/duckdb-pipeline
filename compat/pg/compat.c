/*
 * duck_compat: Postgres keeps the catalog, the protocol and the locks; the rows of every
 * table of a managed database live in a DuckDB file of that database.
 *
 * This file holds what runs inside Postgres for the database lifecycle:
 *   - the GUCs duckpg.databases, duckpg.data_dir and duckpg.memory_limit;
 *   - a launcher that starts one worker for each managed database, stops the worker of a
 *     database that was dropped and removes its files;
 *   - the worker, which opens <data_dir>/<database oid>/db.duckdb and serves it on the SQL
 *     endpoint <data_dir>/<database oid>/db.duckdb.sock (compat/zig/worker.zig);
 *   - CREATE DATABASE ... TEMPLATE <managed database>, which copies the template's DuckDB file;
 *   - replication (duckpg.log = on): the worker of each database keeps a log of the commits
 *     of its DuckDB file (src/common/wlog.zig), and on a hot standby it copies the primary's
 *     file and follows that log (replica.zig) instead of opening the file read-write. The
 *     standby reaches the primary through the functions in schema duckpg of the postgres
 *     database (repl.c), which the launcher creates there.
 *
 * Workers do not connect to their database, so DROP DATABASE and CREATE DATABASE ... TEMPLATE
 * never wait for them.
 */
#include "postgres.h"
#include "compat.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "access/genam.h"
#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "access/xlogrecovery.h"
#include "catalog/namespace.h"
#include "catalog/pg_class.h"
#include "catalog/pg_database.h"
#include "utils/lsyscache.h"
#include "commands/dbcommands.h"
#include "commands/defrem.h"
#include "nodes/parsenodes.h"
#include "parser/parse_node.h"
#include "pgstat.h"
#include "port/pg_bswap.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/fd.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/pmsignal.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/un.h>
#include <unistd.h>

PG_MODULE_MAGIC;

PGDLLEXPORT void duckpg_launcher_main(Datum arg);
PGDLLEXPORT void duckpg_worker_main(Datum arg);

/* compat/zig/worker.zig (Options there has the same layout) */
typedef struct DuckpgWorkerOptions
{
	const char *dir;
	const char *memory_limit;
	int			(*should_stop) (void);
	int			(*in_recovery) (void);
	uint64		system_id;
	uint32		dboid;
	int32		log;			/* duckpg.log */
	int32		standby;		/* the server was in recovery when the worker started */
	int32		sync_replicas;
	const char *dbname;
	const char *primary_conninfo;
	int32		sync_timeout_ms;
	int			(*sync_replicas_now) (void);	/* duckpg.sync_replicas after the last reload */
} DuckpgWorkerOptions;

extern int	duckpg_worker_run(const DuckpgWorkerOptions *opts);

static char *duckpg_databases = NULL;
static char *duckpg_data_dir_setting = NULL;
static char *duckpg_memory_limit = NULL;
static bool duckpg_log = false;
static char *duckpg_primary_conninfo = NULL;
static int	duckpg_sync_replicas = 0;
static int	duckpg_sync_timeout = 0;

/* Seconds a database's worker waits after a failed start before the launcher tries again. */
#define DUCKPG_RETRY_SECONDS 5
/* An orphan directory (no database has its oid) is removed only when it is this old, so a
 * CREATE DATABASE that has not committed yet keeps its copy. */
#define DUCKPG_ORPHAN_SECONDS 600

typedef struct DuckpgSlot
{
	Oid			dboid;
	pid_t		pid;
	uint64		generation;		/* when the worker started; changes at each start */
} DuckpgSlot;

typedef struct DuckpgShared
{
	LWLock	   *lock;
	pid_t		launcher_pid;
	/* duckpg.sync_replicas as the launcher last read it; workers ignore SIGHUP */
	pg_atomic_uint32 sync_replicas;
	int			nslots;
	DuckpgSlot	slots[FLEXIBLE_ARRAY_MEMBER];
} DuckpgShared;

static DuckpgShared *duckpg_shared = NULL;
static shmem_request_hook_type prev_shmem_request_hook = NULL;
static shmem_startup_hook_type prev_shmem_startup_hook = NULL;
static ProcessUtility_hook_type prev_ProcessUtility = NULL;

static volatile sig_atomic_t duckpg_stop = 0;

/* ---------------------------------------------------------------- settings and paths */

bool
duckpg_log_on(void)
{
	return duckpg_log && !RecoveryInProgress();
}

/* A hot standby whose workers follow the primary's log. */
static bool
duckpg_follows_primary(void)
{
	return duckpg_log && duckpg_primary_conninfo != NULL && duckpg_primary_conninfo[0] != '\0';
}

const char *
duckpg_data_dir(void)
{
	static char buf[MAXPGPATH];

	if (duckpg_data_dir_setting != NULL && duckpg_data_dir_setting[0] != '\0')
		return duckpg_data_dir_setting;
	snprintf(buf, sizeof buf, "%s/duckpg", DataDir);
	return buf;
}

void
duckpg_db_dir(Oid dboid, char *out, size_t n)
{
	snprintf(out, n, "%s/%u", duckpg_data_dir(), dboid);
}

/*
 * True when duck_compat keeps the rows of database `name` in DuckDB: every database but
 * postgres, template0 and template1 when duckpg.databases is '*', or the databases it lists
 * (comma separated).
 */
bool
duckpg_managed(const char *name)
{
	const char *p;
	size_t		len = strlen(name);

	if (strcmp(name, "postgres") == 0 || strcmp(name, "template0") == 0 || strcmp(name, "template1") == 0)
		return false;
	if (duckpg_databases == NULL)
		return false;
	p = duckpg_databases;
	for (;;)
	{
		const char *end;
		const char *a;
		const char *b;

		while (*p == ' ' || *p == '\t')
			p++;
		end = strchr(p, ',');
		if (end == NULL)
			end = p + strlen(p);
		a = p;
		b = end;
		while (b > a && (b[-1] == ' ' || b[-1] == '\t'))
			b--;
		if (b - a == 1 && *a == '*')
			return true;
		if ((size_t) (b - a) == len && strncmp(a, name, len) == 0)
			return true;
		if (*end == '\0')
			return false;
		p = end + 1;
	}
}

static bool
duckpg_check_databases(char **newval, void **extra, GucSource source)
{
	const char *p;

	for (p = *newval; *p; p++)
		if (*p == '"' || *p == '\'')
		{
			GUC_check_errdetail("List database names separated by commas, without quotes.");
			return false;
		}
	return true;
}

static bool
duckpg_mkdir(const char *path)
{
	if (mkdir(path, S_IRWXU) == 0 || errno == EEXIST)
		return true;
	ereport(LOG, (errcode_for_file_access(), errmsg("duckpg: cannot create directory \"%s\": %m", path)));
	return false;
}

/* Removes a database directory and the files in it (DuckDB keeps a .tmp directory inside). */
static void
duckpg_remove_dir(const char *path)
{
	if (!rmtree(path, true))
		ereport(LOG, (errmsg("duckpg: cannot remove \"%s\" completely", path)));
}

/* ---------------------------------------------------------------- shared memory */

static Size
duckpg_shmem_size(void)
{
	return add_size(offsetof(DuckpgShared, slots), mul_size(max_worker_processes, sizeof(DuckpgSlot)));
}

static void
duckpg_shmem_request(void)
{
	if (prev_shmem_request_hook)
		prev_shmem_request_hook();
	RequestAddinShmemSpace(duckpg_shmem_size());
	RequestNamedLWLockTranche("duckpg", 1);
}

static void
duckpg_shmem_startup(void)
{
	bool		found;

	if (prev_shmem_startup_hook)
		prev_shmem_startup_hook();
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	duckpg_shared = ShmemInitStruct("duckpg", duckpg_shmem_size(), &found);
	if (!found)
	{
		memset(duckpg_shared, 0, duckpg_shmem_size());
		duckpg_shared->lock = &(GetNamedLWLockTranche("duckpg"))->lock;
		duckpg_shared->nslots = max_worker_processes;
		pg_atomic_init_u32(&duckpg_shared->sync_replicas, (uint32) duckpg_sync_replicas);
	}
	LWLockRelease(AddinShmemInitLock);
}

static bool
duckpg_pid_alive(pid_t pid)
{
	return pid > 0 && (kill(pid, 0) == 0 || errno == EPERM);
}

/* The pid of the worker that serves `dboid`, or 0. */
static pid_t
duckpg_worker_pid(Oid dboid)
{
	pid_t		pid = 0;
	int			i;

	LWLockAcquire(duckpg_shared->lock, LW_SHARED);
	for (i = 0; i < duckpg_shared->nslots; i++)
		if (duckpg_shared->slots[i].dboid == dboid && duckpg_pid_alive(duckpg_shared->slots[i].pid))
		{
			pid = duckpg_shared->slots[i].pid;
			break;
		}
	LWLockRelease(duckpg_shared->lock);
	return pid;
}

uint64
duckpg_worker_generation(Oid dboid)
{
	uint64		gen = 0;
	int			i;

	if (duckpg_shared == NULL)
		return 0;
	LWLockAcquire(duckpg_shared->lock, LW_SHARED);
	for (i = 0; i < duckpg_shared->nslots; i++)
		if (duckpg_shared->slots[i].dboid == dboid && duckpg_pid_alive(duckpg_shared->slots[i].pid))
		{
			gen = duckpg_shared->slots[i].generation;
			break;
		}
	LWLockRelease(duckpg_shared->lock);
	return gen;
}

/* ---------------------------------------------------------------- worker */

static Oid	duckpg_my_dboid = InvalidOid;

static void
duckpg_on_term(SIGNAL_ARGS)
{
	int			save_errno = errno;

	duckpg_stop = 1;
	SetLatch(MyLatch);
	errno = save_errno;
}

static int
duckpg_should_stop(void)
{
	return duckpg_stop || !PostmasterIsAlive();
}

/* Read from the endpoint's threads while a commit waits for its standbys. */
static int
duckpg_sync_replicas_now(void)
{
	return (int) pg_atomic_read_u32(&duckpg_shared->sync_replicas);
}

static int
duckpg_in_recovery(void)
{
	return GetRecoveryState() != RECOVERY_STATE_DONE;
}

static void
duckpg_release_slot(int code, Datum arg)
{
	int			i;

	if (duckpg_shared == NULL)
		return;
	LWLockAcquire(duckpg_shared->lock, LW_EXCLUSIVE);
	for (i = 0; i < duckpg_shared->nslots; i++)
		if (duckpg_shared->slots[i].pid == MyProcPid)
		{
			duckpg_shared->slots[i].pid = 0;
			duckpg_shared->slots[i].dboid = InvalidOid;
		}
	LWLockRelease(duckpg_shared->lock);
}

/* Takes a slot for `dboid`; false when another live worker already serves it. */
static bool
duckpg_claim_slot(Oid dboid)
{
	int			i;
	int			free_slot = -1;

	LWLockAcquire(duckpg_shared->lock, LW_EXCLUSIVE);
	for (i = 0; i < duckpg_shared->nslots; i++)
	{
		DuckpgSlot *s = &duckpg_shared->slots[i];

		if (s->dboid == dboid && s->pid != MyProcPid && duckpg_pid_alive(s->pid))
		{
			LWLockRelease(duckpg_shared->lock);
			return false;
		}
		if (free_slot < 0 && (s->pid == 0 || !duckpg_pid_alive(s->pid)))
			free_slot = i;
	}
	if (free_slot < 0)
	{
		LWLockRelease(duckpg_shared->lock);
		return false;
	}
	duckpg_shared->slots[free_slot].dboid = dboid;
	duckpg_shared->slots[free_slot].pid = MyProcPid;
	duckpg_shared->slots[free_slot].generation = (uint64) GetCurrentTimestamp();
	LWLockRelease(duckpg_shared->lock);
	return true;
}

void
duckpg_worker_main(Datum arg)
{
	Oid			dboid = DatumGetObjectId(arg);
	char		dir[MAXPGPATH];
	int			rc;

	duckpg_my_dboid = dboid;
	pqsignal(SIGTERM, duckpg_on_term);
	pqsignal(SIGHUP, SIG_IGN);
	BackgroundWorkerUnblockSignals();

	if (!duckpg_claim_slot(dboid))
	{
		ereport(LOG, (errmsg("duckpg: database %u already has a worker", dboid)));
		proc_exit(0);
	}
	before_shmem_exit(duckpg_release_slot, (Datum) 0);

	duckpg_db_dir(dboid, dir, sizeof dir);
	if (!duckpg_mkdir(duckpg_data_dir()) || !duckpg_mkdir(dir))
		proc_exit(1);
	{
		DuckpgWorkerOptions o;

		memset(&o, 0, sizeof o);
		o.dir = dir;
		o.memory_limit = duckpg_memory_limit;
		o.should_stop = duckpg_should_stop;
		o.in_recovery = duckpg_in_recovery;
		o.system_id = GetSystemIdentifier();
		o.dboid = dboid;
		o.log = duckpg_log;
		o.standby = duckpg_in_recovery();
		o.sync_replicas = duckpg_sync_replicas;
		o.dbname = MyBgworkerEntry->bgw_extra;
		o.primary_conninfo = duckpg_primary_conninfo ? duckpg_primary_conninfo : "";
		o.sync_timeout_ms = duckpg_sync_timeout;
		o.sync_replicas_now = duckpg_sync_replicas_now;
		if (o.standby && !duckpg_follows_primary())
		{
			/* The launcher starts none in recovery then; one started before is not needed. */
			ereport(LOG, (errmsg("duckpg: database \"%s\" waits for the end of recovery", MyBgworkerEntry->bgw_extra)));
			proc_exit(1);
		}
		ereport(LOG, (errmsg("duckpg: serving database \"%s\" from %s/db.duckdb%s", MyBgworkerEntry->bgw_extra, dir,
							 o.standby ? " as a replica of the primary" : duckpg_log ? " with its replication log" : "")));
		rc = duckpg_worker_run(&o);
	}
	proc_exit(rc == 0 ? 0 : 1);
}

/* ---------------------------------------------------------------- launcher */

typedef struct DuckpgDb
{
	Oid			oid;
	char		name[NAMEDATALEN];
} DuckpgDb;

typedef struct DuckpgKnown
{
	Oid			oid;
	TimestampTz last_start;
	bool		live;			/* seen in pg_database at the last scan */
} DuckpgKnown;

static DuckpgKnown *known = NULL;
static int	nknown = 0;
static int	known_cap = 0;

static DuckpgKnown *
duckpg_known(Oid oid, bool add)
{
	int			i;

	for (i = 0; i < nknown; i++)
		if (known[i].oid == oid)
			return &known[i];
	if (!add)
		return NULL;
	if (nknown == known_cap)
	{
		known_cap = known_cap == 0 ? 16 : known_cap * 2;
		known = known == NULL ? MemoryContextAlloc(TopMemoryContext, known_cap * sizeof(DuckpgKnown)) : repalloc(known, known_cap * sizeof(DuckpgKnown));
	}
	memset(&known[nknown], 0, sizeof(DuckpgKnown));
	known[nknown].oid = oid;
	return &known[nknown++];
}

/* The databases that allow connections and are not being dropped, copied into `ctx`. */
static List *
duckpg_list_databases(MemoryContext ctx)
{
	List	   *out = NIL;
	Relation	rel;
	TableScanDesc scan;
	HeapTuple	tup;

	StartTransactionCommand();
	(void) GetTransactionSnapshot();
	rel = table_open(DatabaseRelationId, AccessShareLock);
	scan = table_beginscan_catalog(rel, 0, NULL);
	while (HeapTupleIsValid(tup = heap_getnext(scan, ForwardScanDirection)))
	{
		Form_pg_database f = (Form_pg_database) GETSTRUCT(tup);
		MemoryContext old;
		DuckpgDb   *d;

		if (database_is_invalid_form(f))
			continue;
		old = MemoryContextSwitchTo(ctx);
		d = palloc(sizeof(DuckpgDb));
		d->oid = f->oid;
		strlcpy(d->name, NameStr(f->datname), NAMEDATALEN);
		out = lappend(out, d);
		MemoryContextSwitchTo(old);
	}
	table_endscan(scan);
	table_close(rel, AccessShareLock);
	CommitTransactionCommand();
	return out;
}

static void
duckpg_start_worker(const DuckpgDb *d)
{
	BackgroundWorker w;
	BackgroundWorkerHandle *h;

	memset(&w, 0, sizeof w);
	snprintf(w.bgw_name, BGW_MAXLEN, "duckpg worker %s", d->name);
	snprintf(w.bgw_type, BGW_MAXLEN, "duckpg worker");
	w.bgw_flags = BGWORKER_SHMEM_ACCESS;
	w.bgw_start_time = BgWorkerStart_ConsistentState;
	w.bgw_restart_time = BGW_NEVER_RESTART;
	snprintf(w.bgw_library_name, BGW_MAXLEN, "duck_compat");
	snprintf(w.bgw_function_name, BGW_MAXLEN, "duckpg_worker_main");
	w.bgw_main_arg = ObjectIdGetDatum(d->oid);
	strlcpy(w.bgw_extra, d->name, BGW_EXTRALEN);
	w.bgw_notify_pid = 0;
	if (!RegisterDynamicBackgroundWorker(&w, &h))
		ereport(WARNING, (errmsg("duckpg: cannot start a worker for database \"%s\"", d->name),
						  errhint("Raise max_worker_processes: each database that duck_compat manages needs one worker.")));
}

/* Asks the worker of `dboid` to stop and waits up to 30 s for it to exit. */
static void
duckpg_stop_worker(Oid dboid)
{
	pid_t		pid = duckpg_worker_pid(dboid);
	int			i;

	if (pid == 0)
		return;
	kill(pid, SIGTERM);
	for (i = 0; i < 300 && duckpg_worker_pid(dboid) != 0; i++)
	{
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 100L, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
	}
}

static bool
duckpg_listed(List *dbs, Oid oid)
{
	ListCell   *lc;

	foreach(lc, dbs)
		if (((DuckpgDb *) lfirst(lc))->oid == oid)
			return true;
	return false;
}

/* Directories under the data directory named by an oid that no database has. */
static void
duckpg_remove_orphans(List *dbs)
{
	DIR		   *d = AllocateDir(duckpg_data_dir());
	struct dirent *de;
	time_t		now = time(NULL);

	if (d == NULL)
		return;
	while ((de = ReadDir(d, duckpg_data_dir())) != NULL)
	{
		char		path[MAXPGPATH];
		struct stat st;
		char	   *end;
		unsigned long v;
		bool		copy = strncmp(de->d_name, "copy-", 5) == 0;

		if (de->d_name[0] == '.')
			continue;
		v = strtoul(de->d_name, &end, 10);
		if (!copy && (*end != '\0' || end == de->d_name))
			continue;
		if (!copy && duckpg_listed(dbs, (Oid) v))
			continue;
		snprintf(path, sizeof path, "%s/%s", duckpg_data_dir(), de->d_name);
		if (stat(path, &st) != 0 || !S_ISDIR(st.st_mode) || now - st.st_mtime < DUCKPG_ORPHAN_SECONDS)
			continue;
		if (!copy && duckpg_worker_pid((Oid) v) != 0)
			continue;
		ereport(LOG, (errmsg("duckpg: removing \"%s\", which belongs to no database", path)));
		duckpg_remove_dir(path);
	}
	FreeDir(d);
}

static void
duckpg_launcher_scan(MemoryContext ctx, bool first)
{
	List	   *dbs = duckpg_list_databases(ctx);
	ListCell   *lc;
	int			i;
	TimestampTz now = GetCurrentTimestamp();
	/* In recovery only a standby that follows the primary's log serves its databases. */
	bool		start = !RecoveryInProgress() || duckpg_follows_primary();

	if (duckpg_log && !RecoveryInProgress())
		duckpg_install_repl_functions();
	for (i = 0; i < nknown; i++)
		known[i].live = false;
	foreach(lc, dbs)
	{
		DuckpgDb   *d = lfirst(lc);
		DuckpgKnown *k = duckpg_known(d->oid, true);

		k->live = true;
		if (!duckpg_managed(d->name))
		{
			if (duckpg_worker_pid(d->oid) != 0)
			{
				ereport(LOG, (errmsg("duckpg: database \"%s\" is no longer in duckpg.databases; stopping its worker", d->name)));
				duckpg_stop_worker(d->oid);
			}
			continue;
		}
		if (duckpg_worker_pid(d->oid) != 0 || !start)
			continue;
		if (k->last_start != 0 && !TimestampDifferenceExceeds(k->last_start, now, DUCKPG_RETRY_SECONDS * 1000))
			continue;
		k->last_start = now;
		duckpg_start_worker(d);
	}
	/* A database seen before and gone now was dropped: stop its worker and remove its files. */
	for (i = 0; i < nknown;)
	{
		char		dir[MAXPGPATH];

		if (known[i].live)
		{
			i++;
			continue;
		}
		duckpg_stop_worker(known[i].oid);
		duckpg_db_dir(known[i].oid, dir, sizeof dir);
		if (access(dir, F_OK) == 0)
		{
			ereport(LOG, (errmsg("duckpg: database %u was dropped; removing \"%s\"", known[i].oid, dir)));
			duckpg_remove_dir(dir);
		}
		known[i] = known[--nknown];
	}
	if (first)
		duckpg_remove_orphans(dbs);
	MemoryContextReset(ctx);
}

void
duckpg_launcher_main(Datum arg)
{
	MemoryContext ctx;
	bool		first = true;

	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();
	/* With duckpg.log on it creates the replication functions in the postgres database. */
	BackgroundWorkerInitializeConnection(duckpg_log ? "postgres" : NULL, NULL, 0);
	pgstat_report_appname("duckpg launcher");

	LWLockAcquire(duckpg_shared->lock, LW_EXCLUSIVE);
	duckpg_shared->launcher_pid = MyProcPid;
	LWLockRelease(duckpg_shared->lock);
	pg_atomic_write_u32(&duckpg_shared->sync_replicas, (uint32) duckpg_sync_replicas);

	(void) duckpg_mkdir(duckpg_data_dir());
	ctx = AllocSetContextCreate(TopMemoryContext, "duckpg launcher", ALLOCSET_DEFAULT_SIZES);
	for (;;)
	{
		CHECK_FOR_INTERRUPTS();
		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
			pg_atomic_write_u32(&duckpg_shared->sync_replicas, (uint32) duckpg_sync_replicas);
		}
		duckpg_launcher_scan(ctx, first);
		first = false;
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 1000L, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
	}
}

/* Wakes the launcher so it notices a new or dropped database without waiting a second. */
static void
duckpg_wake_launcher(void)
{
	pid_t		pid;

	if (duckpg_shared == NULL)
		return;
	LWLockAcquire(duckpg_shared->lock, LW_SHARED);
	pid = duckpg_shared->launcher_pid;
	LWLockRelease(duckpg_shared->lock);
	if (duckpg_pid_alive(pid))
		kill(pid, SIGUSR1);
}

/* ---------------------------------------------------------------- CREATE DATABASE ... TEMPLATE */

static void
duckpg_copy_file(const char *from, const char *to)
{
	char		buf[65536];
	int			in;
	int			out;
	ssize_t		n;

	in = OpenTransientFile(from, O_RDONLY | PG_BINARY);
	if (in < 0)
	{
		if (errno == ENOENT)
			return;
		ereport(ERROR, (errcode_for_file_access(), errmsg("duckpg: cannot open \"%s\": %m", from)));
	}
	out = OpenTransientFile(to, O_WRONLY | O_CREAT | O_EXCL | PG_BINARY);
	if (out < 0)
		ereport(ERROR, (errcode_for_file_access(), errmsg("duckpg: cannot create \"%s\": %m", to)));
	while ((n = read(in, buf, sizeof buf)) > 0)
	{
		CHECK_FOR_INTERRUPTS();
		if (write(out, buf, n) != n)
			ereport(ERROR, (errcode_for_file_access(), errmsg("duckpg: cannot write \"%s\": %m", to)));
	}
	if (n < 0)
		ereport(ERROR, (errcode_for_file_access(), errmsg("duckpg: cannot read \"%s\": %m", from)));
	if (pg_fsync(out) != 0)
		ereport(ERROR, (errcode_for_file_access(), errmsg("duckpg: cannot fsync \"%s\": %m", to)));
	CloseTransientFile(out);
	CloseTransientFile(in);
}

static const char *
duckpg_template_name(CreatedbStmt *stmt)
{
	ListCell   *lc;

	foreach(lc, stmt->options)
	{
		DefElem    *opt = lfirst(lc);

		if (strcmp(opt->defname, "template") == 0 && opt->arg != NULL)
			return defGetString(opt);
	}
	return NULL;
}

/*
 * Copies the DuckDB file of the template into <data_dir>/copy-<pid>-<n> and returns that
 * directory, or NULL when the template keeps no DuckDB file. Postgres refuses CREATE DATABASE
 * while anyone is connected to the template, so nothing writes to it during the copy.
 */
static char *
duckpg_copy_template(const char *template_name)
{
	static int	seq = 0;
	Oid			src = get_database_oid(template_name, true);
	char		src_dir[MAXPGPATH];
	char		from[MAXPGPATH];
	char		to[MAXPGPATH];
	char	   *tmp;

	if (!OidIsValid(src) || !duckpg_managed(template_name))
		return NULL;
	duckpg_db_dir(src, src_dir, sizeof src_dir);
	snprintf(from, sizeof from, "%s/db.duckdb", src_dir);
	if (access(from, F_OK) != 0)
		return NULL;
	/* A running worker writes its WAL into the file first, so the copy needs only the file. */
	{
		DuckpgConn	conn = {-1, InvalidOid, NULL};

		if (duckpg_conn_open(&conn, src, 0))
		{
			PG_TRY();
			{
				(void) duckpg_conn_exec(&conn, "CHECKPOINT");
			}
			PG_FINALLY();
			{
				duckpg_conn_close(&conn);
			}
			PG_END_TRY();
		}
	}
	tmp = psprintf("%s/copy-%d-%d", duckpg_data_dir(), MyProcPid, ++seq);
	if (mkdir(tmp, S_IRWXU) != 0)
		ereport(ERROR, (errcode_for_file_access(), errmsg("duckpg: cannot create directory \"%s\": %m", tmp)));
	PG_TRY();
	{
		snprintf(to, sizeof to, "%s/db.duckdb", tmp);
		duckpg_copy_file(from, to);
		snprintf(from, sizeof from, "%s/db.duckdb.wal", src_dir);
		snprintf(to, sizeof to, "%s/db.duckdb.wal", tmp);
		duckpg_copy_file(from, to);
	}
	PG_CATCH();
	{
		(void) rmtree(tmp, true);
		PG_RE_THROW();
	}
	PG_END_TRY();
	return tmp;
}

static void
duckpg_ProcessUtility(PlannedStmt *pstmt, const char *queryString, bool readOnlyTree,
					  ProcessUtilityContext context, ParamListInfo params,
					  QueryEnvironment *queryEnv, DestReceiver *dest, QueryCompletion *qc)
{
	Node	   *parsetree = pstmt->utilityStmt;
	char	   *copy_dir = NULL;
	CreatedbStmt *createdb = NULL;
	List	   *truncate_targets = NIL;
	CreateTableAsStmt *ctas_stmt = NULL;
	Oid			ctas_nsp = InvalidOid;

	if (IsA(parsetree, CreatedbStmt))
	{
		const char *template_name;

		createdb = (CreatedbStmt *) parsetree;
		template_name = duckpg_template_name(createdb);
		if (template_name != NULL && duckpg_managed(createdb->dbname))
			copy_dir = duckpg_copy_template(template_name);
	}

	/* COPY FROM into a compat table writes to DuckDB. */
	if (IsA(parsetree, CopyStmt) && duckpg_managed(get_database_name(MyDatabaseId)))
	{
		ParseState *pstate = make_parsestate(NULL);
		uint64		processed = 0;
		bool		done;

		pstate->p_sourcetext = queryString;
		pstate->p_queryEnv = queryEnv;
		done = duckpg_copy_from(pstate, (CopyStmt *) parsetree, &processed);
		free_parsestate(pstate);
		if (done)
		{
			if (qc)
				SetQueryCompletion(qc, CMDTAG_COPY, processed);
			return;
		}
	}
	/* COPY a compat table TO reads its rows from DuckDB, through a query. */
	if (IsA(parsetree, CopyStmt) && duckpg_managed(get_database_name(MyDatabaseId)))
	{
		CopyStmt   *to = duckpg_copy_to_stmt((CopyStmt *) parsetree);

		if (to != NULL)
		{
			PlannedStmt *p = copyObject(pstmt);

			p->utilityStmt = (Node *) to;
			pstmt = p;
			parsetree = (Node *) to;
			readOnlyTree = false;
		}
	}
	if (IsA(parsetree, TruncateStmt) && duckpg_managed(get_database_name(MyDatabaseId)))
		truncate_targets = duckpg_truncate_targets((TruncateStmt *) parsetree);

	/*
	 * CREATE TABLE ... AS and SELECT ... INTO would write the rows to the new table's heap: the
	 * table is created WITH NO DATA, and the rows go to DuckDB after (duckpg_ctas_fill).
	 */
	if (IsA(parsetree, CreateTableAsStmt) && duckpg_managed(get_database_name(MyDatabaseId)))
	{
		CreateTableAsStmt *ctas = (CreateTableAsStmt *) parsetree;
		IntoClause *into = ctas->into;

		if (ctas->objtype == OBJECT_TABLE && !into->skipData &&
			into->rel->relpersistence != RELPERSISTENCE_TEMP &&
			IsA(ctas->query, Query) && castNode(Query, ctas->query)->commandType == CMD_SELECT)
		{
			Oid			nsp = RangeVarGetCreationNamespace(into->rel);

			if (!(ctas->if_not_exists && OidIsValid(get_relname_relid(into->rel->relname, nsp))))
			{
				PlannedStmt *p = copyObject(pstmt);

				ctas_stmt = castNode(CreateTableAsStmt, p->utilityStmt);
				ctas_stmt->into->skipData = true;
				ctas_nsp = nsp;
				pstmt = p;
				parsetree = (Node *) ctas_stmt;
				readOnlyTree = false;
			}
		}
	}

	duckpg_schema_before_utility(parsetree);
	duckpg_constraint_before_utility(parsetree, context == PROCESS_UTILITY_SUBCOMMAND);
	PG_TRY();
	{
		if (prev_ProcessUtility)
			prev_ProcessUtility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
		else
			standard_ProcessUtility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	}
	PG_CATCH();
	{
		duckpg_constraint_utility_failed();
		duckpg_schema_utility_failed();
		if (copy_dir != NULL)
			(void) rmtree(copy_dir, true);
		PG_RE_THROW();
	}
	PG_END_TRY();
	duckpg_schema_after_utility(context == PROCESS_UTILITY_SUBCOMMAND);
	duckpg_constraint_after_utility(parsetree);
	if (truncate_targets != NIL)
		duckpg_truncate(truncate_targets);
	if (ctas_stmt != NULL)
	{
		Oid			relid = get_relname_relid(ctas_stmt->into->rel->relname, ctas_nsp);

		if (OidIsValid(relid) && duckpg_is_compat_relation(relid))
		{
			uint64		n;

			CommandCounterIncrement();
			n = duckpg_ctas_fill(relid, castNode(Query, ctas_stmt->query), queryString, params, queryEnv);
			if (qc)
				SetQueryCompletion(qc, CMDTAG_SELECT, n);
		}
	}

	if (copy_dir != NULL)
	{
		char		dir[MAXPGPATH];
		Oid			dboid = get_database_oid(createdb->dbname, false);

		/*
		 * The new database is not committed yet, so the launcher cannot have started its
		 * worker: the directory is still free.
		 */
		duckpg_db_dir(dboid, dir, sizeof dir);
		(void) rmtree(dir, true);
		if (rename(copy_dir, dir) != 0)
		{
			(void) rmtree(copy_dir, true);
			ereport(ERROR, (errcode_for_file_access(), errmsg("duckpg: cannot rename \"%s\" to \"%s\": %m", copy_dir, dir)));
		}
		fsync_fname(duckpg_data_dir(), true);
	}
	if (IsA(parsetree, CreatedbStmt) || IsA(parsetree, DropdbStmt))
		duckpg_wake_launcher();
}

/* ---------------------------------------------------------------- module init */

void
_PG_init(void)
{
	BackgroundWorker w;

	if (!process_shared_preload_libraries_in_progress)
		ereport(ERROR, (errmsg("duck_compat must be loaded with shared_preload_libraries")));

	DefineCustomStringVariable("duckpg.databases",
							   "Databases whose rows duck_compat keeps in DuckDB: * for every database but postgres, template0 and template1, or a comma separated list of names",
							   NULL, &duckpg_databases, "*", PGC_SIGHUP, 0, duckpg_check_databases, NULL, NULL);
	DefineCustomStringVariable("duckpg.data_dir",
							   "Directory holding one subdirectory with the DuckDB file of each managed database (default: duckpg under the data directory)",
							   NULL, &duckpg_data_dir_setting, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duckpg.memory_limit",
							   "DuckDB memory limit of each managed database, as DuckDB takes it (for example 1GB)",
							   NULL, &duckpg_memory_limit, "1GB", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("duckpg.log",
							 "Keep a replication log of each managed database's DuckDB file, so that hot standbys follow it",
							 NULL, &duckpg_log, false, PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("duckpg.primary_conninfo",
							   "On a hot standby: libpq connection string to the primary (its postgres database is used), from which the DuckDB files are copied and followed",
							   NULL, &duckpg_primary_conninfo, "", PGC_POSTMASTER, GUC_SUPERUSER_ONLY, NULL, NULL, NULL);
	DefineCustomIntVariable("duckpg.sync_replicas",
							"Standbys that must have a DuckDB commit in their own log before the commit is answered; like synchronous_standby_names, a commit waits for them until they do, or this is lowered and the configuration reloaded",
							NULL, &duckpg_sync_replicas, 0, 0, 16, PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("duckpg.sync_timeout",
							"Milliseconds a DuckDB commit waits for duckpg.sync_replicas standbys before it answers with a warning (0: it waits until they confirm it, as Postgres does)",
							NULL, &duckpg_sync_timeout, 0, 0, INT_MAX, PGC_POSTMASTER, GUC_UNIT_MS, NULL, NULL, NULL);
	duckpg_query_init();
	MarkGUCPrefixReserved("duckpg");

	prev_shmem_request_hook = shmem_request_hook;
	shmem_request_hook = duckpg_shmem_request;
	prev_shmem_startup_hook = shmem_startup_hook;
	shmem_startup_hook = duckpg_shmem_startup;
	prev_ProcessUtility = ProcessUtility_hook;
	ProcessUtility_hook = duckpg_ProcessUtility;
	duckpg_schema_init();
	/* Registered after schema.c, so deferred checks run before its callback commits DuckDB. */
	duckpg_constraint_init();

	memset(&w, 0, sizeof w);
	snprintf(w.bgw_name, BGW_MAXLEN, "duckpg launcher");
	snprintf(w.bgw_type, BGW_MAXLEN, "duckpg launcher");
	w.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	w.bgw_start_time = BgWorkerStart_ConsistentState;
	w.bgw_restart_time = 5;
	snprintf(w.bgw_library_name, BGW_MAXLEN, "duck_compat");
	snprintf(w.bgw_function_name, BGW_MAXLEN, "duckpg_launcher_main");
	RegisterBackgroundWorker(&w);
}
