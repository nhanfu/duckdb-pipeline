/*
 * A client of the SQL endpoint that a duck_compat worker serves at
 * <data_dir>/<database oid>/db.duckdb.sock. Frames are a kind byte, a big-endian length and
 * a payload (src/common/sqlendpoint.zig): the worker greets with 'O', a statement is sent as
 * 'Q', and the answer is 'H' (header), 'R' (rows), then 'C' (tag) or 'E' (error).
 */
#include "compat.h"

#include "miscadmin.h"
#include "port/pg_bswap.h"
#include "storage/latch.h"
#include "utils/wait_event.h"

#include <errno.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/un.h>
#include <unistd.h>

static bool
io_all(int fd, char *buf, size_t n, bool write_side)
{
	size_t		off = 0;

	while (off < n)
	{
		ssize_t		r = write_side ? send(fd, buf + off, n - off, MSG_NOSIGNAL) : read(fd, buf + off, n - off);

		if (r < 0 && errno == EINTR)
			continue;
		if (r <= 0)
			return false;
		off += (size_t) r;
	}
	return true;
}

static bool
send_frame_n(int fd, char kind, const char *payload, size_t len)
{
	char		hdr[5];
	uint32		be = pg_hton32((uint32) len);

	hdr[0] = kind;
	memcpy(hdr + 1, &be, 4);
	return io_all(fd, hdr, 5, true) && io_all(fd, (char *) payload, len, true);
}

static bool
send_frame(int fd, char kind, const char *payload)
{
	return send_frame_n(fd, kind, payload, strlen(payload));
}

static bool
recv_frame(int fd, char *kind, char **payload, uint32 *len_out)
{
	char		hdr[5];
	uint32		be;
	uint32		len;

	if (!io_all(fd, hdr, 5, false))
		return false;
	memcpy(&be, hdr + 1, 4);
	len = pg_ntoh32(be);
	if (len > 256 * 1024 * 1024)
		return false;
	*kind = hdr[0];
	*payload = palloc(len + 1);
	if (!io_all(fd, *payload, len, false))
		return false;
	(*payload)[len] = '\0';
	*len_out = len;
	return true;
}

static int
try_connect(Oid dboid)
{
	char		dir[MAXPGPATH];
	struct sockaddr_un addr;
	int			fd;

	duckpg_db_dir(dboid, dir, sizeof dir);
	memset(&addr, 0, sizeof addr);
	addr.sun_family = AF_UNIX;
	if (snprintf(addr.sun_path, sizeof addr.sun_path, "%s/db.duckdb.sock", dir) >= (int) sizeof addr.sun_path)
		ereport(ERROR, (errmsg("duckpg: the socket path under \"%s\" is too long", dir),
						errhint("Set duckpg.data_dir to a shorter directory.")));
	fd = socket(AF_UNIX, SOCK_STREAM, 0);
	if (fd < 0)
		ereport(ERROR, (errcode_for_socket_access(), errmsg("duckpg: cannot create a socket: %m")));
	if (connect(fd, (struct sockaddr *) &addr, sizeof addr) != 0)
	{
		close(fd);
		return -1;
	}
	return fd;
}

bool
duckpg_conn_open(DuckpgConn *conn, Oid dboid, int wait_ms)
{
	int			waited = 0;
	int			fd;
	char		kind;
	char	   *payload;
	uint32		len;

	conn->fd = -1;
	conn->dboid = dboid;
	conn->after = NULL;
	for (;;)
	{
		fd = try_connect(dboid);
		if (fd >= 0 || waited >= wait_ms)
			break;
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 50L, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();
		waited += 50;
	}
	if (fd < 0)
		return false;
	if (!recv_frame(fd, &kind, &payload, &len) || kind != 'O')
	{
		close(fd);
		return false;
	}
	conn->fd = fd;
	return true;
}

void
duckpg_conn_close(DuckpgConn *conn)
{
	if (conn->fd < 0)
		return;
	(void) send_frame(conn->fd, 'X', "");
	close(conn->fd);
	conn->fd = -1;
}

/* Whether the last commit request ('Y') sent the worker a cancel of its wait for standbys. */
bool		duckpg_commit_wait_canceled = false;

/*
 * Waits until the worker's answer to a commit can be read. The worker may be waiting for
 * standbys (duckpg.sync_replicas) for a long time, so a cancel or a termination of this
 * backend is passed on to it once ('c'), and the wait goes on until it answers: the
 * transaction may have committed in DuckDB already, as with Postgres's synchronous commit.
 */
static void
wait_commit_answer(int fd)
{
	for (;;)
	{
		int			rc = WaitLatchOrSocket(MyLatch, WL_LATCH_SET | WL_SOCKET_READABLE | WL_EXIT_ON_PM_DEATH,
										   fd, -1L, PG_WAIT_EXTENSION);

		if (rc & WL_LATCH_SET)
		{
			ResetLatch(MyLatch);
			if (!duckpg_commit_wait_canceled && (QueryCancelPending || ProcDiePending))
			{
				duckpg_commit_wait_canceled = true;
				(void) send_frame_n(fd, 'c', "", 0);
			}
		}
		if (rc & WL_SOCKET_READABLE)
			return;
	}
}

/*
 * Sends a request of `kind` with `data` and reads its answer. `sql` names the request for
 * the after callback ('Q': the statement itself).
 */
static DuckpgResult *
request(DuckpgConn *conn, char req, const char *data, size_t dlen, const char *sql, bool raise)
{
	DuckpgResult *res = palloc0(sizeof(DuckpgResult));
	char		kind;
	char	   *payload;
	uint32		len;

	if (req == 'Y')
		duckpg_commit_wait_canceled = false;
	if (conn->fd < 0 || !send_frame_n(conn->fd, req, data, dlen))
		goto broken;
	for (;;)
	{
		if (req == 'Y')
			wait_commit_answer(conn->fd);
		if (!recv_frame(conn->fd, &kind, &payload, &len))
			goto broken;
		switch (kind)
		{
			case 'N':
				/* The commit's notice: it committed, but not all went well after. */
				if (!duckpg_commit_wait_canceled)
					ereport(WARNING, (errmsg("duckpg: %s", payload)));
				break;
			case 'C':
				res->tag = payload;
				if (conn->after)
					conn->after(conn, sql, res);
				return res;
			case 'E':
				res->error = payload;
				if (conn->after)
					conn->after(conn, sql, res);
				return res;
			case 'R':
				{
					uint16		n;
					uint32		off = 2;
					char	  **vals;
					int			i;

					if (len < 2)
						goto broken;
					memcpy(&n, payload, 2);
					n = pg_ntoh16(n);
					res->ncols = n;
					vals = palloc0(sizeof(char *) * (n > 0 ? n : 1));
					for (i = 0; i < n; i++)
					{
						int32		vlen;

						if (off + 4 > len)
							goto broken;
						memcpy(&vlen, payload + off, 4);
						vlen = (int32) pg_ntoh32((uint32) vlen);
						off += 4;
						if (vlen < 0)
							continue;
						if (off + (uint32) vlen > len)
							goto broken;
						vals[i] = pnstrdup(payload + off, vlen);
						off += vlen;
					}
					res->rows = lappend(res->rows, vals);
					break;
				}
			default:
				break;
		}
	}
broken:
	if (conn->fd >= 0)
		close(conn->fd);
	conn->fd = -1;
	res->error = "lost the connection to the DuckDB worker";
	if (conn->after)
		conn->after(conn, sql, res);
	if (raise && req == 'Y')
		ereport(ERROR,
				(errmsg("duckpg: lost the connection to the DuckDB worker of database %u while committing", conn->dboid),
				 errdetail("The transaction might have committed in DuckDB.")));
	if (raise)
		ereport(ERROR, (errmsg("duckpg: lost the connection to the DuckDB worker of database %u", conn->dboid)));
	return res;
}

static DuckpgResult *
query(DuckpgConn *conn, const char *sql, bool raise)
{
	return request(conn, 'Q', sql, strlen(sql), sql, raise);
}

DuckpgResult *
duckpg_conn_query(DuckpgConn *conn, const char *sql)
{
	return query(conn, sql, true);
}

void
duckpg_conn_send(DuckpgConn *conn, char kind, const char *data, size_t len)
{
	if (conn->fd >= 0 && send_frame_n(conn->fd, kind, data, len))
		return;
	if (conn->fd >= 0)
		close(conn->fd);
	conn->fd = -1;
	ereport(ERROR, (errmsg("duckpg: lost the connection to the DuckDB worker of database %u", conn->dboid)));
}

/*
 * A request whose answer is the payload of 'B' or 'C' (replication requests): returns it and
 * its length; raises the worker's error.
 */
char *
duckpg_conn_call(DuckpgConn *conn, char kind, const char *data, size_t dlen, uint32 *out_len)
{
	char		k;
	char	   *payload;
	uint32		len;

	if (conn->fd < 0 || !send_frame_n(conn->fd, kind, data, dlen) || !recv_frame(conn->fd, &k, &payload, &len))
	{
		if (conn->fd >= 0)
			close(conn->fd);
		conn->fd = -1;
		ereport(ERROR, (errmsg("duckpg: lost the connection to the DuckDB worker of database %u", conn->dboid)));
	}
	if (k == 'E')
		ereport(ERROR, (errmsg("duckpg: %s", payload)));
	if (k != 'B' && k != 'C')
		ereport(ERROR, (errmsg("duckpg: unexpected answer '%c' from the DuckDB worker", k)));
	*out_len = len;
	return payload;
}

DuckpgResult *
duckpg_conn_exec(DuckpgConn *conn, const char *sql)
{
	return duckpg_conn_exec_kind(conn, 'Q', sql, strlen(sql), sql);
}

DuckpgResult *
duckpg_conn_exec_kind(DuckpgConn *conn, char kind, const char *data, size_t dlen, const char *sql)
{
	DuckpgResult *res = request(conn, kind, data, dlen, sql, true);

	duckpg_raise_result_error(sql, res);
	return res;
}

void
duckpg_raise_result_error(const char *sql, DuckpgResult *res)
{
	if (res->error != NULL && strstr(res->error, "Conflict on") != NULL)
		/* DuckDB's own check that two transactions changed the same row. */
		ereport(ERROR,
				(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
				 errmsg("could not serialize access due to concurrent update"),
				 errdetail("DuckDB refused \"%s\": %s", sql, res->error)));
	if (res->error != NULL)
		ereport(ERROR, (errmsg("duckpg: DuckDB refused \"%s\": %s", sql, res->error)));
}

bool
duckpg_conn_try(DuckpgConn *conn, const char *sql)
{
	return query(conn, sql, false)->error == NULL;
}
