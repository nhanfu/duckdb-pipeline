import socket
import struct
import sys


def recv_exact(sock, n):
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("kết nối đóng")
        buf += chunk
    return buf


def send(sock, kind, payload):
    sock.sendall(kind + struct.pack(">I", len(payload)) + payload)


def recv(sock):
    hdr = recv_exact(sock, 5)
    n = struct.unpack(">I", hdr[1:5])[0]
    return hdr[0:1], recv_exact(sock, n)


def parse_header(p):
    ncols = struct.unpack(">H", p[0:2])[0]
    off = 2
    names = []
    for _ in range(ncols):
        tl = p[off]
        off += 1 + tl
        nl = struct.unpack(">H", p[off:off + 2])[0]
        off += 2
        names.append(p[off:off + nl].decode())
        off += nl
    return names


def parse_row(p):
    ncols = struct.unpack(">H", p[0:2])[0]
    off = 2
    vals = []
    for _ in range(ncols):
        n = struct.unpack(">i", p[off:off + 4])[0]
        off += 4
        if n == -1:
            vals.append("NULL")
        else:
            vals.append(p[off:off + n].decode())
            off += n
    return vals


def run(host, port, token, sql):
    sock = socket.create_connection((host, port), timeout=30)
    send(sock, b"A", token.encode())
    kind, payload = recv(sock)
    if kind == b"E":
        return "E " + payload.decode()
    send(sock, b"Q", sql.encode())
    out = []
    while True:
        kind, payload = recv(sock)
        if kind == b"H":
            out.append("\t".join(parse_header(payload)))
        elif kind == b"R":
            out.append("\t".join(parse_row(payload)))
        elif kind == b"C":
            out.append("C " + payload.decode())
            break
        elif kind == b"E":
            out.append("E " + payload.decode())
            break
    send(sock, b"X", b"")
    sock.close()
    return "\n".join(out)


if __name__ == "__main__":
    print(run(sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]))
