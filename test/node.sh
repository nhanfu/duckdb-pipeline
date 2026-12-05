#!/bin/sh
set -e
DB=$1; PORT=$2; TOK=$3
{ echo "LOAD quack;"; echo "CALL quack_serve('quack:localhost:$PORT', disable_ssl=true, token='$TOK');"; tail -f /dev/null; } | duckdb -no-agent "$DB"
