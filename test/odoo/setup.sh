#!/usr/bin/env bash
# Fetch Odoo 20 at the commit in odoo.lock and build a Python virtualenv
# with Odoo's own requirements.txt. Everything goes under $WORK
# (default test/odoo/.work), which git ignores.
#
# Needs: git, python3.12 or 3.13 with venv, and the headers that Odoo's
# requirements build against (Debian/Ubuntu: libpq-dev libldap2-dev
# libsasl2-dev python3-dev build-essential).
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=odoo.lock
. "$here/odoo.lock"
WORK="${WORK:-$here/.work}"
PYTHON="${PYTHON:-python3}"
mkdir -p "$WORK"

if [ ! -d "$WORK/odoo/.git" ]; then
    git clone --filter=blob:none --no-checkout --branch "$ODOO_BRANCH" "$ODOO_REPO" "$WORK/odoo"
fi
git -C "$WORK/odoo" fetch --filter=blob:none origin "$ODOO_COMMIT"
git -C "$WORK/odoo" checkout --quiet --detach "$ODOO_COMMIT"

if [ ! -x "$WORK/venv/bin/python" ]; then
    "$PYTHON" -m venv "$WORK/venv"
fi
"$WORK/venv/bin/python" -m pip install --quiet --upgrade pip wheel
"$WORK/venv/bin/python" -m pip install --quiet -r "$WORK/odoo/requirements.txt"

echo "Odoo $(git -C "$WORK/odoo" rev-parse --short HEAD) in $WORK/odoo"
echo "Python: $WORK/venv/bin/python"
