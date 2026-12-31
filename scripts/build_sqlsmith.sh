#!/usr/bin/env bash
set -euo pipefail

export PATH=/usr/bin:/bin
export CXX=/usr/bin/g++

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
SRC="$ROOT/third_party/sqlsmith"
BUILD="$ROOT/build_sqlsmith"
MONET_PREFIX="$ROOT/install_monetdb"
OUT_BIN="$ROOT/bin/sqlsmith.exe"

rm -rf "$BUILD"
mkdir -p "$BUILD/src" "$ROOT/bin"
cp "$SRC"/*.cc "$SRC"/*.hh "$BUILD/src/"

# Generate config.h and gitrev.h for MonetDB-only build (no PostgreSQL/libpqxx required)
cat > "$BUILD/src/config.h" << 'EOF'
#define PACKAGE "sqlsmith"
#define PACKAGE_NAME "SQLsmith"
#define HAVE_MONETDB 1
EOF

cat > "$BUILD/src/gitrev.h" << 'EOF'
#define GITREV "monetdb-msys2"
EOF

# Guard optional PostgreSQL/libpqxx references in copied sources (keeps third_party/sqlsmith untouched)
/usr/bin/python3 - "$BUILD/src" << 'PYEOF'
import pathlib, sys

d = pathlib.Path(sys.argv[1])

# 1. log.hh: guard pqxx include & pqxx_logger, add explicit <map>
orig_hh = (d / "log.hh").read_text(encoding="utf-8")
lines = orig_hh.splitlines()
out = []
in_pqxx = False
for ln in lines:
    if "#include <pqxx/pqxx>" in ln:
        out.append("#include <map>")
        out.append("#ifdef HAVE_LIBPQXX")
        out.append(ln)
        out.append("#endif")
    elif ln.startswith("/// logger to postgres database"):
        out.append("#ifdef HAVE_LIBPQXX")
        out.append(ln)
        in_pqxx = True
    elif in_pqxx and ln.strip() == "};":
        out.append(ln)
        out.append("#endif")
        in_pqxx = False
    else:
        out.append(ln)
(d / "log.hh").write_text("\n".join(out) + "\n", encoding="utf-8")

# 1b. Guard unused pqxx includes/namespaces across remaining .hh/.cc files
for p in list(d.glob("*.hh")) + list(d.glob("*.cc")):
    if p.name in ("log.hh", "log.cc", "postgres.hh", "postgres.cc"):
        continue
    txt = p.read_text(encoding="utf-8")
    if "pqxx" in txt:
        txt = txt.replace("#include <pqxx/pqxx>", "#ifdef HAVE_LIBPQXX\n#include <pqxx/pqxx>\n#endif")
        txt = txt.replace("using namespace pqxx;", "#ifdef HAVE_LIBPQXX\nusing namespace pqxx;\n#endif")
        p.write_text(txt, encoding="utf-8")

# 2. log.cc: guard pqxx includes and pqxx_logger implementation
lines = (d / "log.cc").read_text(encoding="utf-8").splitlines()
out = []
in_pqxx = False
for ln in lines:
    if "#include <pqxx/pqxx>" in ln or "using namespace pqxx;" in ln:
        out.append("#ifdef HAVE_LIBPQXX")
        out.append(ln)
        out.append("#endif")
    elif ln.startswith("pqxx_logger::pqxx_logger"):
        out.append("#ifdef HAVE_LIBPQXX")
        out.append(ln)
        in_pqxx = True
    else:
        out.append(ln)
if in_pqxx:
    out.append("#endif")
(d / "log.cc").write_text("\n".join(out) + "\n", encoding="utf-8")

# 3. sqlsmith.cc: guard postgres.hh, schema_pqxx, pqxx_logger, dut_libpq
s = (d / "sqlsmith.cc").read_text(encoding="utf-8")
s = s.replace('#include "postgres.hh"', '#ifdef HAVE_LIBPQXX\n#include "postgres.hh"\n#endif')
s = s.replace(
    'schema = make_shared<schema_pqxx>(options["target"], options.count("exclude-catalog"));',
    '#ifdef HAVE_LIBPQXX\n\tschema = make_shared<schema_pqxx>(options["target"], options.count("exclude-catalog"));\n#else\n\tthrow runtime_error("Built for MonetDB; pass --monetdb=...");\n#endif',
)
s = s.replace(
    'if (options.count("log-to"))\n\tloggers.push_back(make_shared<pqxx_logger>(\n\t     options.count("sqlite") ? options["sqlite"] : options["target"],\n\t     options["log-to"], *schema));',
    '#ifdef HAVE_LIBPQXX\n      if (options.count("log-to"))\n\tloggers.push_back(make_shared<pqxx_logger>(\n\t     options.count("sqlite") ? options["sqlite"] : options["target"],\n\t     options["log-to"], *schema));\n#endif',
)
s = s.replace(
    'dut = make_shared<dut_libpq>(options["target"]);',
    '#ifdef HAVE_LIBPQXX\n\tdut = make_shared<dut_libpq>(options["target"]);\n#else\n\tthrow runtime_error("Built for MonetDB; pass --monetdb=...");\n#endif',
)
(d / "sqlsmith.cc").write_text(s, encoding="utf-8")

# 4. monetdb.cc: modern MonetDB uses sys.setquerytimeout(1), NULL-safety, broken-connection detection,
#    and batched schema-parameter loading (avoids 3000+ N+1 roundtrips on MonetDB 58.0's expanded sys.functions)
m = (d / "monetdb.cc").read_text(encoding="utf-8")
m = "#include <unordered_map>\n" + m
m = m.replace('CALL sys.settimeout(1)', 'CALL sys.setquerytimeout(1)')
m = m.replace(
    'if (mapi_error(dbh)!=MOK) {',
    'if (!hdl || !mapi_is_connected(dbh)) { if (hdl) mapi_close_handle(hdl); throw dut::broken("MonetDB connection lost", "08006"); }\n\tif (mapi_error(dbh)!=MOK) {',
)
m = m.replace(
    'while (mapi_fetch_row(hdl)) {\n\t\top o(mapi_fetch_field(hdl,0),sqltype::get(mapi_fetch_field(hdl,1)),sqltype::get(mapi_fetch_field(hdl,2)),sqltype::get(mapi_fetch_field(hdl,3)));',
    'while (mapi_fetch_row(hdl)) {\n\t\tif (!mapi_fetch_field(hdl,0)||!mapi_fetch_field(hdl,1)||!mapi_fetch_field(hdl,2)||!mapi_fetch_field(hdl,3)) continue;\n\t\top o(mapi_fetch_field(hdl,0),sqltype::get(mapi_fetch_field(hdl,1)),sqltype::get(mapi_fetch_field(hdl,2)),sqltype::get(mapi_fetch_field(hdl,3)));',
)
# Replace N+1 routine parameters loop with single JOIN query
old_rp = '''\tcerr << "Loading routine parameters...";
\tfor (auto &proc : routines) {
\t\tstring routpq ("select a.type from sys.args a,"
\t\t\t       " sys.functions f "
\t\t\t       " where f.id = a.func_id and a.number <> 0 and f.id = '");
\t\troutpq += proc.specific_name;
\t\troutpq += "'";
\t\thdl = mapi_query(dbh,routpq.c_str());
\t\twhile (mapi_fetch_row(hdl)) {
\t\t\tproc.argtypes.push_back(sqltype::get(mapi_fetch_field(hdl,0)));
\t\t}
\t\tmapi_close_handle(hdl);
\t}
\tcerr << " done."<< endl;'''
new_rp = '''\tcerr << "Loading routine parameters...";
\t{
\t\tstd::unordered_map<std::string, std::vector<sqltype*>> argmap;
\t\thdl = mapi_query(dbh, "select cast(a.func_id as varchar(32)), a.type from sys.args a where a.number <> 0 order by a.func_id, a.number");
\t\twhile (hdl && mapi_fetch_row(hdl)) {
\t\t\tconst char *fid = mapi_fetch_field(hdl, 0);
\t\t\tconst char *tp = mapi_fetch_field(hdl, 1);
\t\t\tif (fid && tp) argmap[fid].push_back(sqltype::get(tp));
\t\t}
\t\tif (hdl) mapi_close_handle(hdl);
\t\tfor (auto &proc : routines) {
\t\t\tauto it = argmap.find(proc.specific_name);
\t\t\tif (it != argmap.end()) proc.argtypes = it->second;
\t\t}
\t}
\tcerr << " done."<< endl;'''
assert old_rp in m, "old_rp not found"
m = m.replace(old_rp, new_rp)

# Replace N+1 aggregate parameters loop with single JOIN query
old_ap = '''\tcerr << "Loading aggregates parameters...";
\tfor (auto &proc: aggregates) {
\t\tstring aggpq ("select a.type from sys.args a, sys.functions f "
\t\t\t      "where f.id = a.func_id and a.number <> 0 and f.id = '");
\t\taggpq += proc.specific_name;
\t\taggpq += "'";
\t\thdl = mapi_query(dbh,aggpq.c_str());
\t\twhile (mapi_fetch_row(hdl)) {
\t\t\tproc.argtypes.push_back(sqltype::get(mapi_fetch_field(hdl,0)));
\t\t}
\t\tmapi_close_handle(hdl);
\t}
\tcerr << " done."<< endl;'''
new_ap = '''\tcerr << "Loading aggregates parameters...";
\t{
\t\tstd::unordered_map<std::string, std::vector<sqltype*>> aggmap;
\t\thdl = mapi_query(dbh, "select cast(a.func_id as varchar(32)), a.type from sys.args a, sys.functions f where f.id = a.func_id and f.mod='aggr' and a.number <> 0 order by a.func_id, a.number");
\t\twhile (hdl && mapi_fetch_row(hdl)) {
\t\t\tconst char *fid = mapi_fetch_field(hdl, 0);
\t\t\tconst char *tp = mapi_fetch_field(hdl, 1);
\t\t\tif (fid && tp) aggmap[fid].push_back(sqltype::get(tp));
\t\t}
\t\tif (hdl) mapi_close_handle(hdl);
\t\tfor (auto &proc : aggregates) {
\t\t\tauto it = aggmap.find(proc.specific_name);
\t\t\tif (it != aggmap.end()) proc.argtypes = it->second;
\t\t}
\t}
\tcerr << " done."<< endl;'''
assert old_ap in m, "old_ap not found"
m = m.replace(old_ap, new_ap)

# Also guard table loading / routines / aggregates NULLs
m = m.replace(
    'while (mapi_fetch_row(hdl)) {\n\t\troutine proc(mapi_fetch_field(hdl,0),mapi_fetch_field(hdl,1),sqltype::get(mapi_fetch_field(hdl,2)),mapi_fetch_field(hdl,3));',
    'while (mapi_fetch_row(hdl)) {\n\t\tif (!mapi_fetch_field(hdl,0)||!mapi_fetch_field(hdl,1)||!mapi_fetch_field(hdl,2)||!mapi_fetch_field(hdl,3)) continue;\n\t\troutine proc(mapi_fetch_field(hdl,0),mapi_fetch_field(hdl,1),sqltype::get(mapi_fetch_field(hdl,2)),mapi_fetch_field(hdl,3));',
)
(d / "monetdb.cc").write_text(m, encoding="utf-8")
print("[+] Prepared MonetDB-only SQLsmith sources.")
PYEOF

echo "[*] Compiling SQLsmith against MonetDB libmapi..."
MAPI_CFLAGS="-I$MONET_PREFIX/include/monetdb"
MAPI_LIB_NAME="$(basename "$(ls "$MONET_PREFIX"/lib/libmapi*.dll.a | head -n1)" .dll.a | sed 's/^lib//')"
MAPI_LIBS="-L$MONET_PREFIX/lib -l$MAPI_LIB_NAME"

g++ -std=c++20 -O2 -I"$BUILD/src" $MAPI_CFLAGS \
  "$BUILD/src/relmodel.cc" \
  "$BUILD/src/schema.cc" \
  "$BUILD/src/random.cc" \
  "$BUILD/src/prod.cc" \
  "$BUILD/src/expr.cc" \
  "$BUILD/src/grammar.cc" \
  "$BUILD/src/log.cc" \
  "$BUILD/src/dump.cc" \
  "$BUILD/src/impedance.cc" \
  "$BUILD/src/monetdb.cc" \
  "$BUILD/src/sqlsmith.cc" \
  $MAPI_LIBS -o "$OUT_BIN"

echo "[+] Built SQLsmith successfully: $OUT_BIN"
PATH="$MONET_PREFIX/bin:$MONET_PREFIX/lib:/usr/bin:/bin" "$OUT_BIN" --version
