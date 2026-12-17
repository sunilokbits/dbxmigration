"""
Dependency analysis for Discovery
=================================
Works out which scanned objects each stored procedure, view, UDF and table
depends on, and which objects depend on it.

Sources of evidence, best first:
  1. Live catalog dependencies (SQL Server ``sys.sql_expression_dependencies``
     and ``sys.foreign_keys``), attached by the live scan as
     ``live_dependencies`` / ``fk_references`` on each analysis.
  2. Parsing the object's SQL: reads (FROM/JOIN/USING), writes
     (INSERT/UPDATE/DELETE/MERGE/TRUNCATE/SELECT INTO), procedure calls
     (EXEC) and function calls (``schema.fn(``), plus ``REFERENCES`` in DDL.

From the resolved edges it derives, per object:
  depends_on / used_by, missing (unresolved) references, cross-database
  references, blast radius (objects that transitively depend on it), the
  migration wave (dependency order) and circular-dependency groups.
"""

from __future__ import annotations

import re
from collections import defaultdict, deque

# Dependency kinds, in display order
KINDS = ("reads", "writes", "calls", "uses_function", "foreign_key")
KIND_LABEL = {
    "reads": "Reads",
    "writes": "Writes",
    "calls": "Executes",
    "uses_function": "Calls function",
    "foreign_key": "Foreign key",
}

_SYSTEM_SCHEMAS = {"sys", "information_schema", "pg_catalog", "account_usage"}
_SYSTEM_NAMES = {"inserted", "deleted", "dual", "sysobjects", "syscolumns", "sysindexes"}

_SYSTEM_PROCS = {
    "sp_executesql", "sp_xml_preparedocument", "sp_xml_removedocument", "sp_rename",
    "sp_addextendedproperty", "sp_updateextendedproperty", "sp_dropextendedproperty",
    "sp_send_dbmail", "sp_getapplock", "sp_releaseapplock", "sp_set_session_context",
    "sp_describe_first_result_set", "sp_refreshview", "sp_refreshsqlmodule", "sp_recompile",
    "sp_help", "sp_helptext", "sp_who", "sp_who2", "sp_lock", "sp_configure", "sp_start_job",
    "sp_msforeachtable", "sp_msforeachdb", "sp_spaceused", "sp_settriggerorder",
    "xp_cmdshell", "xp_fileexist", "xp_dirtree", "xp_logevent", "xp_sprintf",
}

# Words that can follow FROM/JOIN/INTO/UPDATE but are not object names
_NOT_OBJECTS = {
    "select", "where", "values", "set", "as", "on", "with", "table", "only", "lateral",
    "openquery", "openrowset", "opendatasource", "openjson", "openxml", "string_split",
    "unnest", "next", "prior", "first", "last", "absolute", "relative", "global",
    "dual", "the", "each", "and", "or", "not", "null", "case", "when", "then", "end",
    "inserted", "deleted", "output", "top", "distinct", "all", "into", "from", "join",
    "using", "merge", "update", "delete", "insert", "exec", "execute", "procedure",
    "proc", "function", "view", "trigger", "index", "cursor", "begin", "if", "else",
    "return", "returns", "declare", "statistics", "nocount", "local", "temporary", "temp", "volatile", "transient",
}

# Identifier part: [bracketed], "quoted", `backticked` or bare word
_ID = r'(?:\[[^\]]+\]|"[^"]+"|`[^`]+`|[A-Za-z_@#][\w@#$]*)'
_QNAME = rf'{_ID}(?:\s*\.\s*{_ID}){{0,3}}'

_RE_READ = re.compile(rf'\b(?:FROM|JOIN|USING|APPLY)\s+({_QNAME})', re.I)
_RE_WRITE = re.compile(
    rf'\b(?:INSERT\s+(?:INTO\s+)?|UPDATE\s+|DELETE\s+(?:FROM\s+)?|MERGE\s+(?:INTO\s+)?'
    rf'|TRUNCATE\s+TABLE\s+|INTO\s+)({_QNAME})', re.I)
_RE_EXEC = re.compile(rf'\bEXEC(?:UTE)?\s+(?:@\w+\s*=\s*)?({_QNAME})', re.I)
_RE_CALL_PROC = re.compile(rf'\bCALL\s+({_QNAME})', re.I)
_RE_FUNC = re.compile(rf'({_QNAME})\s*\(')
_RE_FK = re.compile(rf'\bREFERENCES\s+({_QNAME})', re.I)
_RE_ALIAS = re.compile(rf'\b(?:FROM|JOIN)\s+({_QNAME})\s+(?:AS\s+)?({_ID})', re.I)
_RE_CTE = re.compile(rf'(?:\bWITH|,)\s*(?:RECURSIVE\s+)?({_ID})\s*(?:\([^)]*\)\s*)?AS\s*\(', re.I)
_RE_CURSOR = re.compile(rf'\bDECLARE\s+({_ID})\s+(?:\w+\s+)*?CURSOR\b', re.I)
_RE_HEADER = re.compile(
    rf'\b(?:CREATE|ALTER)\s+(?:OR\s+(?:REPLACE|ALTER)\s+)?(?:SECURE\s+)?(?:MATERIALIZED\s+)?'
    rf'(?:PROC(?:EDURE)?|FUNCTION|VIEW|TRIGGER|TABLE)\s+({_QNAME})', re.I)


def _strip_noise(code: str) -> str:
    """Remove comments and string literals so they don't produce false refs."""
    code = re.sub(r'/\*.*?\*/', ' ', code, flags=re.S)
    code = re.sub(r'--[^\n]*', ' ', code)
    code = re.sub(r"N?'(?:[^']|'')*'", "''", code)
    # EXTRACT(YEAR FROM col), SUBSTRING(x FROM 2), TRIM(BOTH FROM x): not object reads
    code = re.sub(r'\b(?:EXTRACT|SUBSTRING|TRIM|OVERLAY|POSITION)\s*\([^()]*\)', ' 0 ', code, flags=re.I)
    # DELETE FROM x is a write, not a read
    code = re.sub(r'\bDELETE\s+FROM\b', 'DELETE', code, flags=re.I)
    return code


def _parts(qname: str) -> list[str]:
    """Split a qualified name into clean parts: '[a].[b]' -> ['a', 'b']."""
    out = []
    for p in re.split(r'\s*\.\s*', qname.strip()):
        p = p.strip()
        if len(p) >= 2 and p[0] in '["`' and p[-1] in ']"`':
            p = p[1:-1]
        out.append(p)
    return [p for p in out if p != ""] or [qname]


def _schema_of(name: str) -> str:
    return name.rsplit('.', 1)[0].lower() if '.' in name else ''


def _bare(name: str) -> str:
    return name.rsplit('.', 1)[-1].lower()


def extract_references(code: str) -> list[dict]:
    """Return raw references found in SQL text.

    Each item: {parts: [...], kind: reads|writes|calls|uses_function|foreign_key}.
    Function-call candidates are returned as kind ``uses_function``; the caller
    keeps them only when they resolve to a scanned UDF.
    """
    text = _strip_noise(code or "")
    if not text.strip():
        return []

    local = set()   # CTEs, aliases, cursors: names that are not real objects
    alias_of = {}   # alias -> table it stands for (so UPDATE t ... FROM Orders t writes Orders)
    for m in _RE_ALIAS.finditer(text):
        al = _parts(m.group(2))[-1].lower()
        if al not in _NOT_OBJECTS:
            local.add(al)
            alias_of.setdefault(al, m.group(1))
    for rx in (_RE_CTE, _RE_CURSOR):
        for m in rx.finditer(text):
            local.add(_parts(m.group(1))[-1].lower())
    own = set()
    for m in _RE_HEADER.finditer(text):
        own.add(".".join(_parts(m.group(1))).lower())

    refs: list[dict] = []

    def _add(qname: str, kind: str):
        parts = _parts(qname)
        last = parts[-1].lower()
        if not last or last[0] in '@#' or last in _NOT_OBJECTS or last in _SYSTEM_NAMES:
            return
        if any(p.lower() in _SYSTEM_SCHEMAS for p in parts[:-1]):
            return
        if len(parts) == 1 and last in local:
            return
        if ".".join(parts).lower() in own:
            return
        if last.isdigit():
            return
        refs.append({"parts": parts, "kind": kind})

    for m in _RE_READ.finditer(text):
        _add(m.group(1), "reads")
    for m in _RE_WRITE.finditer(text):
        tgt = m.group(1)
        tp = _parts(tgt)
        if len(tp) == 1 and tp[0].lower() in alias_of:
            tgt = alias_of[tp[0].lower()]
        _add(tgt, "writes")
    for rx in (_RE_EXEC, _RE_CALL_PROC):
        for m in rx.finditer(text):
            _add(m.group(1), "calls")
    for m in _RE_FUNC.finditer(text):
        _add(m.group(1), "uses_function")
    for m in _RE_FK.finditer(text):
        _add(m.group(1), "foreign_key")
    return refs


class _Index:
    """Looks up scanned objects by qualified or bare name."""

    def __init__(self, analyses: list[dict]):
        self.by_full = {}
        self.by_bare = defaultdict(list)
        for a in analyses:
            n = a["name"]
            self.by_full[n.lower()] = a
            self.by_bare[_bare(n)].append(a)

    def resolve(self, parts: list[str], from_name: str):
        """Return the matching analysis, or None."""
        if len(parts) >= 3:
            # db.schema.obj / server.db.schema.obj: match on schema.obj only
            parts = parts[-2:]
        bare = parts[-1].lower()
        if len(parts) == 2:
            hit = self.by_full.get(f"{parts[0].lower()}.{bare}")
            if hit:
                return hit
            # Demo/unqualified inventories: match the bare name when the scanned
            # object itself carries no schema.
            cands = [a for a in self.by_bare.get(bare, []) if "." not in a["name"]]
            return cands[0] if len(cands) == 1 else None
        own_schema = _schema_of(from_name)
        for key in (f"{own_schema}.{bare}" if own_schema else None, f"dbo.{bare}", f"public.{bare}", bare):
            if key and key in self.by_full:
                return self.by_full[key]
        cands = self.by_bare.get(bare, [])
        return cands[0] if len(cands) == 1 else None


def _display(parts: list[str]) -> str:
    return ".".join(parts)


def resolve_dependencies(analyses: list[dict]) -> dict:
    """Resolve dependencies in place on each analysis and return a summary.

    Adds to every analysis: depends_on, used_by, dep_count, used_by_count,
    missing_refs, external_refs, impact_count, migration_wave, in_cycle.
    """
    idx = _Index(analyses)
    edges: dict[tuple[str, str], set] = defaultdict(set)
    missing: dict[str, dict] = defaultdict(dict)    # obj -> {ref: kind}
    external: dict[str, dict] = defaultdict(dict)   # obj -> {ref: kind}

    def _edge(src, tgt, kind):
        if src["name"] != tgt["name"]:
            edges[(src["name"], tgt["name"])].add(kind)

    for a in analyses:
        name = a["name"]
        is_table = a.get("object_type") == "table"

        # 1. Live catalog dependencies (authoritative where present)
        for d in a.get("live_dependencies") or []:
            parts = [p for p in (d.get("server"), d.get("database"), d.get("schema"), d.get("name")) if p]
            if not parts:
                continue
            if d.get("server") or d.get("database"):
                external[name][_display(parts)] = "linked server" if d.get("server") else "cross-database"
                continue
            tgt = idx.resolve(parts, name)
            kind = {"P": "calls", "PC": "calls", "FN": "uses_function", "IF": "uses_function",
                    "TF": "uses_function", "FS": "uses_function", "FT": "uses_function"}.get(
                        (d.get("type") or "").strip().upper(), "reads")
            if tgt:
                _edge(a, tgt, kind)
            elif d.get("exists") is False:
                missing[name][_display(parts)] = "broken"
            else:
                missing[name][_display(parts)] = "outside scan"
        for parent in a.get("fk_references") or []:
            tgt = idx.resolve(_parts(parent), name)
            if tgt:
                _edge(a, tgt, "foreign_key")

        # 2. Parse the SQL
        code = a.get("code") or ""
        refs = extract_references(code)
        if is_table:
            refs = [r for r in refs if r["kind"] == "foreign_key"]
        for r in refs:
            parts = r["parts"]
            # db.schema.obj: Snowflake/Redshift code usually names its own database,
            # so a match on schema.obj in this scan is local. Otherwise it's external.
            if len(parts) == 3 and r["kind"] != "uses_function" and idx.resolve(parts[-2:], name):
                parts = parts[-2:]
            elif len(parts) >= 3 and r["kind"] != "uses_function":
                external[name][_display(parts)] = "linked server" if len(parts) >= 4 else "cross-database"
                continue
            tgt = idx.resolve(parts, name)
            if r["kind"] == "uses_function":
                # Only real UDFs count; "x.value(" and "INSERT INTO t (" are not calls
                if tgt and tgt.get("object_type") == "udf":
                    _edge(a, tgt, "uses_function")
                continue
            if tgt:
                kind = r["kind"]
                if kind == "calls" and tgt.get("object_type") == "udf":
                    kind = "uses_function"
                _edge(a, tgt, kind)
            elif r["kind"] in ("reads", "writes", "calls", "foreign_key"):
                ref = _display(parts)
                # Built-in system procedures (sp_executesql, xp_cmdshell, ...) are not
                # migration objects
                if r["kind"] == "calls" and parts[-1].lower() in _SYSTEM_PROCS:
                    continue
                # A bare one-word ref that resolves nowhere is usually a local alias;
                # only report it when it looks like a real object name.
                if len(parts) == 1 and len(ref) <= 2:
                    continue
                missing[name].setdefault(ref, "not in scan")

    # A ref that resolved elsewhere in the same object is not missing
    by_name = {a["name"]: a for a in analyses}
    depends_on = defaultdict(list)
    used_by = defaultdict(list)
    for (src, tgt), kinds in edges.items():
        ks = [k for k in KINDS if k in kinds]
        depends_on[src].append({"name": tgt, "type": by_name[tgt]["object_type"], "kinds": ks})
        used_by[tgt].append({"name": src, "type": by_name[src]["object_type"], "kinds": ks})

    waves, cycles = _waves_and_cycles([a["name"] for a in analyses], edges)
    cycle_of = {n: i + 1 for i, grp in enumerate(cycles) for n in grp}
    impact = _blast_radius([a["name"] for a in analyses], used_by)

    for a in analyses:
        n = a["name"]
        resolved_bare = {_bare(d["name"]) for d in depends_on[n]}
        a["depends_on"] = sorted(depends_on[n], key=lambda d: (d["type"], d["name"].lower()))
        a["used_by"] = sorted(used_by[n], key=lambda d: (d["type"], d["name"].lower()))
        a["dep_count"] = len(a["depends_on"])
        a["used_by_count"] = len(a["used_by"])
        a["missing_refs"] = sorted(
            [{"name": k, "status": v} for k, v in missing[n].items() if _bare(k) not in resolved_bare],
            key=lambda d: d["name"].lower())
        a["external_refs"] = sorted(
            [{"name": k, "kind": v} for k, v in external[n].items()], key=lambda d: d["name"].lower())
        a["impact_count"] = impact.get(n, 0)
        a["migration_wave"] = waves.get(n, 1)
        a["cycle_group"] = cycle_of.get(n)
        a["in_cycle"] = n in cycle_of

    return _summary(analyses, edges, cycles)


def _waves_and_cycles(names: list[str], edges: dict) -> tuple[dict, list]:
    """Wave = 1 + longest chain of in-scope dependencies (dependencies first).

    Strongly connected components (circular dependencies) are collapsed and
    migrated together in one wave.
    """
    deps = defaultdict(set)
    for (src, tgt) in edges:
        deps[src].add(tgt)

    comp = _tarjan(names, deps)
    comp_members = defaultdict(list)
    for n, c in comp.items():
        comp_members[c].append(n)
    cycles = [sorted(m, key=str.lower) for m in comp_members.values() if len(m) > 1]
    cycles.sort(key=lambda g: (-len(g), g[0].lower()))

    cdeps = defaultdict(set)
    for src, tgts in deps.items():
        for t in tgts:
            if comp[src] != comp[t]:
                cdeps[comp[src]].add(comp[t])

    # Longest-path layering on the component DAG (iterative, no recursion limit)
    indeg = defaultdict(int)
    rev = defaultdict(set)
    for c, ts in cdeps.items():
        for t in ts:
            rev[t].add(c)
            indeg[c] += 1
    level = {c: 1 for c in comp_members}
    q = deque(c for c in comp_members if indeg[c] == 0)
    while q:
        c = q.popleft()
        for parent in rev[c]:
            level[parent] = max(level[parent], level[c] + 1)
            indeg[parent] -= 1
            if indeg[parent] == 0:
                q.append(parent)
    return {n: level[comp[n]] for n in names}, cycles


def _tarjan(names: list[str], deps: dict) -> dict:
    """Iterative Tarjan SCC. Returns {name: component_id}."""
    index, low, on_stack, comp = {}, {}, set(), {}
    stack, counter, cid = [], [0], [0]
    for root in names:
        if root in index:
            continue
        work = [(root, iter(sorted(deps.get(root, ()))))]
        index[root] = low[root] = counter[0]; counter[0] += 1
        stack.append(root); on_stack.add(root)
        while work:
            v, it = work[-1]
            advanced = False
            for w in it:
                if w not in index:
                    index[w] = low[w] = counter[0]; counter[0] += 1
                    stack.append(w); on_stack.add(w)
                    work.append((w, iter(sorted(deps.get(w, ())))))
                    advanced = True
                    break
                if w in on_stack:
                    low[v] = min(low[v], index[w])
            if advanced:
                continue
            work.pop()
            if work:
                low[work[-1][0]] = min(low[work[-1][0]], low[v])
            if low[v] == index[v]:
                while True:
                    w = stack.pop(); on_stack.discard(w)
                    comp[w] = cid[0]
                    if w == v:
                        break
                cid[0] += 1
    return comp


def _blast_radius(names: list[str], used_by: dict) -> dict:
    """Number of objects that directly or indirectly depend on each object."""
    out = {}
    for n in names:
        seen, q = set(), deque(u["name"] for u in used_by.get(n, []))
        while q:
            x = q.popleft()
            if x in seen or x == n:
                continue
            seen.add(x)
            q.extend(u["name"] for u in used_by.get(x, []))
        out[n] = len(seen)
    return out


def _summary(analyses: list[dict], edges: dict, cycles: list) -> dict:
    waves = defaultdict(lambda: {"objects": [], "effort_points": 0, "by_type": defaultdict(int)})
    for a in analyses:
        w = waves[a["migration_wave"]]
        w["objects"].append({"name": a["name"], "type": a["object_type"],
                             "tier": a.get("complexity_tier"), "in_cycle": a["in_cycle"]})
        w["effort_points"] += a.get("effort_points", 0) or 0
        w["by_type"][a["object_type"]] += 1
    wave_list = []
    for n in sorted(waves):
        w = waves[n]
        w["objects"].sort(key=lambda o: (o["type"], o["name"].lower()))
        wave_list.append({"wave": n, "count": len(w["objects"]), "effort_points": w["effort_points"],
                          "by_type": dict(w["by_type"]), "objects": w["objects"]})

    kind_counts = defaultdict(int)
    for kinds in edges.values():
        for k in kinds:
            kind_counts[k] += 1

    missing = [{"object": a["name"], "ref": m["name"], "status": m["status"]}
               for a in analyses for m in a["missing_refs"]]
    external = [{"object": a["name"], "ref": e["name"], "kind": e["kind"]}
                for a in analyses for e in a["external_refs"]]
    unused_tables = sorted(a["name"] for a in analyses
                           if a["object_type"] == "table" and a["used_by_count"] == 0)
    standalone = sorted(a["name"] for a in analyses
                        if a["dep_count"] == 0 and a["used_by_count"] == 0)
    hubs = sorted((a for a in analyses if a["impact_count"] > 0),
                  key=lambda a: (-a["impact_count"], -a["used_by_count"], a["name"].lower()))[:10]

    return {
        "edge_count": len(edges),
        "edges": [{"source": s, "target": t, "kinds": [k for k in KINDS if k in ks]}
                  for (s, t), ks in sorted(edges.items(), key=lambda e: (e[0][0].lower(), e[0][1].lower()))],
        "kind_counts": dict(kind_counts),
        "objects_with_deps": sum(1 for a in analyses if a["dep_count"]),
        "wave_count": len(wave_list),
        "waves": wave_list,
        "cycles": cycles,
        "missing": missing,
        "external": external,
        "unused_tables": unused_tables,
        "standalone": standalone,
        "hubs": [{"name": a["name"], "type": a["object_type"], "impact": a["impact_count"],
                  "used_by": a["used_by_count"]} for a in hubs],
    }


def dependency_csv(analyses: list[dict]) -> str:
    """Edge list for Excel: one row per object -> dependency."""
    import csv
    import io
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow(["Object", "Object Type", "Depends On", "Dependency Type", "Relationship",
                "Object Wave", "Dependency Wave", "Circular"])
    by_name = {a["name"]: a for a in analyses}
    for a in analyses:
        for d in a.get("depends_on", []):
            t = by_name.get(d["name"], {})
            w.writerow([a["name"], a["object_type"], d["name"], d["type"],
                        ", ".join(KIND_LABEL.get(k, k) for k in d["kinds"]),
                        a.get("migration_wave", ""), t.get("migration_wave", ""),
                        "Yes" if a.get("in_cycle") and a.get("cycle_group") == t.get("cycle_group") else ""])
        for m in a.get("missing_refs", []):
            w.writerow([a["name"], a["object_type"], m["name"], "not found", m["status"],
                        a.get("migration_wave", ""), "", ""])
        for e in a.get("external_refs", []):
            w.writerow([a["name"], a["object_type"], e["name"], "external", e["kind"],
                        a.get("migration_wave", ""), "", ""])
    return "﻿" + out.getvalue()
