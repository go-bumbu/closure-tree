package closuretree

import (
	"fmt"
	"strconv"
	"strings"

	"gorm.io/gorm"
)

// sqlBuf collects SQL text and its bound arguments in the order they appear.
type sqlBuf struct {
	b    strings.Builder
	args []any
}

func (s *sqlBuf) add(sql string, args ...any) {
	s.b.WriteString(sql)
	s.args = append(s.args, args...)
}

// intArg returns the SQL for the integer v: a placeholder and v as its argument, or, on PostgreSQL,
// the literal itself and no argument. Use it for the node ids and depth bounds that decide how
// many closure rows a statement reads. The pgx driver behind gorm prepares each statement once per
// connection and runs it again with new arguments, and after five runs PostgreSQL may switch to a
// generic plan, made without the values. Such a plan cannot tell the virtual root, the ancestor of
// every node, from a leaf: a read of all 500,000 nodes of a tree ran in 4.5 s instead of 0.35 s.
// A literal makes PostgreSQL plan for the value. An integer literal needs no quoting, so this is
// safe for any value. With gorm's PrepareStmt mode on the Tree's handle, which keeps one prepared
// statement per SQL text, the values stay bound, so that the number of statements the Tree runs
// does not grow with the number of node ids. The check sees only the Tree's handle: a SubtreeIDs
// subquery embedded in a caller's query in that mode still holds literals (see SubtreeIDs).
func (ct *Tree) intArg(v int64) (string, []any) {
	if !ct.literalInts() {
		return "?", []any{v}
	}
	return strconv.FormatInt(v, 10), nil
}

// literalInts reports whether intArg writes literals.
func (ct *Tree) literalInts() bool {
	if ct.dialect != dialectPostgres || ct.db.PrepareStmt {
		return false
	}
	switch ct.db.Statement.ConnPool.(type) {
	case *gorm.PreparedStmtDB, *gorm.PreparedStmtTX:
		return false
	}
	return true
}

// idArg is intArg for a node id.
func (ct *Tree) idArg(id uint) (string, []any) {
	if !ct.literalInts() {
		return "?", []any{id}
	}
	return strconv.FormatUint(uint64(id), 10), nil
}

// idsArg returns the SQL for an IN list of node ids, to follow "IN ": a placeholder that gorm
// expands, or, where intArg writes literals, the literal list in parentheses.
func (ct *Tree) idsArg(ids []uint) (string, []any) {
	if !ct.literalInts() || len(ids) == 0 {
		return "?", []any{ids}
	}
	var b strings.Builder
	b.WriteByte('(')
	for i, id := range ids {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatUint(uint64(id), 10))
	}
	b.WriteByte(')')
	return b.String(), nil
}

// quoteCol returns alias.column quoted with the dialect's quoting.
func (ct *Tree) quoteCol(alias, column string) string {
	var b strings.Builder
	ct.db.QuoteTo(&b, alias+"."+column)
	return b.String()
}

// quoteTable returns the table name quoted with the dialect's quoting.
func (ct *Tree) quoteTable(name string) string {
	var b strings.Builder
	ct.db.QuoteTo(&b, name)
	return b.String()
}

// selectList returns the quoted, comma-separated columns qualified by alias,
// e.g. `"nodes"."node_id", "nodes"."name"`, or `<alias>.*` when columns is nil.
func (ct *Tree) selectList(alias string, columns []string) string {
	if columns == nil {
		return alias + ".*"
	}
	parts := make([]string, len(columns))
	for i, c := range columns {
		parts[i] = ct.quoteCol(alias, c)
	}
	return strings.Join(parts, ", ")
}

// matchSQL renders conds as one parenthesised predicate over alias, joined with AND.
// It returns "" and nil when conds is empty.
func (ct *Tree) matchSQL(alias string, conds []resolvedCond) (string, []any) {
	if len(conds) == 0 {
		return "", nil
	}
	var s sqlBuf
	s.b.WriteString("(")
	for i, c := range conds {
		if i > 0 {
			s.b.WriteString(" AND ")
		}
		col := ct.quoteCol(alias, c.column)
		switch c.op {
		case opEq:
			s.add(col+" = ?", c.values[0])
		case opIsNull:
			s.add(col + " IS NULL")
		case opNotNull:
			s.add(col + " IS NOT NULL")
		case opIn:
			if len(c.values) == 0 {
				s.add("1 = 0")
				continue
			}
			s.add(col+" IN ?", c.values)
		default:
			panic(fmt.Sprintf("closuretree: unknown filter operator %d", c.op))
		}
	}
	s.b.WriteString(")")
	return s.b.String(), s.args
}

// notMatchSQL renders "the predicate is not true", which includes NULL:
// CASE WHEN <matchSQL> THEN 0 ELSE 1 END = 1. Only called with at least one cond.
func (ct *Tree) notMatchSQL(alias string, conds []resolvedCond) (string, []any) {
	sql, args := ct.matchSQL(alias, conds)
	return "CASE WHEN " + sql + " THEN 0 ELSE 1 END = 1", args
}

// getNodeSQL selects one node by id, with its parent computed from the closure rows. The computed
// parent is the last column, so it wins over a leftover physical parent_id column when gorm scans.
func (ct *Tree) getNodeSQL(p *readPlan, nodeID uint, tenant string) (string, []any) {
	var s sqlBuf
	s.add("SELECT " + ct.selectList("nodes", p.columns) + ", parent_rel.ancestor_id AS parent_id\n")
	s.add("FROM " + ct.nodesTbl + " AS nodes\n")
	s.add("LEFT JOIN " + ct.relationsTbl + " AS parent_rel\n")
	s.add("  ON parent_rel.descendant_id = nodes.node_id\n")
	s.add("  AND parent_rel.depth = 1\n")
	s.add("  AND parent_rel.tenant = nodes.tenant\n")
	s.add("WHERE nodes.node_id = ? AND nodes.tenant = ?", nodeID, tenant)
	if filter, fargs := ct.matchSQL("nodes", p.conds); filter != "" {
		s.add(" AND "+filter, fargs...)
	}
	s.add("\nLIMIT 1")
	return s.b.String(), s.args
}

// findChildSQL selects the first direct child (depth 1) of parentID that satisfies whereSQL, the
// caller's match conditions over the alias nodes. child_rel.ancestor_id is the direct parent id (0
// for a root node), named parent_id so the read-only Node.ParentId is filled as in GetNode.
func (ct *Tree) findChildSQL(p *readPlan, parentID uint, tenant, whereSQL string, whereArgs []any) (string, []any) {
	var s sqlBuf
	s.add("SELECT " + ct.selectList("nodes", p.columns) + ", child_rel.ancestor_id AS parent_id\n")
	s.add("FROM " + ct.nodesTbl + " AS nodes\n")
	s.add("JOIN " + ct.relationsTbl + " AS child_rel" + ct.childIndexHint() + "\n")
	s.add("  ON child_rel.descendant_id = nodes.node_id\n")
	s.add("  AND child_rel.depth = 1\n")
	s.add("  AND child_rel.tenant = nodes.tenant\n")
	// The parent stays bound, unlike in the subtree reads: a child lookup reads few rows for any
	// parent, and an import calls GetOrAdd under many parents, where a literal would make pgx
	// prepare a new statement for nearly every call.
	s.add("WHERE child_rel.ancestor_id = ? AND child_rel.tenant = ? AND nodes.tenant = ?", parentID, tenant, tenant)
	s.add(" AND "+whereSQL, whereArgs...)
	if filter, fargs := ct.matchSQL("nodes", p.conds); filter != "" {
		s.add(" AND "+filter, fargs...)
	}
	s.add("\nORDER BY nodes.sort_order ASC, nodes.node_id ASC\nLIMIT 1")
	return s.b.String(), s.args
}

// descMode says what descendantsSQL selects.
type descMode uint8

const (
	descIDs  descMode = iota // node_id, ordered
	descRows                 // the plan's columns and, last, the parent, ordered
	treeRows                 // as descRows, unordered, and only nodes that have a parent row
	treeIDs                  // node_id, parent and sort_order, unordered, as treeRows
)

// descendantsSQL selects the descendants of parent down to maxDepth levels. descIDs and descRows
// order them by depth, then sort_order and node id; the tree modes leave the order to the caller,
// which sorts the siblings itself. The parent is computed from the closure row at depth 1. The tree
// modes join it, so a node without one is not read, as a walk down the depth-1 rows would not reach
// it; descRows reads such a node with parent 0.
func (ct *Tree) descendantsSQL(p *readPlan, mode descMode, parent uint, maxDepth int, tenant string) (string, []any) {
	var s sqlBuf
	switch mode {
	case descIDs:
		s.add("SELECT nodes.node_id\n")
	case treeIDs:
		s.add("SELECT nodes.node_id, parent_rel.ancestor_id, nodes.sort_order\n")
	default:
		s.add("SELECT " + ct.selectList("nodes", p.columns) + ", parent_rel.ancestor_id AS parent_id\n")
	}
	s.add("FROM " + ct.nodesTbl + " AS nodes\n")
	s.add("JOIN " + ct.relationsTbl + " AS ct ON ct.descendant_id = nodes.node_id AND ct.tenant = nodes.tenant\n")
	if mode != descIDs {
		join := "JOIN "
		if mode == descRows {
			join = "LEFT JOIN "
		}
		s.add(join + ct.relationsTbl + " AS parent_rel\n")
		s.add("  ON parent_rel.descendant_id = nodes.node_id\n")
		s.add("  AND parent_rel.depth = 1\n")
		s.add("  AND parent_rel.tenant = nodes.tenant\n")
	}
	pSQL, pArgs := ct.idArg(parent)
	dSQL, dArgs := ct.intArg(int64(maxDepth))
	s.add("WHERE ct.ancestor_id = "+pSQL, pArgs...)
	s.add(" AND ct.depth > 0 AND ct.depth <= "+dSQL, dArgs...)
	s.add(" AND nodes.tenant = ?", tenant)
	if len(p.conds) > 0 {
		if p.perNode {
			filter, fargs := ct.matchSQL("nodes", p.conds)
			s.add("\n  AND "+filter, fargs...)
		} else {
			ct.pruneSQL(&s, p, parent, tenant)
		}
	}
	if mode == descIDs || mode == descRows {
		s.add("\nORDER BY ct.depth, nodes.sort_order ASC, nodes.node_id ASC")
	}
	return s.b.String(), s.args
}

// pruneSQL adds to s the condition of a read without PerNode over the subtree of parent: a node
// is rejected when any node on the path from parent down to it, both ends included, does not
// match. Such a node, a blocker, is a node of the subtree of parent, parent included, that does not
// match; the rejected nodes are the subtree of each blocker. The virtual root has no node row, so
// it is never a blocker. The outer query reads the candidate as nodes.
//
// The blockers of a filter that most nodes match are few, so the condition reads the subtree once
// to find them, and then only their subtrees. An earlier form walked the ancestors of each
// candidate, several closure rows and node rows per candidate, which made a filtered read of a
// large subtree four to six times slower than the unfiltered one on SQLite and MariaDB. Each
// database gets the form it plans well. SQLite runs NOT IN with an uncorrelated subquery once, and
// keeps its join order with CROSS JOIN: without it, on tables without statistics, it scans the
// tenant's closure rows. PostgreSQL gets NOT EXISTS, which it plans as an anti-join: a NOT IN with a
// subquery is a hashed subplan only while the planner expects it to fit in work_mem, and is
// otherwise run once per candidate. MariaDB plans the NOT EXISTS form as well as the NOT IN form.
func (ct *Tree) pruneSQL(s *sqlBuf, p *readPlan, parent uint, tenant string) {
	notMatch, nargs := ct.notMatchSQL("b", p.conds)
	if ct.dialect == dialectSQLite {
		s.add("\n  AND nodes.node_id NOT IN (\n")
		s.add("    SELECT bd.descendant_id\n")
		s.add("    FROM " + ct.relationsTbl + " AS bc\n")
		s.add("    CROSS JOIN " + ct.nodesTbl + " AS b ON b.node_id = bc.descendant_id AND b.tenant = bc.tenant\n")
		s.add("    CROSS JOIN " + ct.relationsTbl + " AS bd ON bd.ancestor_id = b.node_id AND bd.tenant = b.tenant\n")
		s.add("    WHERE bc.ancestor_id = ? AND bc.tenant = ?\n", parent, tenant)
		s.add("      AND "+notMatch+"\n  )", nargs...)
		return
	}
	s.add("\n  AND NOT EXISTS (\n")
	s.add("    SELECT 1\n")
	s.add("    FROM " + ct.relationsTbl + " AS bd\n")
	s.add("    JOIN " + ct.nodesTbl + " AS b ON b.node_id = bd.ancestor_id AND b.tenant = bd.tenant\n")
	pSQL, pArgs := ct.idArg(parent)
	s.add("    JOIN "+ct.relationsTbl+" AS bc ON bc.descendant_id = b.node_id AND bc.tenant = b.tenant AND bc.ancestor_id = "+pSQL+"\n", pArgs...)
	s.add("    WHERE bd.descendant_id = nodes.node_id AND bd.tenant = nodes.tenant\n")
	s.add("      AND "+notMatch+"\n  )", nargs...)
}

// childIndexHint returns, on SQLite, the hint " INDEXED BY <index>" for an alias of the closure
// table that looks up the children of given nodes (ancestor_id = ?, depth = 1): it makes SQLite
// read the closure table's (ancestor_id, tenant, depth) index. Without statistics SQLite reads the
// unique (ancestor_id, descendant_id, tenant, depth) index instead, because it covers the
// statement, and then scans every descendant of the node to find the few at depth 1: for the
// virtual root, every node of the tenant (21 ms per statement on a tree of 500,000 nodes, against
// 0.1 ms with the hint). A closure table without that index, one Migrate has not migrated, fails
// the statement with "no such index". The other databases get no hint.
func (ct *Tree) childIndexHint() string {
	if ct.dialect == dialectSQLite {
		return " INDEXED BY " + ct.ancIdx
	}
	return ""
}

// orderedJoin returns the inner join keyword that keeps the tables in their written order, for a
// statement whose sensible order is the written one, as from the closure rows of a list of ids to
// their nodes. On tables without statistics SQLite and MariaDB otherwise may reorder it and scan
// every node of the tenant. SQLite keeps the order of a CROSS JOIN, MariaDB that of a STRAIGHT_JOIN;
// PostgreSQL plans these statements well with a plain JOIN.
func (ct *Tree) orderedJoin() string {
	switch ct.dialect {
	case dialectSQLite:
		return "CROSS JOIN"
	case dialectMariaDB:
		return "STRAIGHT_JOIN"
	default:
		return "JOIN"
	}
}

// nodeExistsSQL selects 1 when the node exists in the tenant and matches the plan's conditions, so
// a start node that does not match the filter counts as not found.
func (ct *Tree) nodeExistsSQL(p *readPlan, nodeID uint, tenant string) (string, []any) {
	var s sqlBuf
	s.add("SELECT 1 FROM " + ct.nodesTbl + " AS nodes\n")
	s.add("WHERE nodes.node_id = ? AND nodes.tenant = ?", nodeID, tenant)
	if filter, fargs := ct.matchSQL("nodes", p.conds); filter != "" {
		s.add(" AND "+filter, fargs...)
	}
	s.add("\nLIMIT 1")
	return s.b.String(), s.args
}

// ancestorsSQL selects the ancestors of nodeID, root first, leaving out the node itself and the
// virtual root (it has no node row, so the join drops it). Ancestors that do not match the plan's
// conditions are skipped. With idsOnly it selects node_id; otherwise the plan's columns and, last,
// the parent computed from the closure rows.
func (ct *Tree) ancestorsSQL(p *readPlan, idsOnly bool, nodeID uint, tenant string) (string, []any) {
	var s sqlBuf
	if idsOnly {
		s.add("SELECT nodes.node_id\n")
	} else {
		s.add("SELECT " + ct.selectList("nodes", p.columns) + ", parent_rel.ancestor_id AS parent_id\n")
	}
	s.add("FROM " + ct.relationsTbl + " AS ct\n")
	s.add(ct.orderedJoin() + " " + ct.nodesTbl + " AS nodes ON nodes.node_id = ct.ancestor_id AND nodes.tenant = ct.tenant\n")
	if !idsOnly {
		s.add("LEFT JOIN " + ct.relationsTbl + " AS parent_rel\n")
		s.add("  ON parent_rel.descendant_id = nodes.node_id AND parent_rel.depth = 1 AND parent_rel.tenant = nodes.tenant\n")
	}
	s.add("WHERE ct.descendant_id = ? AND ct.tenant = ? AND ct.depth > 0", nodeID, tenant)
	if filter, fargs := ct.matchSQL("nodes", p.conds); filter != "" {
		s.add(" AND "+filter, fargs...)
	}
	s.add("\nORDER BY ct.depth DESC")
	return s.b.String(), s.args
}

// childCountsSQL counts the direct children (closure rows at depth 1) of each id, grouped by id.
// The node table is joined only when the plan has conditions, to test the children against them;
// the parent is never tested. Ids with no counted child have no row.
func (ct *Tree) childCountsSQL(p *readPlan, ids []uint, tenant string) (string, []any) {
	var s sqlBuf
	s.add("SELECT r.ancestor_id, COUNT(*)\n")
	s.add("FROM " + ct.relationsTbl + " AS r" + ct.childIndexHint() + "\n")
	filter, fargs := ct.matchSQL("child", p.conds)
	if filter != "" {
		s.add(ct.orderedJoin() + " " + ct.nodesTbl + " AS child ON child.node_id = r.descendant_id AND child.tenant = r.tenant\n")
	}
	s.add("WHERE r.tenant = ? AND r.depth = 1 AND r.ancestor_id IN ?", tenant, ids)
	if filter != "" {
		s.add(" AND "+filter, fargs...)
	}
	s.add("\nGROUP BY r.ancestor_id")
	return s.b.String(), s.args
}

// subtreeSQL selects the column descendant_id of the closure rows below the requested ancestors,
// within the depth range. ancestors is a []uint (bound as a list) or a *gorm.DB (rendered by gorm as
// a subquery). With conditions and PerNode each candidate must match; with conditions and without
// PerNode a candidate is rejected when any node on the path from the requested ancestor down to it,
// both ends included, does not match (the rule of descendantsSQL, with r as the outer alias).
// Without conditions only the closure table is read.
func (ct *Tree) subtreeSQL(p *readPlan, tenant string, ancestors any, depth depthRange) (string, []any) {
	var s sqlBuf
	s.add("SELECT r.descendant_id\n")
	s.add("FROM " + ct.relationsTbl + " AS r\n")
	filter, fargs := ct.matchSQL("n", p.conds)
	if filter != "" && p.perNode {
		s.add(ct.orderedJoin() + " " + ct.nodesTbl + " AS n ON n.node_id = r.descendant_id AND n.tenant = r.tenant\n")
	}
	ancSQL, ancArgs := "(?)", []any{ancestors}
	if ids, isList := ancestors.([]uint); isList {
		ancSQL, ancArgs = ct.idsArg(ids)
	}
	in := "r.ancestor_id IN " + ancSQL
	s.add("WHERE r.tenant = ? AND ", tenant)
	s.add(in, ancArgs...)
	minSQL, minArgs := ct.intArg(int64(depth.min))
	s.add(" AND r.depth >= "+minSQL, minArgs...)
	if depth.max >= 0 {
		maxSQL, maxArgs := ct.intArg(int64(depth.max))
		s.add(" AND r.depth <= "+maxSQL, maxArgs...)
	}
	if filter == "" {
		return s.b.String(), s.args
	}
	if p.perNode {
		s.add("\n  AND "+filter, fargs...)
		return s.b.String(), s.args
	}
	// The check walks the candidate's own ancestors: a node that does not match on that path lies
	// below the requested ancestor when its distance to the candidate is at most r.depth. Two
	// faster-looking forms measured far slower here, on a tree of 500,000 nodes: a join to the
	// subtree of the correlated r.ancestor_id, as pruneSQL has with its one parent, made PostgreSQL
	// read that subtree per candidate (more than 30 minutes under the virtual root), and on SQLite an
	// uncorrelated NOT IN of (ancestor, blocked node) pairs, embedded in the caller's query, took 390 s
	// for one level-1 subtree, against 1.7 s for this form.
	notMatch, nargs := ct.notMatchSQL("b", p.conds)
	s.add("\n  AND NOT EXISTS (\n")
	s.add("    SELECT 1\n")
	s.add("    FROM " + ct.relationsTbl + " AS bd\n")
	s.add("    JOIN " + ct.nodesTbl + " AS b ON b.node_id = bd.ancestor_id AND b.tenant = bd.tenant\n")
	s.add("    WHERE bd.descendant_id = r.descendant_id AND bd.tenant = r.tenant\n")
	s.add("      AND bd.depth <= r.depth\n")
	s.add("      AND "+notMatch+"\n  )", nargs...)
	return s.b.String(), s.args
}

// pairsSQL selects ancestor_id, descendant_id and depth of the closure rows within the depth range.
// ForAncestors restricts the ancestors, and selects the virtual root (ancestor 0) when it names it;
// ForAncestors without ids selects nothing. Without ForAncestors the virtual root is left out unless
// the plan asks for it. With conditions the node table is joined
// twice: the descendant must match, and so must the ancestor, except the virtual root, which has no
// node row and always matches. Nodes in between are not checked, and PerNode is not used.
func (ct *Tree) pairsSQL(p *readPlan, tenant string, depth depthRange) (string, []any) {
	var s sqlBuf
	s.add("SELECT r.ancestor_id, r.descendant_id, r.depth\n")
	s.add("FROM " + ct.relationsTbl + " AS r\n")
	descMatch, dargs := ct.matchSQL("d", p.conds)
	ancMatch, aargs := ct.matchSQL("a", p.conds)
	if descMatch != "" {
		s.add(ct.orderedJoin() + " " + ct.nodesTbl + " AS d ON d.node_id = r.descendant_id AND d.tenant = r.tenant\n")
		s.add("LEFT JOIN " + ct.nodesTbl + " AS a ON a.node_id = r.ancestor_id AND a.tenant = r.tenant\n")
	}
	s.add("WHERE r.tenant = ? AND r.depth >= ?", tenant, depth.min)
	if depth.max >= 0 {
		s.add(" AND r.depth <= ?", depth.max)
	}
	if !p.virtualRoot && !p.hasAncestors {
		s.add(" AND r.ancestor_id <> 0")
	}
	switch {
	case p.hasAncestors && len(p.ancestors) == 0:
		s.add(" AND 1 = 0")
	case p.hasAncestors:
		s.add(" AND r.ancestor_id IN ?", p.ancestors)
	}
	if descMatch != "" {
		s.add("\n  AND "+descMatch, dargs...)
		s.add(" AND (r.ancestor_id = 0 OR "+ancMatch+")", aargs...)
	}
	return s.b.String(), s.args
}
