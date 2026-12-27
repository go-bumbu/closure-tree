package closuretree

import (
	"errors"
	"fmt"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// ErrNoAncestors is returned when no ancestors are given to SubtreeIDs or SubtreeIDsOf. An empty
// list selects nothing, so it is an error rather than an empty subquery.
var ErrNoAncestors = errors.New("no ancestors given")

// SubtreeIDs returns a subquery that selects the ids of the nodes in the subtrees of the given
// ancestors, for the caller to embed in its own query. It executes nothing. The output column is
// named descendant_id; that name is public API and stays stable. Embed it as
//
//	db.Where("fk IN (?)", sub)
//
// The returned value is a raw statement for embedding: conditions chained on it (Where, Limit,
// Order) are ignored, so put them in the outer query. It can also be executed directly with Scan.
//
// By default the subtree of each ancestor includes the ancestor itself (from depth 0, with no upper
// limit). Ancestor 0 is the virtual root and stands for every node of the tenant. Duplicate and
// overlapping ancestors are fine; the subquery is meant for IN and does not remove duplicate ids
// itself.
//
// SubtreeIDs honours the read options Filter, Unfiltered, PerNode and DepthRange; the others are
// ignored. With a filter and without PerNode a node is left out when it or any node between it and
// the requested ancestor does not match; the requested ancestor must match too, also when the depth
// range leaves the ancestor itself out. With PerNode only the node itself is tested. A requested
// ancestor that does not match selects nothing in the pruning form.
//
// The slice form binds one value per ancestor, within the databases' limits of bound values
// (SQLite 32766, MariaDB 65535 per statement). Use SubtreeIDsOf for large sets.
//
// On PostgreSQL the subquery holds the ancestor ids and the depth bounds as literals, so that
// PostgreSQL plans for them: a prepared statement that PostgreSQL runs with a generic plan, made
// without the values, read the subtree of the virtual root 15 times slower. So each distinct list
// of ancestors gives your outer query a distinct SQL text. In gorm's PrepareStmt mode that is one
// cached prepared statement per list. If your outer query runs in that mode, build the Tree on a
// handle in that mode as well: the Tree then keeps the values bound. Bound values on PostgreSQL are
// limited to 65535 per statement, and gorm rewrites the placeholders of an embedded subquery one
// by one, which gets slow beyond a few thousand values: about 0.1 s for 10,000 and 1 s for 30,000.
//
// With a filter the subquery reads the node table. MariaDB accepts that inside an UPDATE or DELETE
// on the node table, MySQL (accepted, untested) rejects it (error 1093); to keep such a statement
// portable, wrap it as "IN (SELECT descendant_id FROM (?) AS sub)". Do not put a LIMIT inside it
// (MariaDB error 1235); page in the outer query.
func (ct *Tree) SubtreeIDs(tenant string, ancestors []uint, opts ...ReadOption) (*gorm.DB, error) {
	tenant, err := validateTenant(tenant)
	if err != nil {
		return nil, err
	}
	if len(ancestors) == 0 {
		return nil, ErrNoAncestors
	}
	return ct.subtree(tenant, ancestors, opts)
}

// SubtreeIDsOf is SubtreeIDs with the ancestors given as a subquery that selects a single column of
// node ids. A nil subquery is ErrNoAncestors, and a subquery whose Error is set returns that error,
// because gorm would render it as nothing and the statement would read IN (). The subquery must be
// one that gorm can render on its own, built with Table, Model or Raw: the builder renders it once
// in a dry run and returns an error when that fails. Everything else is as in SubtreeIDs, also that
// the returned value is for embedding.
func (ct *Tree) SubtreeIDsOf(tenant string, ancestors *gorm.DB, opts ...ReadOption) (*gorm.DB, error) {
	tenant, err := validateTenant(tenant)
	if err != nil {
		return nil, err
	}
	if ancestors == nil {
		return nil, ErrNoAncestors
	}
	if ancestors.Error != nil {
		return nil, ancestors.Error
	}
	if err := renderable(ancestors); err != nil {
		return nil, err
	}
	return ct.subtree(tenant, ancestors, opts)
}

// renderable renders a subquery once in a dry-run session with a silent logger and returns an error
// when that fails or produces no SQL. gorm renders a subquery that cannot be built (for example a
// model it cannot parse) as nothing, and the statement would read IN ().
func renderable(sub *gorm.DB) error {
	var rows []map[string]any
	dry := sub.Session(&gorm.Session{DryRun: true, Logger: logger.Discard}).Find(&rows)
	if dry.Error != nil {
		return fmt.Errorf("the ancestors subquery cannot be rendered: %w", dry.Error)
	}
	if dry.Statement.SQL.Len() == 0 {
		return errors.New("the ancestors subquery cannot be rendered: it produces no SQL")
	}
	return nil
}

func (ct *Tree) subtree(tenant string, ancestors any, opts []ReadOption) (*gorm.DB, error) {
	p, err := ct.planRead(opts)
	if err != nil {
		return nil, err
	}
	depth := depthRange{min: 0, max: -1}
	if p.depth != nil {
		depth = *p.depth
	}
	sqlstr, args := ct.subtreeSQL(p, tenant, ancestors, depth)
	return ct.subquery(sqlstr, args), nil
}

// subquery wraps a statement as a *gorm.DB that executes nothing by itself: a fresh session of the
// Tree's database with the statement set by Raw. gorm renders it into the statement it is passed to.
// The final Session makes every use start from a copy of the statement; without it, a direct run
// such as Scan clears the SQL, and the value would render as nothing afterwards.
func (ct *Tree) subquery(sql string, args []any) *gorm.DB {
	return ct.db.Session(&gorm.Session{NewDB: true}).Raw(sql, args...).Session(&gorm.Session{})
}

// ClosurePairs returns a subquery that selects the closure rows of the tenant as the columns
// ancestor_id, descendant_id and depth, for the caller to join or aggregate. It executes nothing.
// The three column names are public API and stay stable. It is meant as a derived table, for
// aggregates per ancestor, for example the number of nodes in each subtree:
//
//	db.Table("(?) AS cp", pairs).Select("cp.ancestor_id, COUNT(*)").Group("cp.ancestor_id")
//
// The returned value is for embedding, as that of SubtreeIDs: conditions chained on it are ignored.
//
// Every node is paired with itself at depth 0 and with each of its descendants. ClosurePairs honours
// the read options Filter, Unfiltered, DepthRange, ForAncestors and IncludeVirtualRoot; the others
// are ignored. With a filter the descendant and the ancestor must both match; nodes in between are
// not checked, and the virtual root always matches. ForAncestors restricts the ancestors and binds
// one value per id; ForAncestors without ids selects nothing. The virtual root (ancestor 0) appears
// when ForAncestors names it, and without ForAncestors only with IncludeVirtualRoot. By default the
// depth range starts at depth 0 (the node itself) and has no upper limit.
//
// Without ForAncestors the statement reads the tenant's closure rows through the closure table's
// index on the tenant; for a tenant that holds most of the closure table the databases read the
// whole table instead. ForAncestors limits the read to the closure rows of those ancestors. With a
// filter the statement also reads the node table, so MySQL (accepted, untested) rejects it inside an
// UPDATE or DELETE on the node table (error 1093); wrap it as SubtreeIDs describes.
func (ct *Tree) ClosurePairs(tenant string, opts ...ReadOption) (*gorm.DB, error) {
	tenant, err := validateTenant(tenant)
	if err != nil {
		return nil, err
	}
	p, err := ct.planRead(opts)
	if err != nil {
		return nil, err
	}
	depth := depthRange{min: 0, max: -1}
	if p.depth != nil {
		depth = *p.depth
	}
	sqlstr, args := ct.pairsSQL(p, tenant, depth)
	return ct.subquery(sqlstr, args), nil
}
