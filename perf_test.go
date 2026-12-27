package closuretree_test

// Benchmarks on a large tree, shaped like a tag tree of a media library: tags (classification,
// colours, sizes, years, ...) are nodes, and media files are rows of their own table attached to
// tags through a many2many join table.
//
// They are skipped unless CT_PERF_NODES is set, because building the data set takes minutes:
//
//	CT_PERF_NODES=500000 CT_PERF_FILES=1000000 go test -run '^$' -bench BenchmarkLarge -benchtime 3x -timeout 2h
//	CT_PERF_NODES=500000 go test -run '^$' -bench BenchmarkLarge -benchtime 3x -timeout 2h -alldbs
//
// CT_PERF_FILES is the number of media files (default: CT_PERF_NODES), each attached to three
// tags. On SQLite the data set is kept in CT_PERF_DIR (default: the OS temp dir) and reused by the
// next run with the same sizes; PostgreSQL and MariaDB build it in every run.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	sqliteNoCgo "github.com/glebarez/sqlite"
	closuretree "github.com/go-bumbu/closure-tree"
	"github.com/go-bumbu/testdbs"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	sqliteCgo "gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// perfTag is a tag of the media library.
type perfTag struct {
	closuretree.Node
	Name     string
	Kind     string
	Children []*perfTag `gorm:"-"`
}

// perfFile is a media file attached to tags.
type perfFile struct {
	ID   uint `gorm:"primaryKey"`
	Path string
	Tags []*perfTag `gorm:"many2many:perf_file_tags;"`
}

// perfTagFlat is a smaller element type, copied field by field.
type perfTagFlat struct {
	NodeId uint
	Name   string
}

const (
	perfTenant = "media"
	perfFanout = 8 // children per tag; the first perfFanout ids are the roots
)

// perfParent returns the parent of tag id in the perf tree: ids 1..8 are roots, and the parent of
// id i > 8 is (i-9)/8+1, so every tag has eight children until the ids run out.
func perfParent(id uint) uint {
	if id <= perfFanout {
		return 0
	}
	return (id-perfFanout-1)/perfFanout + 1
}

// perfFirstChild returns the first child id of id.
func perfFirstChild(id uint) uint { return perfFanout*id + 1 }

type perfSet struct {
	gdb   *gorm.DB
	ct    *closuretree.Tree
	nodes uint
	files uint
	// targets
	deep   uint // a tag at the deepest full level
	level1 uint // a root: 1/8 of the tree
	level2 uint // 1/64 of the tree
	level3 uint // 1/512 of the tree
	level4 uint // 1/4096 of the tree, the subtree moved back and forth
}

var (
	perfMu   sync.Mutex
	perfSets = map[string]*perfSet{}
)

func perfSizes(b *testing.B) (nodes, files uint) {
	b.Helper()
	n, err := strconv.ParseUint(os.Getenv("CT_PERF_NODES"), 10, 32)
	if err != nil || n == 0 {
		b.Skip("set CT_PERF_NODES to run the large benchmarks")
	}
	f := n
	if s := os.Getenv("CT_PERF_FILES"); s != "" {
		if f, err = strconv.ParseUint(s, 10, 32); err != nil {
			b.Fatalf("CT_PERF_FILES: %v", err)
		}
	}
	return uint(n), uint(f)
}

// perfDBs returns the databases to run on: the two SQLite drivers on files of their own, and the
// slow databases of testdbs when -alldbs is set.
func perfDBs(b *testing.B, nodes, files uint) []struct {
	name string
	open func() (*gorm.DB, bool) // the database and whether it already holds the data set
} {
	b.Helper()
	dir := os.Getenv("CT_PERF_DIR")
	if dir == "" {
		dir = os.TempDir()
	}
	type entry = struct {
		name string
		open func() (*gorm.DB, bool)
	}
	sqliteOpen := func(name string, dial func(string) gorm.Dialector) func() (*gorm.DB, bool) {
		return func() (*gorm.DB, bool) {
			file := filepath.Join(dir, fmt.Sprintf("ct_perf_%s_%d_%d.sqlite", name, nodes, files))
			gdb, err := gorm.Open(dial(file+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_busy_timeout=5000&_journal_mode=WAL"),
				&gorm.Config{Logger: logger.Discard})
			if err != nil {
				b.Fatal(err)
			}
			var done int64
			gdb.Raw("SELECT COUNT(*) FROM sqlite_master WHERE name = 'perf_done'").Scan(&done)
			return gdb, done > 0
		}
	}
	out := []entry{
		{"SqliteNoCgo", sqliteOpen("nocgo", sqliteNoCgo.Open)},
		{"SqliteCgo", sqliteOpen("cgo", sqliteCgo.Open)},
	}
	// A database of its own, named by CT_PERF_PG_DSN or CT_PERF_MARIA_DSN, keeps the data set between
	// runs, as the SQLite files do.
	external := func(dial gorm.Dialector) func() (*gorm.DB, bool) {
		return func() (*gorm.DB, bool) {
			gdb, err := gorm.Open(dial, &gorm.Config{Logger: logger.Discard})
			if err != nil {
				b.Fatal(err)
			}
			var n int64
			ready := gdb.Raw("SELECT COUNT(*) FROM perf_done").Scan(&n).Error == nil
			return gdb, ready
		}
	}
	if dsn := os.Getenv("CT_PERF_PG_DSN"); dsn != "" {
		out = append(out, entry{"postgres", external(postgres.Open(dsn))})
	}
	if dsn := os.Getenv("CT_PERF_MARIA_DSN"); dsn != "" {
		out = append(out, entry{"mariadb", external(mysql.Open(dsn))})
	}
	for _, db := range testdbs.DBs() {
		switch db.DbType() {
		case testdbs.DBTypePostgres, testdbs.DBTypeMariadb:
			out = append(out, entry{db.DbType(), func() (*gorm.DB, bool) {
				gdb := db.ConnDbName("perf")
				gdb.Logger = logger.Discard
				return gdb, false
			}})
		}
	}
	if only := os.Getenv("CT_PERF_DB"); only != "" {
		var kept []entry
		for _, e := range out {
			for _, name := range strings.Split(only, ",") {
				if strings.EqualFold(e.name, name) {
					kept = append(kept, e)
				}
			}
		}
		out = kept
	}
	return out
}

// perfData returns the data set on the database, building it on first use.
func perfData(b *testing.B, name string, open func() (*gorm.DB, bool), nodes, files uint) *perfSet {
	b.Helper()
	perfMu.Lock()
	defer perfMu.Unlock()
	if s, ok := perfSets[name]; ok {
		return s
	}
	gdb, ready := open()
	ct, err := closuretree.New(gdb, perfTag{})
	if err != nil {
		b.Fatal(err)
	}
	s := &perfSet{gdb: gdb, ct: ct, nodes: nodes, files: files}
	if !ready {
		perfBuild(b, name, s)
	}
	// targets: the first tag of each level
	s.level1 = 1
	s.level2 = perfFirstChild(s.level1)
	s.level3 = perfFirstChild(s.level2)
	s.level4 = perfFirstChild(s.level3)
	s.deep = s.level4
	for perfFirstChild(perfFirstChild(s.deep)) <= nodes {
		s.deep = perfFirstChild(s.deep)
	}
	perfSets[name] = s
	return s
}

func perfBuild(b *testing.B, name string, s *perfSet) {
	b.Helper()
	gdb := s.gdb
	for _, tbl := range []string{"perf_file_tags", "perf_files", "perf_done"} {
		gdb.Exec("DROP TABLE IF EXISTS " + tbl)
	}
	dropTreeTables(gdb, perfTag{})
	if err := s.ct.Migrate(); err != nil {
		b.Fatal(err)
	}
	if err := gdb.AutoMigrate(&perfFile{}); err != nil {
		b.Fatal(err)
	}
	// Lookups go from a tag to its files, so the join table gets an index on the tag column.
	if err := gdb.Exec("CREATE INDEX idx_perf_file_tags_tag ON perf_file_tags (perf_tag_node_id)").Error; err != nil {
		b.Fatal(err)
	}
	isPG := gdb.Name() == "postgres"

	start := time.Now()
	kinds := []string{"classification", "colour", "size", "year", "camera", "place", "person", "event"}
	err := gdb.Transaction(func(tx *gorm.DB) error {
		return perfInsert(tx, "perf_tags (node_id, tenant, sort_order, name, kind)", 5, s.nodes, func(i uint) []any {
			return []any{i, perfTenant, 0, "tag" + strconv.FormatUint(uint64(i), 10), kinds[i%uint(len(kinds))]}
		})
	})
	if err != nil {
		b.Fatal(err)
	}
	if isPG {
		gdb.Exec(`SELECT setval(pg_get_serial_sequence('perf_tags', 'node_id'), (SELECT MAX(node_id) FROM perf_tags))`)
	}
	b.Logf("%s: inserted %d tags in %v", name, s.nodes, time.Since(start))

	links := make([]closuretree.ParentLink, s.nodes)
	for i := range links {
		id := uint(i + 1)
		links[i] = closuretree.ParentLink{NodeID: id, ParentID: perfParent(id)}
	}
	start = time.Now()
	if err := s.ct.BuildFromParents(context.Background(), perfTenant, links); err != nil {
		b.Fatal(err)
	}
	b.Logf("%s: BuildFromParents of %d tags in %v", name, s.nodes, time.Since(start))

	start = time.Now()
	err = gdb.Transaction(func(tx *gorm.DB) error {
		if err := perfInsert(tx, "perf_files (id, path)", 2, s.files, func(i uint) []any {
			return []any{i, "/media/img" + strconv.FormatUint(uint64(i), 10) + ".jpg"}
		}); err != nil {
			return err
		}
		// each file gets three distinct tags, spread over the whole tree
		return perfInsert(tx, "perf_file_tags (perf_file_id, perf_tag_node_id)", 2, 3*s.files, func(i uint) []any {
			file := (i-1)/3 + 1
			k := uint64((i - 1) % 3)
			tag := (uint64(file)*2654435761 + k*(uint64(s.nodes)/3+1)) % uint64(s.nodes)
			return []any{file, uint(tag) + 1}
		})
	})
	if err != nil {
		b.Fatal(err)
	}
	if isPG {
		gdb.Exec(`SELECT setval(pg_get_serial_sequence('perf_files', 'id'), (SELECT MAX(id) FROM perf_files))`)
	}
	b.Logf("%s: inserted %d files in %v", name, s.files, time.Since(start))

	switch gdb.Name() {
	case "sqlite":
		// move the build out of the write-ahead log, so that reads do not search it
		gdb.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
	case "postgres":
		gdb.Exec("ANALYZE")
	case "mysql":
		for _, tbl := range []string{"perf_tags", s.ct.ClosureTableName(), "perf_files", "perf_file_tags"} {
			gdb.Exec("ANALYZE TABLE " + tbl)
		}
	}
	if err := gdb.Exec("CREATE TABLE perf_done (x int)").Error; err != nil {
		b.Fatal(err)
	}
}

// perfInsert inserts n rows, numbered 1..n, of cols values each, 500 rows per statement.
func perfInsert(tx *gorm.DB, into string, cols int, n uint, row func(i uint) []any) error {
	const batch = 500
	ph := "(" + strings.TrimSuffix(strings.Repeat("?,", cols), ",") + ")"
	for start := uint(1); start <= n; start += batch {
		end := min(start+batch-1, n)
		var sb strings.Builder
		sb.WriteString("INSERT INTO " + into + " VALUES ")
		args := make([]any, 0, int(end-start+1)*cols)
		for i := start; i <= end; i++ {
			if i > start {
				sb.WriteString(",")
			}
			sb.WriteString(ph)
			args = append(args, row(i)...)
		}
		if err := tx.Exec(sb.String(), args...).Error; err != nil {
			return err
		}
	}
	return nil
}

// TestPerfSQL prints the plan and the time of the statements in the file CT_PERF_SQL, separated by
// lines "---", on the data set of CT_PERF_DB, CT_PERF_NODES and CT_PERF_FILES, each in a transaction
// that is rolled back. It is a tool for reading plans, not a test.
func TestPerfSQL(t *testing.T) {
	file := os.Getenv("CT_PERF_SQL")
	if file == "" {
		t.Skip("set CT_PERF_SQL")
	}
	text, err := os.ReadFile(filepath.Clean(file))
	if err != nil {
		t.Fatal(err)
	}
	gdb, explain := perfSQLOpen(t)
	for _, stmt := range strings.Split(string(text), "\n---\n") {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}
		plan := perfPlan(t, gdb, explain+stmt)
		elapsed, count := perfRun(t, gdb, stmt)
		var sb strings.Builder
		for _, p := range plan {
			sb.WriteString("\n    " + p)
		}
		t.Logf("%v rows=%d\n%s%s", elapsed, count, stmt, sb.String())
	}
}

// perfSQLOpen opens the data set of CT_PERF_DB and returns the prefix that explains a statement; on
// PostgreSQL and MariaDB the explained statement runs.
func perfSQLOpen(t *testing.T) (*gorm.DB, string) {
	t.Helper()
	nodes, _ := strconv.ParseUint(os.Getenv("CT_PERF_NODES"), 10, 32)
	files, _ := strconv.ParseUint(os.Getenv("CT_PERF_FILES"), 10, 32)
	if files == 0 {
		files = nodes
	}
	dir := os.Getenv("CT_PERF_DIR")
	var dial gorm.Dialector
	explain := "EXPLAIN QUERY PLAN "
	switch os.Getenv("CT_PERF_DB") {
	case "SqliteCgo":
		dial = sqliteCgo.Open(filepath.Join(dir, fmt.Sprintf("ct_perf_cgo_%d_%d.sqlite", nodes, files)))
	case "postgres":
		dial, explain = postgres.Open(os.Getenv("CT_PERF_PG_DSN")), "EXPLAIN (ANALYZE, COSTS OFF) "
	case "mariadb":
		dial, explain = mysql.Open(os.Getenv("CT_PERF_MARIA_DSN")), "ANALYZE "
	default:
		dial = sqliteNoCgo.Open(filepath.Join(dir, fmt.Sprintf("ct_perf_nocgo_%d_%d.sqlite", nodes, files)))
	}
	gdb, err := gorm.Open(dial, &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	return gdb, explain
}

// perfPlan runs the explain statement in a transaction that is rolled back and returns its rows as
// text, the columns of a row separated by " | ".
func perfPlan(t *testing.T, gdb *gorm.DB, explain string) []string {
	t.Helper()
	var plan []string
	tx := gdb.Begin()
	defer tx.Rollback()
	rows, err := tx.Raw(explain).Rows()
	if err != nil {
		t.Fatalf("%s: %v", explain, err)
	}
	defer func() { _ = rows.Close() }()
	cols, _ := rows.Columns()
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		parts := make([]string, len(vals))
		for i, v := range vals {
			if b, ok := v.([]byte); ok {
				v = string(b)
			}
			parts[i] = fmt.Sprint(v)
		}
		plan = append(plan, strings.Join(parts, " | "))
	}
	return plan
}

// perfRun runs stmt in a transaction that is rolled back and returns its time and the rows it read
// (a SELECT or WITH statement, every row fetched) or changed.
func perfRun(t *testing.T, gdb *gorm.DB, stmt string) (time.Duration, int64) {
	t.Helper()
	tx := gdb.Begin()
	defer tx.Rollback()
	start := time.Now()
	upper := strings.ToUpper(stmt)
	if !strings.HasPrefix(upper, "SELECT") && !strings.HasPrefix(upper, "WITH") {
		res := tx.Exec(stmt)
		if res.Error != nil {
			t.Fatalf("%s: %v", stmt, res.Error)
		}
		return time.Since(start), res.RowsAffected
	}
	rows, err := tx.Raw(stmt).Rows()
	if err != nil {
		t.Fatalf("%s: %v", stmt, err)
	}
	defer func() { _ = rows.Close() }()
	var count int64
	for rows.Next() {
		count++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return time.Since(start), count
}

// BenchmarkLargeBuild rebuilds the closure rows of the data set with BuildFromParents and Rebuild;
// the result is the tree the data set already holds.
func BenchmarkLargeBuild(b *testing.B) {
	nodes, files := perfSizes(b)
	for _, db := range perfDBs(b, nodes, files) {
		b.Run(db.name, func(b *testing.B) {
			s := perfData(b, db.name, db.open, nodes, files)
			links := make([]closuretree.ParentLink, s.nodes)
			for i := range links {
				id := uint(i + 1)
				links[i] = closuretree.ParentLink{NodeID: id, ParentID: perfParent(id)}
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := s.ct.BuildFromParents(context.Background(), perfTenant, links, closuretree.Rebuild()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkLarge(b *testing.B) {
	nodes, files := perfSizes(b)
	ctx := context.Background()
	for _, db := range perfDBs(b, nodes, files) {
		b.Run(db.name, func(b *testing.B) {
			s := perfData(b, db.name, db.open, nodes, files)
			ct := s.ct
			run := func(name string, fn func(b *testing.B) int) {
				b.Run(name, func(b *testing.B) {
					b.ReportAllocs()
					rows := 0
					for b.Loop() {
						rows = fn(b)
					}
					b.ReportMetric(float64(rows), "rows")
				})
			}
			must := func(b *testing.B, err error) {
				if err != nil {
					b.Fatal(err)
				}
			}

			run("GetNode", func(b *testing.B) int {
				var n perfTag
				must(b, ct.GetNode(ctx, s.deep, perfTenant, &n))
				return 1
			})
			run("Ancestors", func(b *testing.B) int {
				var items []perfTag
				must(b, ct.Ancestors(ctx, s.deep, perfTenant, &items))
				return len(items)
			})
			run("ChildCounts/1000", func(b *testing.B) int {
				ids := make([]uint, 1000)
				for i := range ids {
					ids[i] = s.level4 + uint(i)
				}
				c, err := ct.ChildCounts(ctx, ids, perfTenant)
				must(b, err)
				return len(c)
			})
			for _, target := range []struct {
				name string
				id   uint
			}{{"level3", s.level3}, {"level2", s.level2}, {"level1", s.level1}, {"all", 0}} {
				run("Descendants/"+target.name, func(b *testing.B) int {
					var items []*perfTag
					must(b, ct.Descendants(ctx, target.id, 0, perfTenant, &items))
					return len(items)
				})
				run("DescendantsFlat/"+target.name, func(b *testing.B) int {
					var items []perfTagFlat
					must(b, ct.Descendants(ctx, target.id, 0, perfTenant, &items))
					return len(items)
				})
				run("DescendantIds/"+target.name, func(b *testing.B) int {
					ids, err := ct.DescendantIds(ctx, target.id, 0, perfTenant)
					must(b, err)
					return len(ids)
				})
				run("DescendantIdsPrune/"+target.name, func(b *testing.B) int {
					ids, err := ct.DescendantIds(ctx, target.id, 0, perfTenant, closuretree.Filter(closuretree.NotNull("kind")))
					must(b, err)
					return len(ids)
				})
				run("TreeDescendants/"+target.name, func(b *testing.B) int {
					var items []*perfTag
					must(b, ct.TreeDescendants(ctx, target.id, 0, perfTenant, &items))
					return len(items)
				})
				run("TreeDescendantsIds/"+target.name, func(b *testing.B) int {
					tree, err := ct.TreeDescendantsIds(ctx, target.id, 0, perfTenant)
					must(b, err)
					return countTree(tree)
				})
				run("GetLeaves/"+target.name, func(b *testing.B) int {
					var fs []perfFile
					must(b, ct.GetLeaves(ctx, &fs, target.id, 0, perfTenant, closuretree.NoPreload()))
					return len(fs)
				})
				run("SubtreeIDsCount/"+target.name, func(b *testing.B) int {
					sub, err := ct.SubtreeIDs(perfTenant, []uint{target.id})
					must(b, err)
					var n int64
					must(b, s.gdb.WithContext(ctx).Model(&perfFile{}).
						Where("id IN (SELECT perf_file_id FROM perf_file_tags WHERE perf_tag_node_id IN (?))", sub).
						Count(&n).Error)
					return int(n)
				})
				// the files under the tag, leaving out the subtrees of tags of the kind "size"
				run("SubtreeIDsCountPrune/"+target.name, func(b *testing.B) int {
					sub, err := ct.SubtreeIDs(perfTenant, []uint{target.id}, closuretree.Filter(closuretree.In("kind",
						"classification", "colour", "year", "camera", "place", "person", "event")))
					must(b, err)
					var n int64
					must(b, s.gdb.WithContext(ctx).Model(&perfFile{}).
						Where("id IN (SELECT perf_file_id FROM perf_file_tags WHERE perf_tag_node_id IN (?))", sub).
						Count(&n).Error)
					return int(n)
				})
			}
			run("GetLeavesPreload/level3", func(b *testing.B) int {
				var fs []perfFile
				must(b, ct.GetLeaves(ctx, &fs, s.level3, 0, perfTenant))
				return len(fs)
			})
			run("GetOrAdd/existing", func(b *testing.B) int {
				item := perfTag{Name: "tag" + strconv.FormatUint(uint64(perfFirstChild(s.level3)), 10)}
				_, err := ct.GetOrAdd(ctx, &item, s.level3, perfTenant, []string{"Name"})
				must(b, err)
				return 1
			})
			run("GetOrAdd/existingRoot", func(b *testing.B) int {
				item := perfTag{Name: "tag5"}
				_, err := ct.GetOrAdd(ctx, &item, 0, perfTenant, []string{"Name"})
				must(b, err)
				return 1
			})
			run("GetOrAdd/new", func(b *testing.B) int {
				item := perfTag{Name: "brand-new"}
				created, err := ct.GetOrAdd(ctx, &item, s.level3, perfTenant, []string{"Name"})
				must(b, err)
				if !created {
					b.Fatal("not created")
				}
				must(b, ct.DeleteRecurse(ctx, item.NodeId, perfTenant))
				return 1
			})
			run("AddDeleteDeep", func(b *testing.B) int {
				item := perfTag{Name: "new"}
				must(b, ct.Add(ctx, &item, &s.deep, nil, perfTenant))
				must(b, ct.DeleteRecurse(ctx, item.NodeId, perfTenant))
				return 1
			})
			run("MoveLevel4AndBack", func(b *testing.B) int {
				from, to := perfParent(s.level4), s.level4+1
				must(b, ct.Update(ctx, s.level4, nil, &to, nil, perfTenant))
				must(b, ct.Update(ctx, s.level4, nil, &from, nil, perfTenant))
				return 1
			})
		})
	}
}
