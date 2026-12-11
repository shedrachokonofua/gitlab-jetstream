package pgcdc

import (
	"regexp"
	"strings"
	"testing"
)

// TestNoForbiddenSecretColumnsInContract strictly verifies DESIGN.md Section 5.2:
// NO secret, credential, token, PII email/IP, rendered HTML, or multi-MB diff column
// may EVER appear in TableSpecs() or generated bootstrap SQL.
func TestNoForbiddenSecretColumnsInContract(t *testing.T) {
	forbidden := ForbiddenColumns()
	specs := TableSpecs()

	specByTable := make(map[string]TableSpec, len(specs))
	for _, s := range specs {
		if len(s.Columns) == 0 {
			t.Errorf("table %q has empty column allowlist; explicit allowlist required", s.Name)
		}
		specByTable[s.Name] = s

		// Verify no table includes obviously secret column patterns.
		for _, col := range s.Columns {
			lower := strings.ToLower(col)
			if strings.Contains(lower, "encrypted") && lower != "is_encrypted" {
				t.Errorf("table %q includes forbidden encrypted column %q", s.Name, col)
			}
			if strings.Contains(lower, "password") || strings.Contains(lower, "secret") ||
				strings.Contains(lower, "token_digest") || strings.Contains(lower, "signing_token") ||
				strings.HasSuffix(lower, "_html") {
				t.Errorf("table %q includes forbidden sensitive/html column %q", s.Name, col)
			}
		}

		// Verify against explicit per-table forbidden list from Section 5.2.
		for _, badCol := range forbidden[s.Name] {
			for _, col := range s.Columns {
				if strings.EqualFold(col, badCol) {
					t.Errorf("SECURITY VIOLATION: forbidden column %s.%s found in publication allowlist", s.Name, badCol)
				}
			}
		}
	}

	// Verify BootstrapSQL never grants SELECT * and never mentions any forbidden column.
	sql, err := BootstrapSQL(BootstrapOptions{
		Role:        "gitlab_stream",
		Publication: "gitlab_stream_events",
		IncludeJobs: true,
	})
	if err != nil {
		t.Fatalf("BootstrapSQL failed: %v", err)
	}

	var nonCommentSQL strings.Builder
	for _, line := range strings.Split(sql, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}
		nonCommentSQL.WriteString(line)
		nonCommentSQL.WriteByte('\n')
	}
	stmtSQL := nonCommentSQL.String()
	if strings.Contains(stmtSQL, "SELECT *") || strings.Contains(stmtSQL, "ALL TABLES") {
		t.Fatalf("BootstrapSQL must only emit explicit column-level SELECT grants")
	}
	if !strings.Contains(sql, "publish_via_partition_root = true") {
		t.Fatalf("BootstrapSQL must enable publish_via_partition_root = true")
	}
	if !strings.Contains(sql, `public."p_ci_builds"`) {
		t.Fatalf("BootstrapSQL must include p_ci_builds when IncludeJobs=true")
	}
	if strings.Contains(sql, `"token_encrypted"`) {
		t.Fatalf("SECURITY VIOLATION: token_encrypted must never appear in BootstrapSQL")
	}
	if !strings.Contains(sql, `to_regclass('public."agent_activity_events"') IS NOT NULL`) {
		t.Fatalf("BootstrapSQL must guard Optional tables with to_regclass")
	}

	// Check every GRANT SELECT / publication clause per table against ForbiddenColumns.
	for table, badCols := range forbidden {
		re := regexp.MustCompile(`"` + regexp.QuoteMeta(table) + `"\s*\(([^)]+)\)`)
		matches := re.FindAllStringSubmatch(sql, -1)
		for _, m := range matches {
			colList := m[1]
			for _, badCol := range badCols {
				if strings.Contains(colList, `"`+badCol+`"`) {
					t.Errorf("SECURITY VIOLATION: forbidden column %q found in SQL for table %q: %s", badCol, table, colList)
				}
			}
		}
	}
}

func TestBootstrapSQLExcludeJobs(t *testing.T) {
	sql, err := BootstrapSQL(BootstrapOptions{
		Role:        "gitlab_stream",
		Publication: "gitlab_stream_events",
		IncludeJobs: false,
	})
	if err != nil {
		t.Fatalf("BootstrapSQL failed: %v", err)
	}
	if strings.Contains(sql, `"p_ci_builds"`) {
		t.Errorf("expected p_ci_builds to be excluded when IncludeJobs=false")
	}
}

func TestBootstrapSQLRejectsUnsafeIdents(t *testing.T) {
	if _, err := BootstrapSQL(BootstrapOptions{Role: "bad; DROP TABLE users;--"}); err == nil {
		t.Fatal("expected error for unsafe role identifier")
	}
	if _, err := BootstrapSQL(BootstrapOptions{Publication: "bad-pub"}); err == nil {
		t.Fatal("expected error for unsafe publication identifier")
	}
}
