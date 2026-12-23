package metrics_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

const deployDir = "../../deploy"

// The four ticket alerts (TRD §14.4); burn rate is a multi-window pair.
var requiredAlerts = []string{
	"TransferFailedBurnRateFast",
	"TransferFailedBurnRateSlow",
	"OutboxBacklogHigh",
	"DLQMessagesIncreasing",
	"ReconciliationMismatch",
	"ReconciliationDanglingTransfer",
}

// forbiddenLabels in a PromQL query mean a series explosion waiting to happen.
var forbiddenPromQL = regexp.MustCompile(`\b(transfer_id|account_id|event_id|user_id)\b`)

func TestDashboardsParse(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(deployDir, "grafana/dashboards/*.json"))
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	if len(files) != 5 {
		t.Fatalf("dashboard files = %d, want 5", len(files))
	}
	seen := map[string]bool{}
	for _, path := range files {
		raw, err := os.ReadFile(path) //nolint:gosec // fixed repo-relative glob, not user input
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		var dash struct {
			UID    string `json:"uid"`
			Title  string `json:"title"`
			Panels []struct {
				Targets []struct {
					Expr string `json:"expr"`
				} `json:"targets"`
			} `json:"panels"`
		}
		if err := json.Unmarshal(raw, &dash); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if dash.UID == "" || dash.Title == "" {
			t.Errorf("%s: missing uid or title", path)
		}
		if seen[dash.UID] {
			t.Errorf("%s: duplicate uid %q", path, dash.UID)
		}
		seen[dash.UID] = true
		if len(dash.Panels) == 0 {
			t.Errorf("%s: no panels", path)
		}
		for _, p := range dash.Panels {
			for _, target := range p.Targets {
				if forbiddenPromQL.MatchString(target.Expr) {
					t.Errorf("%s: query uses a high-cardinality label: %s", path, target.Expr)
				}
			}
		}
	}
}

func TestRuleFilesParseAndContainAlerts(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(deployDir, "prometheus/rules/*.yml"))
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	if len(files) == 0 {
		t.Fatal("no rule files")
	}
	found := map[string]bool{}
	for _, path := range files {
		raw, err := os.ReadFile(path) //nolint:gosec // fixed repo-relative glob, not user input
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		if len(strings.TrimSpace(string(raw))) == 0 {
			t.Errorf("%s is empty", path)
		}
		var doc struct {
			Groups []struct {
				Name  string `yaml:"name"`
				Rules []struct {
					Alert string `yaml:"alert"`
					Expr  string `yaml:"expr"`
				} `yaml:"rules"`
			} `yaml:"groups"`
		}
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if len(doc.Groups) == 0 {
			t.Errorf("%s has no groups", path)
		}
		for _, g := range doc.Groups {
			for _, r := range g.Rules {
				if r.Alert == "" || r.Expr == "" {
					t.Errorf("%s: rule with empty alert or expr", path)
				}
				if forbiddenPromQL.MatchString(r.Expr) {
					t.Errorf("%s: alert %s uses a high-cardinality label", path, r.Alert)
				}
				found[r.Alert] = true
			}
		}
	}
	for _, want := range requiredAlerts {
		if !found[want] {
			t.Errorf("alert %s not found", want)
		}
	}
}

func TestProvisioningDatasources(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(deployDir, "grafana/provisioning/datasources/datasources.yml"))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var doc struct {
		Datasources []struct {
			Name string `yaml:"name"`
			Type string `yaml:"type"`
			URL  string `yaml:"url"`
		} `yaml:"datasources"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse: %v", err)
	}
	types := map[string]bool{}
	for _, ds := range doc.Datasources {
		types[ds.Type] = true
	}
	if !types["prometheus"] || !types["tempo"] {
		t.Errorf("datasources = %v, want prometheus and tempo", types)
	}
}
