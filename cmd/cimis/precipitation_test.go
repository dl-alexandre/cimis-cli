package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dl-alexandre/agweather-go"
	"github.com/dl-alexandre/agweather-go/cdec"
	"github.com/dl-alexandre/cimis-cli/internal/api"
	"github.com/dl-alexandre/cimis-tsdb/types"
)

func mockDailyRain(t *testing.T) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		fmt.Fprint(w, `{"Data":{"Providers":[{"Records":[
          {"Date":"2026-12-14","DayPrecip":{"Value":"0","Qc":" ","Unit":"(mm)"}},
          {"Date":"2026-12-15","DayPrecip":{"Value":"5.6","Qc":"Y"},"DayAsceEto":{"Value":"2.0"}},
          {"Date":"2026-12-16","DayPrecip":{"Value":"","Qc":"M"}},
          {"Date":"2026-12-17","DayPrecip":{"Value":"0.1","Qc":"H"}},
          {"Date":"2026-12-18","DayPrecip":null},
          {"Date":"2026-12-19"}
        ]}]}}`)
	}))
	t.Cleanup(server.Close)
	installMockCIMISClients(t, server.URL)
	old := fetchGaugeRain
	t.Cleanup(func() { fetchGaugeRain = old })
	fetchGaugeRain = func(station string, start, end time.Time) (map[string]cdec.GaugeDay, error) {
		full := start.Format(time.DateOnly) == "2026-12-14" && end.Format(time.DateOnly) == "2026-12-19"
		single := start.Format(time.DateOnly) == "2026-12-16" && end.Equal(start)
		if station != "DR2" || !full && !single {
			t.Errorf("unexpected CDEC request %s %s %s", station, start, end)
		}
		return map[string]cdec.GaugeDay{
			"2026-12-14": {MM: 99}, "2026-12-15": {MM: 99},
			"2026-12-16": {MM: 4.572}, "2026-12-17": {MM: 0.254},
			"2026-12-18": {MM: 0}, "2026-12-19": {Flag: "reset"},
		}, nil
	}
}

func TestPrecipitationRoundTrip(t *testing.T) {
	mockDailyRain(t)
	for _, mode := range []string{"ingest", "fetch-streaming", "ingest-opt"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			args := []string{"--station", "263", "--year", "2026"}
			path := dailyPath(dir, 263, 2026)
			var err error
			switch mode {
			case "ingest":
				err = runIngest(dir, "key", args)
			case "fetch-streaming":
				err = runFetchStreaming(dir, "key", []string{"--stations", "263", "--year", "2026"})
			case "ingest-opt":
				err = runIngestOptimized(dir, "key", args)
				path = filepath.Join(dir, "stations", "263", "2026_optimized.zst")
			}
			if err != nil {
				t.Fatal(err)
			}
			days, err := loadRain(path)
			if err != nil {
				t.Fatal(err)
			}
			if len(days) != 6 {
				t.Fatalf("days %v", days)
			}
			for i, want := range []string{"0", "5.6", "4.572", "0.254", "0", ""} {
				r := days[fmt.Sprintf("2026-12-%d", 14+i)]
				if rainNumber(r.MM) != want || r.Source != []string{"CIMIS", "CIMIS", "CDEC", "CDEC", "CDEC", ""}[i] {
					t.Errorf("day %d: %+v", 14+i, r)
				}
			}
			if r := days["2026-12-17"]; r.Gauge != "DR2" || r.CIMISQC != "H" || rainNumber(r.CIMISMM) != "0.1" {
				t.Fatalf("lost provenance: %+v", r)
			}
			if d := days["2026-12-14"]; d.Anomaly != weather.GaugeDisagreement || rainNumber(d.GaugeMM) != "99" {
				t.Fatal(d)
			}
			if days["2026-12-19"].GaugeQC != "reset" {
				t.Fatal("lost reset flag")
			}
			if mode == "ingest-opt" {
				return
			}
			out := filepath.Join(dir, "rain.csv")
			if _, err := runExportOptions(dir, ExportCmd{Stations: "263", Start: "2026-12-14", End: "2026-12-19", Out: out, Format: "csv"}); err != nil {
				t.Fatal(err)
			}
			csv, err := os.ReadFile(out)
			if err != nil || !bytes.Contains(csv, []byte(",4.572,CDEC,,M,DR2,")) || !bytes.Contains(csv, []byte(",0,CIMIS,0,,DR2,,99,gauge_disagreement")) {
				t.Fatalf("export %s: %v", csv, err)
			}
			output := captureStdout(t, func() {
				if err := runQuery(dir, []string{"--station", "263", "--start", "2026-12-14", "--end", "2026-12-20"}); err != nil {
					t.Fatal(err)
				}
			})
			if !strings.Contains(output, "Rain=4.572mm (CDEC) CIMIS-QC=M CDEC=DR2") || !strings.Contains(output, "Rain=unknown") {
				t.Fatal(output)
			}
			if err := runIrrigationReportOptions(dir, IrrigationReportCmd{Station: 263, Start: "2026-12-14", End: "2026-12-19", CropCoefficient: 1, Out: out}); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(out)
			var report irrigationReport
			if err != nil || json.Unmarshal(data, &report) != nil || len(report.Daily) != 6 || report.Daily[2].Source != "CDEC" || report.NetIrrigationNeedMM != 2 || !bytes.Contains(data, []byte(`"precipitation_mm": null`)) {
				t.Fatalf("irrigation: %s %v", data, err)
			}
		})
	}
}

func TestRefreshLegacyRain(t *testing.T) {
	mockDailyRain(t)
	dir := t.TempDir()
	ts := types.TimeToDaysSinceEpoch(time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC))
	addDailyFixture(t, dir, 263, []types.DailyRecord{{StationID: 263, Timestamp: ts, ET: 432}})
	path := dailyPath(dir, 263, 2026)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if rain, err := loadRain(path); err != nil || rain != nil {
		t.Fatal("legacy rain should be unknown")
	}
	args := []string{"--station", "263", "--year", "2026", "--refresh-precip"}
	if err := runIngest(dir, "key", args); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("weather changed")
	}
	fetchGaugeRain = func(string, time.Time, time.Time) (map[string]cdec.GaugeDay, error) {
		return nil, errors.New("offline")
	}
	if err := runIngest(dir, "key", args); err != nil {
		t.Fatal(err)
	}
	rain, err := loadRain(path)
	if err != nil || len(rain) != 1 || rainNumber(rain["2026-12-16"].MM) != "4.572" {
		t.Fatalf("refresh lost rain: %v %v", rain, err)
	}
}

func TestRainFallbackUnavailable(t *testing.T) {
	old := fetchGaugeRain
	t.Cleanup(func() { fetchGaugeRain = old })
	calls := 0
	fetchGaugeRain = func(string, time.Time, time.Time) (map[string]cdec.GaugeDay, error) {
		calls++
		return nil, errors.New("offline")
	}
	rows := api.ConvertDailyToRecords([]*api.DailyDataRecord{
		{Date: "2026-12-15", DayPrecip: &api.MeasurementValue{Value: "0"}},
		{Date: "2026-12-16", DayPrecip: &api.MeasurementValue{Qc: "M"}},
	}, 263)
	collectRain(rows, "")
	if calls != 0 {
		t.Fatal("unexpected CDEC request for disabled station")
	}
	days := collectRain(rows, "DR2")
	if r := days["2026-12-16"]; calls != 1 || r.MM != nil || r.Source != "" || r.GaugeQC != "unavailable" || r.CIMISQC != "M" {
		t.Fatalf("missing day: %+v", r)
	}
	if r := days["2026-12-15"]; rainNumber(r.MM) != "0" || r.Source != "CIMIS" {
		t.Fatalf("dry day: %+v", r)
	}
}

func TestRainSelection(t *testing.T) {
	for _, m := range []*api.MeasurementValue{nil, {Value: ""}, {Value: "NaN"}, {Value: "-1"}, {Value: "---"}, {Value: "0", Qc: "M"}, {Value: "3", Unit: "in"}} {
		if cimisRain(m).MM != nil {
			t.Fatalf("accepted invalid observation: %+v", m)
		}
	}
	for _, tc := range []struct {
		station      uint16
		option, want string
	}{{263, "auto", "DR2"}, {2, "auto", ""}, {263, "off", ""}, {2, "xyz", "XYZ"}} {
		if g, err := rainGauge(tc.station, tc.option); err != nil || g != tc.want {
			t.Fatalf("mapping %v = %q %v", tc, g, err)
		}
	}
	if err := runFetchStreaming(t.TempDir(), "key", []string{"--stations", "2,263", "--cdec-station", "DR2"}); err == nil {
		t.Fatal("one explicit gauge for multiple stations")
	}
}

func TestDailyYearRange(t *testing.T) {
	now := time.Date(2026, 12, 20, 7, 59, 0, 0, time.UTC)
	for _, tc := range []struct {
		year int
		now  time.Time
		want string
	}{
		{2026, now, "2026-12-18"},
		{0, now.Add(time.Minute), "2026-12-19"},
		{2025, now, "2025-12-31"},
		{0, time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC), "2026-12-31"},
	} {
		first, last, err := dailyYearRange(tc.year, tc.now)
		if err != nil || last.Format(time.DateOnly) != tc.want || first.Format(time.DateOnly) != tc.want[:4]+"-01-01" {
			t.Fatalf("year %d on %v: %v to %v, %v", tc.year, tc.now, first, last, err)
		}
	}
	if _, _, err := dailyYearRange(2027, now); err == nil {
		t.Fatal("accepted future year")
	}
}

func TestScreenFallbackOnRefresh(t *testing.T) {
	mockDailyRain(t)
	prev := fetchObserverRain
	t.Cleanup(func() { fetchObserverRain = prev })
	fetchGaugeRain = func(string, time.Time, time.Time) (map[string]cdec.GaugeDay, error) {
		return map[string]cdec.GaugeDay{"2026-12-16": {MM: 25.654}}, nil
	}
	fetchObserverRain = func(id string, _, _ time.Time) (map[string]weather.Observation, error) {
		if id != "US1CADN0006" {
			t.Fatal(id)
		}
		z := 0.
		return map[string]weather.Observation{"2026-12-15": {MM: &z}, "2026-12-16": {MM: &z}, "2026-12-17": {MM: &z}}, nil
	}
	dir := t.TempDir()
	ts := types.TimeToDaysSinceEpoch(time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC))
	addDailyFixture(t, dir, 263, []types.DailyRecord{{StationID: 263, Timestamp: ts}})
	path := dailyPath(dir, 263, 2026)
	date := "2026-12-16"
	mm := 25.654
	if err := saveRain(path, dailyRain{date: {MM: &mm, Source: "CDEC"}}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := runIngest(dir, "key", []string{"--station", "263", "--year", "2026", "--refresh-precip"}); err != nil {
			t.Fatal(err)
		}
		days, err := loadRain(path)
		d := days[date]
		if err != nil || d.MM != nil || d.Source != "" || rainNumber(d.GaugeMM) != "25.654" || d.Anomaly != weather.DryObserverWindow {
			t.Fatalf("%+v %v", d, err)
		}
		fetchObserverRain = func(string, time.Time, time.Time) (map[string]weather.Observation, error) {
			return nil, errors.New("offline")
		}
	}
}
