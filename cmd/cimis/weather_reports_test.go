package main

import (
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dl-alexandre/cimis-tsdb/metadata"
	"github.com/dl-alexandre/cimis-tsdb/storage"
	"github.com/dl-alexandre/cimis-tsdb/types"
)

func TestExportAndScheduleCommandsParse(t *testing.T) {
	tests := [][]string{
		{"export", "--stations", "2,5", "--start", "2024-06-01", "--end", "2024-06-30", "--format", "json"},
		{"schedule", "add", "morning", "--cron", "0 6 * * *", "--stations", "2", "--days-back", "3"},
		{"schedule", "run", "morning"},
	}
	for _, args := range tests {
		root := &CLI{}
		if _, err := parseCLI(root, args, io.Discard, io.Discard, func(int) {}); err != nil {
			t.Errorf("parseCLI(%v) error = %v", args, err)
		}
	}
}

func TestLocalWeatherExportAndIrrigationReport(t *testing.T) {
	dataDir := t.TempDir()
	start := time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC)
	addDailyFixture(t, dataDir, 2, []types.DailyRecord{
		{Timestamp: types.TimeToDaysSinceEpoch(start), StationID: 2, Temperature: 235, ET: 100, WindSpeed: 21, Humidity: 40, SolarRadiation: 55},
		{Timestamp: types.TimeToDaysSinceEpoch(start.AddDate(0, 0, 1)), StationID: 2, Temperature: 250, ET: 200, WindSpeed: 18, Humidity: 45, SolarRadiation: 60},
	})

	exportPath := filepath.Join(t.TempDir(), "weather.csv")
	rows, err := runExportOptions(dataDir, ExportCmd{
		Stations: "2", Start: "2024-06-01", End: "2024-06-02", Format: "csv", Out: exportPath,
	})
	if err != nil {
		t.Fatalf("runExportOptions() error = %v", err)
	}
	if rows != 2 {
		t.Fatalf("exported rows = %d, want 2", rows)
	}
	export, err := os.ReadFile(exportPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(export), "2024-06-01,23.5,1.00") || !strings.Contains(string(export), "2024-06-02,25.0,2.00") {
		t.Fatalf("export CSV missing converted weather data:\n%s", export)
	}

	reportPath := filepath.Join(t.TempDir(), "irrigation.json")
	err = runIrrigationReportOptions(dataDir, IrrigationReportCmd{
		Station: 2, Start: "2024-06-01", End: "2024-06-02", CropCoefficient: 1.5,
		EffectiveRainfallMM: 1.5, Out: reportPath,
	})
	if err != nil {
		t.Fatalf("runIrrigationReportOptions() error = %v", err)
	}
	reportJSON, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatal(err)
	}
	var report irrigationReport
	if err := json.Unmarshal(reportJSON, &report); err != nil {
		t.Fatal(err)
	}
	if report.Days != 2 || report.ReferenceETTotalMM != 3 || report.CropETTotalMM != 4.5 || report.NetIrrigationNeedMM != 3 {
		t.Fatalf("irrigation report totals = %+v", report)
	}
}

func TestScheduleDefinitionIsLocalAndValidated(t *testing.T) {
	dataDir := t.TempDir()
	cmd := &ScheduleAddCmd{Name: "morning", Cron: "0 6 * * 1-5", Stations: "2,5", DaysBack: 7, Format: "csv"}
	if err := cmd.Run(&Globals{DataDir: dataDir}); err != nil {
		t.Fatalf("ScheduleAddCmd.Run() error = %v", err)
	}
	schedule, err := readSchedule(dataDir, "morning")
	if err != nil {
		t.Fatal(err)
	}
	if schedule.Cron != "0 6 * * 1-5" || schedule.Stations != "2,5" || schedule.DaysBack != 7 {
		t.Fatalf("saved schedule = %+v", schedule)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "schedules", "morning.json")); err != nil {
		t.Fatalf("local schedule file missing: %v", err)
	}
	if err := validateCron("99 6 * * *"); err == nil {
		t.Fatal("validateCron accepted an out-of-range minute")
	}
	if _, err := schedulePath(dataDir, "../other"); err == nil {
		t.Fatal("schedulePath accepted a path traversal name")
	}
}

func TestSavedScheduleRunsOneLocalExport(t *testing.T) {
	dataDir := t.TempDir()
	outputTemplate := filepath.Join(t.TempDir(), "weather-{date}.csv")
	today := time.Now().UTC().Truncate(24 * time.Hour)
	addDailyFixture(t, dataDir, 2, []types.DailyRecord{{
		Timestamp: types.TimeToDaysSinceEpoch(today), StationID: 2, ET: 125,
	}})
	if err := writeSchedule(dataDir, weatherSchedule{
		Name: "daily", Cron: "0 6 * * *", Stations: "2", DaysBack: 1, Format: "csv", Out: outputTemplate,
	}); err != nil {
		t.Fatalf("writeSchedule() error = %v", err)
	}
	if err := (&ScheduleRunCmd{Name: "daily"}).Run(&Globals{DataDir: dataDir}); err != nil {
		t.Fatalf("ScheduleRunCmd.Run() error = %v", err)
	}
	outputPath := strings.ReplaceAll(outputTemplate, "{date}", today.Format("2006-01-02"))
	data, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("scheduled export was not written: %v", err)
	}
	if !strings.Contains(string(data), today.Format("2006-01-02")) || !strings.Contains(string(data), ",1.25,") {
		t.Fatalf("scheduled export contents = %s", data)
	}
}

func addDailyFixture(t *testing.T, dataDir string, station uint16, records []types.DailyRecord) {
	t.Helper()
	store, err := metadata.NewStore(filepath.Join(dataDir, "metadata.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	writer, err := storage.NewChunkWriter(dataDir, 1)
	if err != nil {
		t.Fatal(err)
	}
	chunkYear := time.Date(1985, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, int(records[0].Timestamp)).Year()
	chunk, err := writer.WriteDailyChunk(station, chunkYear, records)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SaveChunk(chunk); err != nil {
		t.Fatal(err)
	}
}

func TestScheduleAddRejectsJSONResponseBeforeSaving(t *testing.T) {
	if os.Getenv("CIMIS_TEST_SCHEDULE_JSON") == "1" {
		os.Args = []string{"cimis", "--output", "json", "schedule", "add", "morning", "--cron", "0 6 * * *", "--stations", "2"}
		main()
		return
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestScheduleAddRejectsJSONResponseBeforeSaving$")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "CIMIS_TEST_SCHEDULE_JSON=1")
	out, err := cmd.CombinedOutput()
	if err == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 2 || !strings.Contains(string(out), "does not declare JSON output") {
		t.Fatalf("expected a usage error before saving the schedule, got %v, %s", err, out)
	}
	if _, err := os.Stat(filepath.Join(dir, "data", "schedules", "morning.json")); !os.IsNotExist(err) {
		t.Fatalf("unexpected schedule file or stat error: %v", err)
	}
}
