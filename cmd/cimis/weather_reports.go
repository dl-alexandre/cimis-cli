package main

import (
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dl-alexandre/agweather-go"
	"github.com/dl-alexandre/cimis-cli/internal/api"
	"github.com/dl-alexandre/cimis-tsdb/metadata"
	"github.com/dl-alexandre/cimis-tsdb/storage"
	"github.com/dl-alexandre/cimis-tsdb/types"
)

type ExportCmd struct {
	Stations string `help:"Station IDs as CSV or ranges (for example 2,5 or 1-3)" name:"stations" required:""`
	Start    string `help:"First date to include (YYYY-MM-DD)" name:"start" required:""`
	End      string `help:"Last date to include (YYYY-MM-DD)" name:"end" required:""`
	Format   string `help:"Output format: csv or json" name:"format" default:"csv"`
	Out      string `help:"Write to a file instead of standard output" name:"out"`
}

func (c *ExportCmd) Run(globals *Globals) error {
	_, err := runExportOptions(globals.DataDir, *c)
	return err
}

type IrrigationReportCmd struct {
	Station             int     `help:"Station ID" name:"station" required:""`
	Start               string  `help:"First date to include (YYYY-MM-DD)" name:"start" required:""`
	End                 string  `help:"Last date to include (YYYY-MM-DD)" name:"end" required:""`
	CropCoefficient     float64 `help:"Crop coefficient applied to reference ET" name:"kc" default:"1"`
	EffectiveRainfallMM float64 `help:"Effective rainfall over the full period, in millimeters" name:"effective-rainfall-mm"`
	Out                 string  `help:"Write JSON report to a file instead of standard output" name:"out"`
}

func (c *IrrigationReportCmd) Run(globals *Globals) error {
	return runIrrigationReportOptions(globals.DataDir, *c)
}

type ScheduleCmd struct {
	Add    ScheduleAddCmd    `cmd:"" help:"Save a local recurring export definition"`
	List   ScheduleListCmd   `cmd:"" help:"List saved export definitions"`
	Run    ScheduleRunCmd    `cmd:"" help:"Run one saved export definition now"`
	Remove ScheduleRemoveCmd `cmd:"" help:"Remove a saved export definition"`
}

type ScheduleAddCmd struct {
	Name     string `arg:"" help:"Schedule name"`
	Cron     string `help:"Five-field cron expression for an external scheduler" name:"cron" required:""`
	Stations string `help:"Station IDs as CSV or ranges" name:"stations" required:""`
	DaysBack int    `help:"Number of recent days to export each run" name:"days-back" default:"7"`
	// This configures future files. Do not advertise it as a JSON response flag.
	Format string `help:"File format for future scheduled exports" name:"format" default:"csv"`
	Out    string `help:"Output path; {date} is replaced with the run date" name:"out"`
}

type ScheduleListCmd struct{}

type ScheduleRunCmd struct {
	Name string `arg:"" help:"Saved schedule name"`
}

type ScheduleRemoveCmd struct {
	Name string `arg:"" help:"Saved schedule name"`
}

type weatherSchedule struct {
	Name     string `json:"name"`
	Cron     string `json:"cron"`
	Stations string `json:"stations"`
	DaysBack int    `json:"days_back"`
	Format   string `json:"format"`
	Out      string `json:"out"`
}

type weatherExportRecord struct {
	Rainfall
	StationID        uint16  `json:"station_id"`
	Date             string  `json:"date"`
	TemperatureC     float64 `json:"temperature_c"`
	ReferenceETMM    float64 `json:"reference_et_mm"`
	WindSpeedMS      float64 `json:"wind_speed_m_s"`
	RelativeHumidity uint8   `json:"relative_humidity_percent"`
	SolarRadiationMJ float64 `json:"solar_radiation_mj_m2"`
}

type irrigationDay struct {
	Rainfall
	Date          string  `json:"date"`
	ReferenceETMM float64 `json:"reference_et_mm"`
	CropETMM      float64 `json:"crop_et_mm"`
}

type irrigationReport struct {
	StationID           uint16          `json:"station_id"`
	StartDate           string          `json:"start_date"`
	EndDate             string          `json:"end_date"`
	Days                int             `json:"days"`
	CropCoefficient     float64         `json:"crop_coefficient"`
	ReferenceETTotalMM  float64         `json:"reference_et_total_mm"`
	CropETTotalMM       float64         `json:"crop_et_total_mm"`
	EffectiveRainfallMM float64         `json:"effective_rainfall_mm"`
	NetIrrigationNeedMM float64         `json:"net_irrigation_need_mm"`
	Daily               []irrigationDay `json:"daily"`
}

func (c *ScheduleAddCmd) Run(globals *Globals) error {
	name := strings.TrimSpace(c.Name)
	if !validScheduleName(name) {
		return errors.New("schedule name must contain only letters, numbers, dots, underscores, or hyphens")
	}
	if err := validateCron(c.Cron); err != nil {
		return err
	}
	if c.DaysBack < 1 || c.DaysBack > 36500 {
		return errors.New("days-back must be between 1 and 36500")
	}
	format := strings.ToLower(strings.TrimSpace(c.Format))
	if format == "" {
		format = "csv"
	}
	if err := validateExportSettings(c.Stations, format); err != nil {
		return err
	}
	out := strings.TrimSpace(c.Out)
	if out == "" {
		out = filepath.Join("exports", name+"-{date}."+format)
	}
	if !filepath.IsAbs(out) {
		var err error
		out, err = filepath.Abs(filepath.Join(globals.DataDir, out))
		if err != nil {
			return fmt.Errorf("resolve schedule output path: %w", err)
		}
	}
	definition := weatherSchedule{
		Name: name, Cron: strings.TrimSpace(c.Cron), Stations: strings.TrimSpace(c.Stations),
		DaysBack: c.DaysBack, Format: format, Out: out,
	}
	if err := writeSchedule(globals.DataDir, definition); err != nil {
		return err
	}
	fmt.Printf("Saved local schedule %q. Add `cimis schedule run %s` to your scheduler to activate it.\n", name, name)
	return nil
}

func (ScheduleListCmd) Run(globals *Globals) error {
	schedules, err := readSchedules(globals.DataDir)
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(schedules, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(os.Stdout, string(data))
	return err
}

func (c *ScheduleRunCmd) Run(globals *Globals) error {
	definition, err := readSchedule(globals.DataDir, c.Name)
	if err != nil {
		return err
	}
	today := time.Now().UTC().Truncate(24 * time.Hour)
	start := today.AddDate(0, 0, 1-definition.DaysBack)
	options := ExportCmd{
		Stations: definition.Stations,
		Start:    start.Format("2006-01-02"),
		End:      today.Format("2006-01-02"),
		Format:   definition.Format,
		Out:      strings.ReplaceAll(definition.Out, "{date}", today.Format("2006-01-02")),
	}
	_, err = runExportOptions(globals.DataDir, options)
	return err
}

func (c *ScheduleRemoveCmd) Run(globals *Globals) error {
	path, err := schedulePath(globals.DataDir, c.Name)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove schedule %q: %w", c.Name, err)
	}
	return nil
}

func runExportOptions(dataDir string, options ExportCmd) (int, error) {
	stations, start, end, format, err := validateAndParseExport(options)
	if err != nil {
		return 0, err
	}
	rows := make([]weatherExportRecord, 0)
	for _, station := range stations {
		records, err := readDailyRecords(dataDir, uint16(station), start, end)
		if err != nil {
			return 0, err
		}
		for _, record := range records {
			date := api.Epoch.AddDate(0, 0, int(record.Timestamp))
			rows = append(rows, weatherExportRecord{
				Rainfall:  record.Rainfall,
				StationID: record.StationID, Date: date.Format("2006-01-02"),
				TemperatureC:     float64(record.Temperature) / 10,
				ReferenceETMM:    float64(record.ET) / 100,
				WindSpeedMS:      float64(record.WindSpeed) / 10,
				RelativeHumidity: record.Humidity,
				SolarRadiationMJ: float64(record.SolarRadiation) / 10,
			})
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Date == rows[j].Date {
			return rows[i].StationID < rows[j].StationID
		}
		return rows[i].Date < rows[j].Date
	})
	writer := func(w io.Writer) error { return writeWeatherExport(w, rows, format) }
	if strings.TrimSpace(options.Out) == "" || options.Out == "-" {
		return len(rows), writer(os.Stdout)
	}
	if err := writeAtomically(options.Out, writer); err != nil {
		return 0, err
	}
	fmt.Fprintf(os.Stdout, "Wrote %d weather records to %s\n", len(rows), options.Out)
	return len(rows), nil
}

func validateAndParseExport(options ExportCmd) ([]int, time.Time, time.Time, string, error) {
	if err := validateExportSettings(options.Stations, options.Format); err != nil {
		return nil, time.Time{}, time.Time{}, "", err
	}
	stations, err := parseExportStations(options.Stations)
	if err != nil {
		return nil, time.Time{}, time.Time{}, "", fmt.Errorf("invalid stations: %w", err)
	}
	start, err := parseReportDate(options.Start)
	if err != nil {
		return nil, time.Time{}, time.Time{}, "", fmt.Errorf("invalid start date: %w", err)
	}
	end, err := parseReportDate(options.End)
	if err != nil {
		return nil, time.Time{}, time.Time{}, "", fmt.Errorf("invalid end date: %w", err)
	}
	if end.Before(start) {
		return nil, time.Time{}, time.Time{}, "", errors.New("end date must not be before start date")
	}
	format := strings.ToLower(strings.TrimSpace(options.Format))
	if format == "" {
		format = "csv"
	}
	return stations, start, end, format, nil
}

func validateExportSettings(stations, format string) error {
	if strings.TrimSpace(stations) == "" {
		return errors.New("stations are required")
	}
	if _, err := parseExportStations(stations); err != nil {
		return fmt.Errorf("invalid stations: %w", err)
	}
	if format == "" {
		format = "csv"
	}
	if value := strings.ToLower(strings.TrimSpace(format)); value != "csv" && value != "json" {
		return errors.New("format must be csv or json")
	}
	return nil
}

func parseExportStations(input string) ([]int, error) {
	seen := make(map[int]bool)
	stations := make([]int, 0)
	for _, raw := range strings.Split(input, ",") {
		part := strings.TrimSpace(raw)
		if part == "" {
			return nil, errors.New("station list contains an empty item")
		}
		if strings.Contains(part, "-") {
			bounds := strings.Split(part, "-")
			if len(bounds) != 2 {
				return nil, fmt.Errorf("invalid station range %q", part)
			}
			start, startErr := strconv.Atoi(strings.TrimSpace(bounds[0]))
			end, endErr := strconv.Atoi(strings.TrimSpace(bounds[1]))
			if startErr != nil || endErr != nil {
				return nil, fmt.Errorf("invalid station range %q", part)
			}
			if start < 1 || end > 65535 || end < start {
				return nil, fmt.Errorf("station range %q must be ascending and within 1..65535", part)
			}
			for station := start; station <= end; station++ {
				if !seen[station] {
					stations = append(stations, station)
					seen[station] = true
				}
			}
			continue
		}
		station, err := strconv.Atoi(part)
		if err != nil || station < 1 || station > 65535 {
			return nil, fmt.Errorf("station ID %q must be within 1..65535", part)
		}
		if !seen[station] {
			stations = append(stations, station)
			seen[station] = true
		}
	}
	if len(stations) == 0 {
		return nil, errors.New("station list is empty")
	}
	sort.Ints(stations)
	return stations, nil
}

func parseReportDate(value string) (time.Time, error) {
	parsed, err := time.Parse("2006-01-02", strings.TrimSpace(value))
	if err != nil {
		return time.Time{}, err
	}
	return parsed.UTC(), nil
}

type storedDay struct {
	types.DailyRecord
	Rainfall
}

func readDailyRecords(dataDir string, station uint16, start, end time.Time) ([]storedDay, error) {
	store, err := metadata.NewStore(filepath.Join(dataDir, "metadata.sqlite3"))
	if err != nil {
		return nil, fmt.Errorf("open CIMIS metadata: %w", err)
	}
	defer store.Close()
	chunks, err := getChunksForYearRange(store, station, start.Year(), end.Year(), types.DataTypeDaily)
	if err != nil {
		return nil, fmt.Errorf("find daily chunks for station %d: %w", station, err)
	}
	reader := storage.NewChunkReader(dataDir)
	rows := make([]storedDay, 0)
	for _, chunk := range chunks {
		records, err := reader.ReadDailyChunk(station, chunk.Year)
		if err != nil {
			return nil, fmt.Errorf("read station %d year %d: %w", station, chunk.Year, err)
		}
		rain, err := loadRain(dailyPath(dataDir, station, chunk.Year))
		if err != nil {
			return nil, err
		}
		for _, record := range records {
			date := api.Epoch.AddDate(0, 0, int(record.Timestamp))
			if !date.Before(start) && !date.After(end) {
				rows = append(rows, storedDay{record, rain[date.Format(time.DateOnly)]})
			}
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Timestamp < rows[j].Timestamp })
	return rows, nil
}

func writeWeatherExport(w io.Writer, records []weatherExportRecord, format string) error {
	if format == "json" {
		encoder := json.NewEncoder(w)
		encoder.SetIndent("", "  ")
		return encoder.Encode(records)
	}
	cw := csv.NewWriter(w)
	if err := cw.Write([]string{"station_id", "date", "temperature_c", "reference_et_mm", "wind_speed_m_s", "relative_humidity_percent", "solar_radiation_mj_m2",
		"precipitation_mm", "precipitation_source", "cimis_precipitation_mm", "cimis_precipitation_qc", "cdec_station", "cdec_precipitation_qc", "cdec_precipitation_mm", "precipitation_anomaly"}); err != nil {
		return err
	}
	for _, record := range records {
		row := []string{
			strconv.Itoa(int(record.StationID)), record.Date,
			strconv.FormatFloat(record.TemperatureC, 'f', 1, 64),
			strconv.FormatFloat(record.ReferenceETMM, 'f', 2, 64),
			strconv.FormatFloat(record.WindSpeedMS, 'f', 1, 64),
			strconv.Itoa(int(record.RelativeHumidity)),
			strconv.FormatFloat(record.SolarRadiationMJ, 'f', 1, 64),
			rainNumber(record.MM), record.Source, rainNumber(record.CIMISMM), record.CIMISQC, record.Gauge, record.GaugeQC, rainNumber(record.GaugeMM), record.Anomaly,
		}
		if err := cw.Write(row); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

func runIrrigationReportOptions(dataDir string, options IrrigationReportCmd) error {
	if options.Station < 1 || options.Station > 65535 {
		return errors.New("station must be between 1 and 65535")
	}
	if math.IsNaN(options.CropCoefficient) || math.IsInf(options.CropCoefficient, 0) || options.CropCoefficient <= 0 {
		return errors.New("crop coefficient must be a finite value greater than zero")
	}
	if math.IsNaN(options.EffectiveRainfallMM) || math.IsInf(options.EffectiveRainfallMM, 0) || options.EffectiveRainfallMM < 0 {
		return errors.New("effective rainfall must be a finite non-negative value")
	}
	start, err := parseReportDate(options.Start)
	if err != nil {
		return fmt.Errorf("invalid start date: %w", err)
	}
	end, err := parseReportDate(options.End)
	if err != nil {
		return fmt.Errorf("invalid end date: %w", err)
	}
	if end.Before(start) {
		return errors.New("end date must not be before start date")
	}
	records, err := readDailyRecords(dataDir, uint16(options.Station), start, end)
	if err != nil {
		return err
	}
	if len(records) == 0 {
		return fmt.Errorf("no daily weather data found for station %d in the requested date range", options.Station)
	}
	report := irrigationReport{
		StationID: uint16(options.Station), StartDate: start.Format("2006-01-02"), EndDate: end.Format("2006-01-02"),
		Days: len(records), CropCoefficient: options.CropCoefficient, EffectiveRainfallMM: options.EffectiveRainfallMM,
		Daily: make([]irrigationDay, 0, len(records)),
	}
	for _, record := range records {
		date := api.Epoch.AddDate(0, 0, int(record.Timestamp))
		referenceET := float64(record.ET) / 100
		cropET := referenceET * options.CropCoefficient
		report.ReferenceETTotalMM += referenceET
		report.Daily = append(report.Daily, irrigationDay{
			Rainfall: record.Rainfall,
			Date:     date.Format("2006-01-02"), ReferenceETMM: referenceET, CropETMM: cropET,
		})
	}
	estimate, err := weather.CalculateIrrigation(report.ReferenceETTotalMM, options.CropCoefficient, options.EffectiveRainfallMM)
	if err != nil {
		return err
	}
	report.CropETTotalMM = estimate.CropETMM
	report.NetIrrigationNeedMM = estimate.NetNeedMM
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if strings.TrimSpace(options.Out) == "" || options.Out == "-" {
		_, err = os.Stdout.Write(data)
		return err
	}
	if err := writeAtomically(options.Out, func(w io.Writer) error { _, err := w.Write(data); return err }); err != nil {
		return err
	}
	fmt.Fprintf(os.Stdout, "Wrote irrigation report for station %d to %s\n", options.Station, options.Out)
	return nil
}

func writeAtomically(path string, write func(io.Writer) error) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("create output directory: %w", err)
	}
	file, err := os.CreateTemp(dir, ".cimis-export-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary output: %w", err)
	}
	tmp := file.Name()
	defer os.Remove(tmp)
	if err := write(file); err != nil {
		_ = file.Close()
		return fmt.Errorf("write export: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync export: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close export: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("replace output file: %w", err)
	}
	return nil
}

func writeSchedule(dataDir string, definition weatherSchedule) error {
	path, err := schedulePath(dataDir, definition.Name)
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(definition, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return writeAtomically(path, func(w io.Writer) error { _, err := w.Write(data); return err })
}

func readSchedule(dataDir, name string) (weatherSchedule, error) {
	path, err := schedulePath(dataDir, name)
	if err != nil {
		return weatherSchedule{}, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return weatherSchedule{}, fmt.Errorf("read schedule %q: %w", name, err)
	}
	var definition weatherSchedule
	if err := json.Unmarshal(data, &definition); err != nil {
		return weatherSchedule{}, fmt.Errorf("decode schedule %q: %w", name, err)
	}
	if err := validateCron(definition.Cron); err != nil {
		return weatherSchedule{}, fmt.Errorf("invalid schedule %q cron: %w", name, err)
	}
	if definition.DaysBack < 1 || definition.DaysBack > 36500 {
		return weatherSchedule{}, fmt.Errorf("invalid schedule %q days-back", name)
	}
	if err := validateExportSettings(definition.Stations, definition.Format); err != nil {
		return weatherSchedule{}, fmt.Errorf("invalid schedule %q export: %w", name, err)
	}
	if strings.TrimSpace(definition.Out) == "" {
		return weatherSchedule{}, fmt.Errorf("invalid schedule %q: output path is empty", name)
	}
	return definition, nil
}

func readSchedules(dataDir string) ([]weatherSchedule, error) {
	dir := filepath.Join(dataDir, "schedules")
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return []weatherSchedule{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("list schedules: %w", err)
	}
	schedules := make([]weatherSchedule, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, fmt.Errorf("read schedule %s: %w", entry.Name(), err)
		}
		var definition weatherSchedule
		if err := json.Unmarshal(data, &definition); err != nil {
			return nil, fmt.Errorf("decode schedule %s: %w", entry.Name(), err)
		}
		schedules = append(schedules, definition)
	}
	sort.Slice(schedules, func(i, j int) bool { return schedules[i].Name < schedules[j].Name })
	return schedules, nil
}

func schedulePath(dataDir, name string) (string, error) {
	if !validScheduleName(strings.TrimSpace(name)) {
		return "", errors.New("invalid schedule name")
	}
	return filepath.Join(dataDir, "schedules", name+".json"), nil
}

func validScheduleName(name string) bool {
	if name == "" || name == "." || name == ".." {
		return false
	}
	for _, r := range name {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '_' || r == '-' {
			continue
		}
		return false
	}
	return true
}

func validateCron(expression string) error {
	fields := strings.Fields(expression)
	if len(fields) != 5 {
		return errors.New("cron must use five fields: minute hour day-of-month month day-of-week")
	}
	ranges := [][2]int{{0, 59}, {0, 23}, {1, 31}, {1, 12}, {0, 7}}
	for i, field := range fields {
		if err := validateCronField(field, ranges[i][0], ranges[i][1]); err != nil {
			return fmt.Errorf("invalid cron field %d: %w", i+1, err)
		}
	}
	return nil
}

func validateCronField(field string, min, max int) error {
	for _, part := range strings.Split(field, ",") {
		if part == "" {
			return errors.New("empty list item")
		}
		base := part
		if pieces := strings.Split(part, "/"); len(pieces) > 1 {
			if len(pieces) != 2 {
				return errors.New("invalid step")
			}
			step, err := strconv.Atoi(pieces[1])
			if err != nil || step < 1 {
				return errors.New("step must be a positive integer")
			}
			base = pieces[0]
		}
		if base == "*" {
			continue
		}
		values := strings.Split(base, "-")
		if len(values) > 2 {
			return errors.New("invalid range")
		}
		low, err := strconv.Atoi(values[0])
		if err != nil || low < min || low > max {
			return fmt.Errorf("value must be between %d and %d", min, max)
		}
		if len(values) == 2 {
			high, err := strconv.Atoi(values[1])
			if err != nil || high < low || high > max {
				return errors.New("range end must be within the field and no lower than its start")
			}
		}
	}
	return nil
}
