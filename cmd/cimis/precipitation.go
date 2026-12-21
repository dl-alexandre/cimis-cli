package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/dl-alexandre/agweather-go"
	"github.com/dl-alexandre/agweather-go/cdec"
	"github.com/dl-alexandre/cimis-cli/internal/api"
	"github.com/dl-alexandre/cimis-tsdb/metadata"
	"github.com/dl-alexandre/cimis-tsdb/storage"
	"github.com/dl-alexandre/cimis-tsdb/types"
)

var fetchGaugeRain = cdec.FetchGaugeRain
var fetchObserverRain = weather.NewSources("").ObserverRain
var rainGauge = weather.DefaultCatalog().RainGauge
var cimisRain = weather.CIMISRain

type Rainfall = weather.Rainfall

type dailyRain map[string]Rainfall

func collectRain(rows api.DailyObservations, gauge string) dailyRain {
	days := make(dailyRain, len(rows))
	var first, last time.Time
	for _, row := range rows {
		day := api.Epoch.AddDate(0, 0, int(row.Timestamp))
		rain := cimisRain(row.DayPrecip)
		days[day.Format(time.DateOnly)] = rain
		if first.IsZero() || day.Before(first) {
			first = day
		}
		if day.After(last) {
			last = day
		}
	}
	if gauge == "" || first.IsZero() {
		return days
	}
	readings, err := fetchGaugeRain(gauge, first, last)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Warning: CDEC %s unavailable: %v\n", gauge, err)
	}
	// Check paired days too. Only large fallback candidates need NOAA.
	needsObserver := false
	for date, rain := range days {
		r, ok := readings[date]
		if err != nil {
			r.Flag = "unavailable"
		} else if !ok {
			r.Flag = "missing"
		}
		out := rain.WithGauge(gauge, r)
		days[date] = out
		needsObserver = needsObserver || weather.NeedsObserverCheck(rain.MM, out.GaugeMM)
	}
	var observers map[string]weather.Observation
	if needsObserver {
		if id := observerStation(rows[0].StationID, gauge); id != "" {
			obs, err := fetchObserverRain(id, first, last)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Warning: NOAA %s unavailable: %v\n", id, err)
			} else {
				observers = obs
			}
		}
	}
	count := 0
	for date, rain := range days {
		rain.Screen(date, observers)
		if rain.Anomaly != "" {
			count++
		}
		days[date] = rain
	}
	if count > 0 {
		fmt.Fprintf(os.Stderr, "Warning: %d precipitation anomalies for station %d. See precipitation_anomaly in the export.\n", count, rows[0].StationID)
	}
	return days
}

func observerStation(station uint16, gauge string) string {
	for _, site := range weather.DefaultCatalog() {
		primary, _ := site.Station(weather.CIMIS)
		secondary, _ := site.Station(weather.CDEC)
		if primary.ID == strconv.Itoa(int(station)) && secondary.ID == gauge {
			observer, _ := site.Station(weather.NOAA)
			return observer.ID
		}
	}
	return ""
}

func dailyPath(dir string, station uint16, year int) string {
	return filepath.Join(dir, "stations", fmt.Sprintf("%03d", station), fmt.Sprintf("%d_daily.zst", year))
}

// Keep the TSDB v1 chunk byte-compatible. Join the companion file by date,
// never by row position, so skipped days and older chunks remain safe.
func loadRain(chunk string) (dailyRain, error) {
	path := chunk + ".rain.json"
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var days dailyRain
	if err := json.Unmarshal(data, &days); err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	return days, nil
}

func saveRain(chunk string, days dailyRain) error {
	return writeAtomically(chunk+".rain.json", func(w io.Writer) error { return json.NewEncoder(w).Encode(days) })
}

// A stored year may cover just a few days. Only refresh those dates and
// preserve previously usable readings if either service has an outage.
func refreshRain(dir string, station uint16, year int, rows api.DailyObservations, gauge string) error {
	records, err := storage.NewChunkReader(dir).ReadDailyChunk(station, year)
	if err != nil {
		return fmt.Errorf("read existing daily chunk: %w", err)
	}
	path := dailyPath(dir, station, year)
	days, err := loadRain(path)
	if err != nil {
		return err
	}
	if days == nil {
		days = make(dailyRain)
	}
	stored := make(map[uint32]bool, len(records))
	for _, record := range records {
		stored[record.Timestamp] = true
	}
	matching := make(api.DailyObservations, 0, len(records))
	for _, row := range rows {
		if stored[row.Timestamp] {
			matching = append(matching, row)
		}
	}
	updated := 0
	for date, rain := range collectRain(matching, gauge) {
		previous := days[date]
		// A confirmed dry observer window can invalidate an older fallback.
		// Neither a transient outage nor a fallback can replace good CIMIS data.
		if previous.Source == weather.CIMIS && previous.MM != nil && rain.Source != weather.CIMIS {
			continue
		}
		if previous.MM != nil && rain.MM == nil && rain.Anomaly != weather.DryObserverWindow {
			continue
		}
		if previous.Anomaly == weather.DryObserverWindow && rain.Source != weather.CIMIS &&
			(rain.GaugeMM == nil || rain.Anomaly == weather.UnverifiedGauge) {
			continue
		}
		days[date] = rain
		updated++
	}
	if updated > 0 {
		if err := saveRain(path, days); err != nil {
			return err
		}
	}
	fmt.Printf("Refreshed precipitation for %d dates\n", updated)
	return nil
}

func storeDaily(store *metadata.Store, writer *storage.ChunkWriter, station uint16, year int, rows api.DailyObservations, gauge string) (*types.ChunkInfo, error) {
	rain := collectRain(rows, gauge)
	info, err := writer.WriteDailyChunk(station, year, rows.Weather())
	if err != nil {
		return nil, fmt.Errorf("failed to write chunk: %w", err)
	}
	if err := saveRain(info.FilePath, rain); err != nil {
		return nil, fmt.Errorf("save precipitation: %w", err)
	}
	if err := saveChunkMetadata(store, info); err != nil {
		return nil, fmt.Errorf("failed to save chunk metadata: %w", err)
	}
	return info, nil
}

func rainNumber(v *float64) string {
	if v == nil {
		return ""
	}
	return strconv.FormatFloat(*v, 'f', -1, 64)
}
