// Package api adapts the shared CIMIS client to the legacy binary store.
package api

import (
	"fmt"
	"strconv"
	"time"

	"github.com/dl-alexandre/agweather-go/cimis"
	"github.com/dl-alexandre/cimis-tsdb/types"
)

type Client = cimis.Client
type DailyDataRecord = cimis.DailyDataRecord
type HourlyDataRecord = cimis.HourlyDataRecord
type MeasurementValue = cimis.MeasurementValue

var (
	NewClient       = cimis.NewClient
	ParseCIMISDate  = cimis.ParseCIMISDate
	FormatCIMISDate = cimis.FormatCIMISDate
)

const (
	// EpochYear is the base year for timestamp encoding (matches cimis-tsdb).
	EpochYear = 1985
)

// Epoch is the reference time for timestamp calculations.
var Epoch = time.Date(EpochYear, 1, 1, 0, 0, 0, 0, time.UTC)

// MinimalMeasurementValue is a low-allocation version for JSON decode.
// Uses float64 directly to avoid string allocations.
type MinimalMeasurementValue struct {
	Value float64 `json:"Value,string"`
	Qc    string  `json:"Qc"`
}

// MinimalDailyRecord contains only fields we actually store for low-allocation decode.
type MinimalDailyRecord struct {
	Date          string                   `json:"Date"`
	DayAirTmpAvg  *MinimalMeasurementValue `json:"DayAirTmpAvg,omitempty"`
	DayAsceEto    *MinimalMeasurementValue `json:"DayAsceEto,omitempty"`
	DayWindSpdAvg *MinimalMeasurementValue `json:"DayWindSpdAvg,omitempty"`
	DayRelHumAvg  *MinimalMeasurementValue `json:"DayRelHumAvg,omitempty"`
	DaySolRadAvg  *MinimalMeasurementValue `json:"DaySolRadAvg,omitempty"`
	DayPrecip     *MeasurementValue        `json:"DayPrecip,omitempty"`
}

// ParseMeasurementValue safely parses a string value to float64.
func ParseMeasurementValue(mv *MeasurementValue) float64 {
	if mv == nil {
		return 0
	}
	val, err := strconv.ParseFloat(mv.Value, 64)
	if err != nil {
		return 0
	}
	return val
}

// HasQCFlag checks if a measurement has a QC flag indicating an issue.
func HasQCFlag(mv *MeasurementValue) bool {
	if mv == nil {
		return false
	}
	// QC flag " " means good data, anything else indicates an issue
	return mv.Qc != " " && mv.Qc != ""
}

// DailyObservation retains rain separately because the v1 TSDB binary layout
// has no precipitation column. Keep the original string to distinguish missing
// or malformed observations from a measured zero.
type DailyObservation struct {
	types.DailyRecord
	DayPrecip *MeasurementValue
}

type DailyObservations []DailyObservation

func (rows DailyObservations) Weather() []types.DailyRecord {
	records := make([]types.DailyRecord, len(rows))
	for i, row := range rows {
		records[i] = row.DailyRecord
	}
	return records
}

// ConvertDailyToRecords pairs the binary weather fields with daily rain.
func ConvertDailyToRecords(apiRecords []*DailyDataRecord, stationID uint16) DailyObservations {
	records := make(DailyObservations, 0, len(apiRecords))

	for _, apiRec := range apiRecords {
		date, err := time.Parse("2006-01-02", apiRec.Date)
		if err != nil {
			continue
		}

		record := types.DailyRecord{
			Timestamp:      types.TimeToDaysSinceEpoch(date),
			StationID:      stationID,
			Temperature:    types.ScaleTemperature(ParseMeasurementValue(apiRec.DayAirTmpAvg)),
			ET:             types.ScaleET(ParseMeasurementValue(apiRec.DayAsceEto)),
			WindSpeed:      types.ScaleWindSpeed(ParseMeasurementValue(apiRec.DayWindSpdAvg)),
			Humidity:       uint8(ParseMeasurementValue(apiRec.DayRelHumAvg)),
			SolarRadiation: uint8(ParseMeasurementValue(apiRec.DaySolRadAvg) * 10), // Scale to tenths
		}

		// Set QC flags if any measurements have issues
		if HasQCFlag(apiRec.DayAirTmpAvg) {
			record.QCFlags |= 0x01
		}
		if HasQCFlag(apiRec.DayAsceEto) {
			record.QCFlags |= 0x02
		}

		records = append(records, DailyObservation{DailyRecord: record, DayPrecip: apiRec.DayPrecip})
	}

	return records
}

// ConvertHourlyToRecords converts CIMIS API hourly records to our binary format.
func ConvertHourlyToRecords(apiRecords []*HourlyDataRecord, stationID uint16) []types.HourlyRecord {
	records := make([]types.HourlyRecord, 0, len(apiRecords))

	for _, apiRec := range apiRecords {
		date, err := time.Parse("2006-01-02", apiRec.Date)
		if err != nil {
			continue
		}

		// Parse hour (format is "HH:00")
		hour := 0
		if len(apiRec.Hour) >= 2 {
			hour, _ = strconv.Atoi(apiRec.Hour[:2])
		}

		timestamp := date.Add(time.Duration(hour) * time.Hour)

		record := types.HourlyRecord{
			Timestamp:      types.TimeToHoursSinceEpoch(timestamp),
			StationID:      stationID,
			Temperature:    types.ScaleTemperature(ParseMeasurementValue(apiRec.HlyAirTmp)),
			ET:             types.ScaleHourlyET(ParseMeasurementValue(apiRec.HlyAsceEto)),
			WindSpeed:      types.ScaleWindSpeed(ParseMeasurementValue(apiRec.HlyWindSpd)),
			WindDirection:  uint8(ParseMeasurementValue(apiRec.HlyWindDir) / 2),
			Humidity:       uint8(ParseMeasurementValue(apiRec.HlyRelHum)),
			SolarRadiation: uint16(ParseMeasurementValue(apiRec.HlySolRad)),
			Precipitation:  types.ScalePrecip(ParseMeasurementValue(apiRec.HlyPrecip)),
			VaporPressure:  types.ScaleVapor(ParseMeasurementValue(apiRec.HlyVapPres)),
		}

		// Set QC flags
		if HasQCFlag(apiRec.HlyAirTmp) {
			record.QCFlags |= 0x01
		}

		records = append(records, record)
	}

	return records
}

// parseDateYYYYMMDD parses "YYYY-MM-DD" format without time.Parse overhead.
// Returns year, month, day and ok flag. No allocations.
func parseDateYYYYMMDD(s string) (year, month, day int, ok bool) {
	if len(s) != 10 {
		return 0, 0, 0, false
	}
	// Expected: "2006-01-02"
	if s[4] != '-' || s[7] != '-' {
		return 0, 0, 0, false
	}
	year = (int(s[0]-'0')*1000 + int(s[1]-'0')*100 + int(s[2]-'0')*10 + int(s[3]-'0'))
	month = (int(s[5]-'0')*10 + int(s[6]-'0'))
	day = (int(s[8]-'0')*10 + int(s[9]-'0'))
	// Basic validation
	if year < 1985 || year > 2100 || month < 1 || month > 12 || day < 1 || day > 31 {
		return 0, 0, 0, false
	}
	return year, month, day, true
}

// daysSinceEpoch computes days since 1985-01-01 from YYYY-MM-DD components.
// Uses the same calculation as types.TimeToDaysSinceEpoch for consistency.
func daysSinceEpoch(year, month, day int) uint32 {
	t := time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC)
	return types.TimeToDaysSinceEpoch(t)
}

// ConvertDailyToRecordsFast converts daily records with manual date parsing.
// This is ~10x faster than time.Parse for the "YYYY-MM-DD" format.
func ConvertDailyToRecordsFast(apiRecords []*DailyDataRecord, stationID uint16) DailyObservations {
	records := make(DailyObservations, 0, len(apiRecords))

	for _, apiRec := range apiRecords {
		// Try manual parse first for performance (no allocations)
		year, month, day, ok := parseDateYYYYMMDD(apiRec.Date)
		var ts uint32
		if ok {
			ts = daysSinceEpoch(year, month, day)
		} else {
			// Fallback to time.Parse for edge cases
			date, err := time.Parse("2006-01-02", apiRec.Date)
			if err != nil {
				continue
			}
			ts = types.TimeToDaysSinceEpoch(date)
		}

		record := types.DailyRecord{
			Timestamp:      ts,
			StationID:      stationID,
			Temperature:    types.ScaleTemperature(ParseMeasurementValue(apiRec.DayAirTmpAvg)),
			ET:             types.ScaleET(ParseMeasurementValue(apiRec.DayAsceEto)),
			WindSpeed:      types.ScaleWindSpeed(ParseMeasurementValue(apiRec.DayWindSpdAvg)),
			Humidity:       uint8(ParseMeasurementValue(apiRec.DayRelHumAvg)),
			SolarRadiation: uint8(ParseMeasurementValue(apiRec.DaySolRadAvg) * 10),
		}

		// Set QC flags
		if HasQCFlag(apiRec.DayAirTmpAvg) {
			record.QCFlags |= 0x01
		}
		if HasQCFlag(apiRec.DayAsceEto) {
			record.QCFlags |= 0x02
		}

		records = append(records, DailyObservation{DailyRecord: record, DayPrecip: apiRec.DayPrecip})
	}

	return records
}

// ConvertHourlyToRecordsFast converts hourly records with manual date parsing.
func ConvertHourlyToRecordsFast(apiRecords []*HourlyDataRecord, stationID uint16) []types.HourlyRecord {
	records := make([]types.HourlyRecord, 0, len(apiRecords))

	for _, apiRec := range apiRecords {
		// Parse date with fast path
		year, month, day, ok := parseDateYYYYMMDD(apiRec.Date)
		var date time.Time
		if ok {
			date = time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC)
		} else {
			var err error
			date, err = time.Parse("2006-01-02", apiRec.Date)
			if err != nil {
				continue
			}
		}

		// Parse hour (format is "HH:00")
		hour := 0
		if len(apiRec.Hour) >= 2 {
			hour, _ = strconv.Atoi(apiRec.Hour[:2])
		}

		timestamp := date.Add(time.Duration(hour) * time.Hour)

		record := types.HourlyRecord{
			Timestamp:      types.TimeToHoursSinceEpoch(timestamp),
			StationID:      stationID,
			Temperature:    types.ScaleTemperature(ParseMeasurementValue(apiRec.HlyAirTmp)),
			ET:             types.ScaleHourlyET(ParseMeasurementValue(apiRec.HlyAsceEto)),
			WindSpeed:      types.ScaleWindSpeed(ParseMeasurementValue(apiRec.HlyWindSpd)),
			WindDirection:  uint8(ParseMeasurementValue(apiRec.HlyWindDir) / 2),
			Humidity:       uint8(ParseMeasurementValue(apiRec.HlyRelHum)),
			SolarRadiation: uint16(ParseMeasurementValue(apiRec.HlySolRad)),
			Precipitation:  types.ScalePrecip(ParseMeasurementValue(apiRec.HlyPrecip)),
			VaporPressure:  types.ScaleVapor(ParseMeasurementValue(apiRec.HlyVapPres)),
		}

		// Set QC flags
		if HasQCFlag(apiRec.HlyAirTmp) {
			record.QCFlags |= 0x01
		}

		records = append(records, record)
	}

	return records
}

// minimalToMeasurement converts a minimal measurement to standard format.
func minimalToMeasurement(min *MinimalMeasurementValue) *MeasurementValue {
	if min == nil {
		return nil
	}
	return &MeasurementValue{
		Value: fmt.Sprintf("%.2f", min.Value),
		Qc:    min.Qc,
		Unit:  "", // Unit not stored in minimal format
	}
}

// ConvertMinimalDailyToRecords converts minimal daily records directly to binary format.
// This avoids intermediate MeasurementValue allocations entirely.
func ConvertMinimalDailyToRecords(minRecords []MinimalDailyRecord, stationID uint16) DailyObservations {
	records := make(DailyObservations, 0, len(minRecords))

	for _, apiRec := range minRecords {
		// Fast date parse
		year, month, day, ok := parseDateYYYYMMDD(apiRec.Date)
		var ts uint32
		if ok {
			ts = daysSinceEpoch(year, month, day)
		} else {
			date, err := time.Parse("2006-01-02", apiRec.Date)
			if err != nil {
				continue
			}
			ts = types.TimeToDaysSinceEpoch(date)
		}

		// Extract values directly without intermediate structs
		var temp, et, wind, humidity, solar float64
		var qcFlags uint8

		if apiRec.DayAirTmpAvg != nil {
			temp = apiRec.DayAirTmpAvg.Value
			if apiRec.DayAirTmpAvg.Qc != " " && apiRec.DayAirTmpAvg.Qc != "" {
				qcFlags |= 0x01
			}
		}
		if apiRec.DayAsceEto != nil {
			et = apiRec.DayAsceEto.Value
			if apiRec.DayAsceEto.Qc != " " && apiRec.DayAsceEto.Qc != "" {
				qcFlags |= 0x02
			}
		}
		if apiRec.DayWindSpdAvg != nil {
			wind = apiRec.DayWindSpdAvg.Value
		}
		if apiRec.DayRelHumAvg != nil {
			humidity = apiRec.DayRelHumAvg.Value
		}
		if apiRec.DaySolRadAvg != nil {
			solar = apiRec.DaySolRadAvg.Value
		}

		record := types.DailyRecord{
			Timestamp:      ts,
			StationID:      stationID,
			Temperature:    types.ScaleTemperature(temp),
			ET:             types.ScaleET(et),
			WindSpeed:      types.ScaleWindSpeed(wind),
			Humidity:       uint8(humidity),
			SolarRadiation: uint8(solar * 10),
			QCFlags:        qcFlags,
		}

		records = append(records, DailyObservation{DailyRecord: record, DayPrecip: apiRec.DayPrecip})
	}

	return records
}
