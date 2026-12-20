package api

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dl-alexandre/agweather-go/cimis"
	"github.com/dl-alexandre/cimis-tsdb/types"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestParseMeasurementValue(t *testing.T) {
	tests := []struct {
		name string
		mv   *MeasurementValue
		want float64
	}{
		{"nil", nil, 0},
		{"valid float", &MeasurementValue{Value: "23.5"}, 23.5},
		{"zero", &MeasurementValue{Value: "0"}, 0},
		{"negative", &MeasurementValue{Value: "-5.2"}, -5.2},
		{"empty string", &MeasurementValue{Value: ""}, 0},
		{"non-numeric", &MeasurementValue{Value: "abc"}, 0},
		{"with whitespace", &MeasurementValue{Value: " "}, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ParseMeasurementValue(tt.mv)
			if got != tt.want {
				t.Errorf("ParseMeasurementValue() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestHasQCFlag(t *testing.T) {
	tests := []struct {
		name string
		mv   *MeasurementValue
		want bool
	}{
		{"nil", nil, false},
		{"space (good data)", &MeasurementValue{Qc: " "}, false},
		{"empty (good data)", &MeasurementValue{Qc: ""}, false},
		{"R flag", &MeasurementValue{Qc: "R"}, true},
		{"Y flag", &MeasurementValue{Qc: "Y"}, true},
		{"any non-space", &MeasurementValue{Qc: "X"}, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := HasQCFlag(tt.mv)
			if got != tt.want {
				t.Errorf("HasQCFlag() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestParseDateYYYYMMDD(t *testing.T) {
	tests := []struct {
		input                        string
		wantYear, wantMonth, wantDay int
		wantOK                       bool
	}{
		{"2024-01-15", 2024, 1, 15, true},
		{"1985-01-01", 1985, 1, 1, true},
		{"2099-12-31", 2099, 12, 31, true},
		{"", 0, 0, 0, false},
		{"short", 0, 0, 0, false},
		{"2024/01/15", 0, 0, 0, false}, // wrong separator
		{"20240115xx", 0, 0, 0, false}, // wrong length ok but wrong format
		{"1984-01-01", 0, 0, 0, false}, // before epoch
		{"2101-01-01", 0, 0, 0, false}, // after 2100
		{"2024-13-01", 0, 0, 0, false}, // invalid month
		{"2024-00-01", 0, 0, 0, false}, // month 0
		{"2024-01-00", 0, 0, 0, false}, // day 0
		{"2024-01-32", 0, 0, 0, false}, // day 32
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			year, month, day, ok := parseDateYYYYMMDD(tt.input)
			if ok != tt.wantOK {
				t.Errorf("parseDateYYYYMMDD(%q) ok = %v, want %v", tt.input, ok, tt.wantOK)
				return
			}
			if ok {
				if year != tt.wantYear || month != tt.wantMonth || day != tt.wantDay {
					t.Errorf("parseDateYYYYMMDD(%q) = (%d, %d, %d), want (%d, %d, %d)",
						tt.input, year, month, day, tt.wantYear, tt.wantMonth, tt.wantDay)
				}
			}
		})
	}
}

func TestDaysSinceEpoch(t *testing.T) {
	// 1985-01-01 should be day 0
	d0 := daysSinceEpoch(1985, 1, 1)
	if d0 != 0 {
		t.Errorf("daysSinceEpoch(1985, 1, 1) = %d, want 0", d0)
	}

	// 1985-01-02 should be day 1
	d1 := daysSinceEpoch(1985, 1, 2)
	if d1 != 1 {
		t.Errorf("daysSinceEpoch(1985, 1, 2) = %d, want 1", d1)
	}

	// Days should increase monotonically
	prev := daysSinceEpoch(2020, 1, 1)
	for m := 1; m <= 12; m++ {
		cur := daysSinceEpoch(2020, m, 15)
		if cur <= prev && m > 1 {
			t.Errorf("daysSinceEpoch not monotonic: month %d (%d) <= previous (%d)", m, cur, prev)
		}
		prev = cur
	}
}

func TestConvertDailyToRecords(t *testing.T) {
	apiRecords := []*DailyDataRecord{
		{
			Date:          "2024-06-15",
			DayAirTmpAvg:  &MeasurementValue{Value: "25.3", Qc: " "},
			DayAsceEto:    &MeasurementValue{Value: "5.2", Qc: " "},
			DayWindSpdAvg: &MeasurementValue{Value: "3.1", Qc: " "},
			DayRelHumAvg:  &MeasurementValue{Value: "65", Qc: " "},
			DaySolRadAvg:  &MeasurementValue{Value: "2.5", Qc: " "},
		},
	}

	records := ConvertDailyToRecords(apiRecords, 2)

	if len(records) != 1 {
		t.Fatalf("got %d records, want 1", len(records))
	}

	r := records[0]
	if r.StationID != 2 {
		t.Errorf("StationID = %d, want 2", r.StationID)
	}
	if r.Timestamp == 0 {
		t.Error("Timestamp should be non-zero for 2024 date")
	}
	if r.Humidity != 65 {
		t.Errorf("Humidity = %d, want 65", r.Humidity)
	}
	if r.QCFlags != 0 {
		t.Errorf("QCFlags = %d, want 0 (all good data)", r.QCFlags)
	}
}

func TestConvertDailyToRecordsQCFlags(t *testing.T) {
	apiRecords := []*DailyDataRecord{
		{
			Date:         "2024-06-15",
			DayAirTmpAvg: &MeasurementValue{Value: "25.0", Qc: "R"}, // flagged
			DayAsceEto:   &MeasurementValue{Value: "5.0", Qc: "Y"},  // flagged
		},
	}

	records := ConvertDailyToRecords(apiRecords, 1)
	if len(records) != 1 {
		t.Fatalf("got %d records, want 1", len(records))
	}

	if records[0].QCFlags&0x01 == 0 {
		t.Error("expected temperature QC flag (0x01) to be set")
	}
	if records[0].QCFlags&0x02 == 0 {
		t.Error("expected ET QC flag (0x02) to be set")
	}
}

func TestConvertDailyToRecordsSkipsInvalidDates(t *testing.T) {
	apiRecords := []*DailyDataRecord{
		{Date: "invalid-date"},
		{Date: "2024-06-15", DayAirTmpAvg: &MeasurementValue{Value: "20.0", Qc: " "}},
	}

	records := ConvertDailyToRecords(apiRecords, 1)
	if len(records) != 1 {
		t.Errorf("got %d records, want 1 (invalid date should be skipped)", len(records))
	}
}

func TestConvertDailyToRecordsNilMeasurements(t *testing.T) {
	apiRecords := []*DailyDataRecord{
		{Date: "2024-06-15"}, // all measurements nil
	}

	records := ConvertDailyToRecords(apiRecords, 1)
	if len(records) != 1 {
		t.Fatalf("got %d records, want 1", len(records))
	}

	r := records[0]
	if r.Humidity != 0 {
		t.Errorf("Humidity = %d, want 0 for nil measurement", r.Humidity)
	}
	if r.QCFlags != 0 {
		t.Errorf("QCFlags = %d, want 0 for nil measurements", r.QCFlags)
	}
}

func TestConvertDailyToRecordsFast(t *testing.T) {
	apiRecords := []*DailyDataRecord{
		{
			Date:         "2024-06-15",
			DayAirTmpAvg: &MeasurementValue{Value: "25.3", Qc: " "},
			DayAsceEto:   &MeasurementValue{Value: "5.2", Qc: " "},
		},
	}

	standard := ConvertDailyToRecords(apiRecords, 2)
	fast := ConvertDailyToRecordsFast(apiRecords, 2)

	if len(standard) != len(fast) {
		t.Fatalf("record count mismatch: standard=%d, fast=%d", len(standard), len(fast))
	}

	if standard[0].Timestamp != fast[0].Timestamp {
		t.Errorf("timestamp mismatch: standard=%d, fast=%d", standard[0].Timestamp, fast[0].Timestamp)
	}
	if standard[0].Temperature != fast[0].Temperature {
		t.Errorf("temperature mismatch: standard=%d, fast=%d", standard[0].Temperature, fast[0].Temperature)
	}
	if standard[0].QCFlags != fast[0].QCFlags {
		t.Errorf("QCFlags mismatch: standard=%d, fast=%d", standard[0].QCFlags, fast[0].QCFlags)
	}
}

func TestConvertHourlyToRecords(t *testing.T) {
	apiRecords := []*HourlyDataRecord{
		{
			Date:      "2024-06-15",
			Hour:      "14:00",
			HlyAirTmp: &MeasurementValue{Value: "28.5", Qc: " "},
			HlyRelHum: &MeasurementValue{Value: "55", Qc: " "},
		},
	}

	records := ConvertHourlyToRecords(apiRecords, 5)

	if len(records) != 1 {
		t.Fatalf("got %d records, want 1", len(records))
	}

	r := records[0]
	if r.StationID != 5 {
		t.Errorf("StationID = %d, want 5", r.StationID)
	}
	if r.Humidity != 55 {
		t.Errorf("Humidity = %d, want 55", r.Humidity)
	}
}

func TestConvertHourlyToRecordsHourParsing(t *testing.T) {
	rec1 := []*HourlyDataRecord{{Date: "2024-06-15", Hour: "00:00"}}
	rec2 := []*HourlyDataRecord{{Date: "2024-06-15", Hour: "23:00"}}

	r1 := ConvertHourlyToRecords(rec1, 1)
	r2 := ConvertHourlyToRecords(rec2, 1)

	if len(r1) != 1 || len(r2) != 1 {
		t.Fatal("expected 1 record each")
	}

	// Hour 23 should have a later timestamp than hour 0 on the same day
	if r2[0].Timestamp <= r1[0].Timestamp {
		t.Errorf("hour 23 timestamp (%d) should be > hour 0 timestamp (%d)",
			r2[0].Timestamp, r1[0].Timestamp)
	}
}

func TestConvertHourlyToRecordsSkipsInvalidDateAndHandlesShortHour(t *testing.T) {
	apiRecords := []*HourlyDataRecord{
		{Date: "bad-date", Hour: "12:00", HlyAirTmp: &MeasurementValue{Value: "30.0", Qc: "R"}},
		{Date: "2024-06-15", Hour: "1", HlyAirTmp: &MeasurementValue{Value: "28.5", Qc: "R"}},
	}

	records := ConvertHourlyToRecords(apiRecords, 5)
	if len(records) != 1 {
		t.Fatalf("got %d records, want 1", len(records))
	}
	if records[0].StationID != 5 {
		t.Fatalf("StationID = %d, want 5", records[0].StationID)
	}
	if records[0].QCFlags&0x01 == 0 {
		t.Fatalf("expected hourly air temperature QC flag, got %d", records[0].QCFlags)
	}
}

func TestConvertMinimalDailyToRecords(t *testing.T) {
	minRecords := []MinimalDailyRecord{
		{
			Date:          "2024-06-15",
			DayAirTmpAvg:  &MinimalMeasurementValue{Value: 25.3, Qc: " "},
			DayAsceEto:    &MinimalMeasurementValue{Value: 5.2, Qc: " "},
			DayWindSpdAvg: &MinimalMeasurementValue{Value: 3.1, Qc: " "},
			DayRelHumAvg:  &MinimalMeasurementValue{Value: 65.0, Qc: " "},
			DaySolRadAvg:  &MinimalMeasurementValue{Value: 2.5, Qc: " "},
		},
	}

	records := ConvertMinimalDailyToRecords(minRecords, 2)

	if len(records) != 1 {
		t.Fatalf("got %d records, want 1", len(records))
	}

	r := records[0]
	if r.StationID != 2 {
		t.Errorf("StationID = %d, want 2", r.StationID)
	}
	if r.Humidity != 65 {
		t.Errorf("Humidity = %d, want 65", r.Humidity)
	}
	if r.QCFlags != 0 {
		t.Errorf("QCFlags = %d, want 0", r.QCFlags)
	}
}

func TestConvertMinimalDailyToRecordsQCFlags(t *testing.T) {
	minRecords := []MinimalDailyRecord{
		{
			Date:         "2024-06-15",
			DayAirTmpAvg: &MinimalMeasurementValue{Value: 25.0, Qc: "R"},
			DayAsceEto:   &MinimalMeasurementValue{Value: 5.0, Qc: "Y"},
		},
	}

	records := ConvertMinimalDailyToRecords(minRecords, 1)
	if len(records) != 1 {
		t.Fatalf("got %d records, want 1", len(records))
	}

	if records[0].QCFlags&0x01 == 0 {
		t.Error("expected temperature QC flag (0x01) to be set")
	}
	if records[0].QCFlags&0x02 == 0 {
		t.Error("expected ET QC flag (0x02) to be set")
	}
}

func TestConvertMinimalDailyToRecordsSkipsInvalidDateAndHandlesNilMeasurements(t *testing.T) {
	minRecords := []MinimalDailyRecord{
		{Date: "bad-date", DayAirTmpAvg: &MinimalMeasurementValue{Value: 25.0, Qc: "R"}},
		{Date: "2024-06-15"},
		{Date: "2101-01-02", DayAirTmpAvg: &MinimalMeasurementValue{Value: 24.5, Qc: " "}},
	}

	records := ConvertMinimalDailyToRecords(minRecords, 9)
	if len(records) != 2 {
		t.Fatalf("got %d records, want 2", len(records))
	}
	if records[0].StationID != 9 {
		t.Fatalf("StationID = %d, want 9", records[0].StationID)
	}
	if records[0].Temperature != 0 || records[0].QCFlags != 0 {
		t.Fatalf("nil measurements produced record %+v", records[0])
	}
	if records[1].Temperature == 0 {
		t.Fatalf("fallback date record was not populated: %+v", records[1])
	}
}

func TestFetchDailyDataStreamingHTTP(t *testing.T) {
	response := `{"Data":{"Providers":[{"Name":"CIMIS","Records":[{"Date":"2024-06-15","DayAirTmpAvg":{"Value":"25.0","Qc":" "},"DayAsceEto":{"Value":"5.0","Qc":" "}}]}]}}`

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/StationWeb/GetDataByStationNumber" {
			t.Errorf("path = %q, want /StationWeb/GetDataByStationNumber", r.URL.Path)
		}
		if got := r.Header.Get(cimis.SubscriptionKeyHeader); got != "test-key" {
			t.Errorf("%s = %q, want test-key", cimis.SubscriptionKeyHeader, got)
		}
		q := r.URL.Query()
		if q.Get("stationNbrs") != "2" {
			t.Errorf("stationNbrs = %q, want 2", q.Get("stationNbrs"))
		}
		if q.Get("startDate") != "2024-06-15" {
			t.Errorf("startDate = %q, want 2024-06-15", q.Get("startDate"))
		}
		if q.Get("isHourly") != "false" {
			t.Errorf("isHourly = %q, want false", q.Get("isHourly"))
		}

		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, response)
	}))
	defer server.Close()

	client := NewOptimizedClient("test-key")
	client.SetBaseURL(server.URL)

	records, _, err := client.FetchDailyDataStreaming(2, "06/15/2024", "06/16/2024")
	if err != nil {
		t.Fatalf("FetchDailyDataStreaming() error = %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("got %d records, want 1", len(records))
	}
	if records[0].StationID != 2 {
		t.Errorf("StationID = %d, want 2", records[0].StationID)
	}
}

func TestFetchDailyDataStreamingErrors(t *testing.T) {
	t.Run("request build error", func(t *testing.T) {
		client := NewOptimizedClient("test-key")
		client.SetBaseURL("://bad-url")

		if _, _, err := client.FetchDailyDataStreaming(2, "2024-06-15", "2024-06-16"); err == nil {
			t.Fatal("expected request build error")
		}
	})

	t.Run("transport error", func(t *testing.T) {
		client := NewOptimizedClient("test-key")
		client.httpClient = &http.Client{
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return nil, errors.New("network down")
			}),
		}

		if _, _, err := client.FetchDailyDataStreaming(2, "2024-06-15", "2024-06-16"); err == nil {
			t.Fatal("expected transport error")
		}
	})

	t.Run("http status error", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "bad gateway", http.StatusBadGateway)
		}))
		defer server.Close()

		client := NewOptimizedClient("test-key")
		client.SetBaseURL(server.URL)

		if _, _, err := client.FetchDailyDataStreaming(2, "2024-06-15", "2024-06-16"); err == nil {
			t.Fatal("expected status error")
		}
	})

	t.Run("decode error", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"Data":{"Providers":"bad"}}`)
		}))
		defer server.Close()

		client := NewOptimizedClient("test-key")
		client.SetBaseURL(server.URL)

		if _, _, err := client.FetchDailyDataStreaming(2, "2024-06-15", "2024-06-16"); err == nil {
			t.Fatal("expected decode error")
		}
	})
}

func TestNewOptimizedClientBufferPool(t *testing.T) {
	client := NewOptimizedClient("test-key")
	buf, ok := client.bufferPool.Get().([]byte)
	if !ok {
		t.Fatalf("buffer pool returned %T, want []byte", buf)
	}
	if len(buf) != readBufferSize {
		t.Fatalf("buffer len = %d, want %d", len(buf), readBufferSize)
	}
}

func TestStreamingToDailyRecordInvalidDateAndQC(t *testing.T) {
	client := NewOptimizedClient("test-key")

	invalid := client.streamingToDailyRecord(StreamingDailyRecord{Date: "bad-date"}, 2)
	if invalid != (types.DailyRecord{}) {
		t.Fatalf("invalid date record = %+v, want zero", invalid)
	}

	record := client.streamingToDailyRecord(StreamingDailyRecord{
		Date:       "2024-06-15",
		DayAsceEto: &MinimalMeasurementValue{Value: 5.0, Qc: "Y"},
	}, 2)
	if record.QCFlags&0x02 == 0 {
		t.Fatalf("expected ET QC flag to be set, got %d", record.QCFlags)
	}
}

func TestStreamingToDailyRecordFallbackDateAndFields(t *testing.T) {
	client := NewOptimizedClient("test-key")

	record := client.streamingToDailyRecord(StreamingDailyRecord{
		Date:          "2101-01-02",
		DayAirTmpAvg:  &MinimalMeasurementValue{Value: 25.5, Qc: "R"},
		DayAsceEto:    &MinimalMeasurementValue{Value: 5.2, Qc: " "},
		DayWindSpdAvg: &MinimalMeasurementValue{Value: 3.1, Qc: " "},
		DayRelHumAvg:  &MinimalMeasurementValue{Value: 64, Qc: " "},
		DaySolRadAvg:  &MinimalMeasurementValue{Value: 2.2, Qc: " "},
	}, 4)

	if record.StationID != 4 {
		t.Fatalf("StationID = %d, want 4", record.StationID)
	}
	if record.QCFlags&0x01 == 0 {
		t.Fatalf("expected air temperature QC flag, got %d", record.QCFlags)
	}
	if record.Humidity != 64 || record.SolarRadiation == 0 {
		t.Fatalf("record fields not populated: %+v", record)
	}
}

func TestStreamDecodeDailyErrors(t *testing.T) {
	client := NewOptimizedClient("test-key")

	tests := []struct {
		name string
		body string
	}{
		{"malformed json", `{`},
		{"token error", `{"Data":`},
		{"missing providers", `{"Data":{"Other":[]}}`},
		{"invalid providers", `{"Data":{"Providers":"bad"}}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := client.streamDecodeDaily(strings.NewReader(tt.body), 2); err == nil {
				t.Fatal("expected streamDecodeDaily error")
			}
		})
	}
}

func TestFetchMultipleStationsHTTP(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stationID := r.URL.Query().Get("stationNbrs")
		response := fmt.Sprintf(`{"Data":{"Providers":[{"Name":"CIMIS","Records":[{"Date":"2024-06-15","Station":%q,"DayAirTmpAvg":{"Value":"25.0","Qc":" "},"DayAsceEto":{"Value":"5.0","Qc":" "}}]}]}}`, stationID)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, response)
	}))
	defer server.Close()

	client := NewOptimizedClient("test-key")
	client.SetBaseURL(server.URL)

	results := client.FetchMultipleStations([]uint16{2, 3}, "2024-06-15", "2024-06-16", 1)
	if len(results) != 2 {
		t.Fatalf("got %d results, want 2", len(results))
	}
	for _, result := range results {
		if result.Error != nil {
			t.Fatalf("station %d error = %v", result.StationID, result.Error)
		}
		if len(result.Records) != 1 {
			t.Fatalf("station %d got %d records, want 1", result.StationID, len(result.Records))
		}
	}

	defaultPoolResults := client.FetchMultipleStations([]uint16{4}, "2024-06-15", "2024-06-16", 0)
	if len(defaultPoolResults) != 1 {
		t.Fatalf("default worker pool got %d results, want 1", len(defaultPoolResults))
	}
	if defaultPoolResults[0].Error != nil {
		t.Fatalf("default worker pool error = %v", defaultPoolResults[0].Error)
	}
}

func TestFetchMetricsString(t *testing.T) {
	metrics := &FetchMetrics{RecordsFetched: 3, BytesTransferred: 128}
	if got := metrics.String(); got == "" {
		t.Fatal("FetchMetrics.String() returned empty")
	}
}

func TestConvertHourlyToRecordsFast(t *testing.T) {
	apiRecords := []*HourlyDataRecord{
		{Date: "2024-06-15", Hour: "2300", HlyAirTmp: &MeasurementValue{Value: "28.5", Qc: "R"}},
		{Date: "bad-date", Hour: "0100", HlyAirTmp: &MeasurementValue{Value: "22.0", Qc: " "}},
	}

	records := ConvertHourlyToRecordsFast(apiRecords, 7)
	if len(records) != 1 {
		t.Fatalf("got %d records, want 1", len(records))
	}
	if records[0].StationID != 7 {
		t.Errorf("StationID = %d, want 7", records[0].StationID)
	}
	if records[0].QCFlags&0x01 == 0 {
		t.Error("expected air temperature QC flag to be set")
	}
}

func TestConvertDailyToRecordsFastFallbackAndQC(t *testing.T) {
	apiRecords := []*DailyDataRecord{
		{Date: "2024-06-15", DayAirTmpAvg: &MeasurementValue{Value: "25.0", Qc: "R"}, DayAsceEto: &MeasurementValue{Value: "5.0", Qc: "Y"}},
		{Date: "2101-01-02", DayAirTmpAvg: &MeasurementValue{Value: "26.0", Qc: " "}},
		{Date: "bad-date", DayAirTmpAvg: &MeasurementValue{Value: "20.0", Qc: " "}},
	}

	records := ConvertDailyToRecordsFast(apiRecords, 3)
	if len(records) != 2 {
		t.Fatalf("got %d records, want 2", len(records))
	}
	if records[0].StationID != 3 {
		t.Fatalf("StationID = %d, want 3", records[0].StationID)
	}
	if records[0].QCFlags&0x01 == 0 || records[0].QCFlags&0x02 == 0 {
		t.Fatalf("expected temp and ET QC flags, got %d", records[0].QCFlags)
	}
	if records[1].Temperature == 0 {
		t.Fatalf("fallback date record was not populated: %+v", records[1])
	}
}

func TestMinimalToMeasurement(t *testing.T) {
	if got := minimalToMeasurement(nil); got != nil {
		t.Fatalf("minimalToMeasurement(nil) = %+v, want nil", got)
	}

	got := minimalToMeasurement(&MinimalMeasurementValue{Value: 12.345, Qc: "R"})
	if got == nil {
		t.Fatal("minimalToMeasurement() returned nil")
	}
	if got.Value != "12.35" || got.Qc != "R" {
		t.Errorf("minimalToMeasurement() = %+v", got)
	}
}
