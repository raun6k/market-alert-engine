package marketdata

import (
	"encoding/json/v2"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"testing"

	"alertengine/app/indicator"
	"alertengine/platform/decode"
)

// TestIndicatorsMatchAPI compares our indicators with the API's on the same
// candles. It calls the real API, so it runs only with a key:
//
//	LIVE_API_KEY=demo go test ./app/marketdata -run MatchAPI -v
func TestIndicatorsMatchAPI(t *testing.T) {
	key := os.Getenv("LIVE_API_KEY")
	if key == "" {
		t.Skip("LIVE_API_KEY is not set")
	}
	client := &Client{HTTP: http.DefaultClient, BaseURL: "https://api.twelvedata.com", Key: key, Limiter: NewLimiter(610)}
	get := func(endpoint string, query url.Values) []map[string]string {
		t.Helper()
		query.Set("order", "asc")
		query.Set("timezone", "UTC")
		resp, err := client.Get(t.Context(), endpoint, query, User())
		if err != nil {
			t.Fatal(err)
		}
		var body struct {
			Values []map[string]string `json:"values"`
		}
		if err := json.Unmarshal(resp.Body, &body); err != nil {
			t.Fatal(err)
		}
		return body.Values
	}
	specs := []string{
		`{"name": "sma", "time_period": 20`, `{"name": "ema", "time_period": 50`, `{"name": "rsi", "time_period": 14`,
		`{"name": "roc", "time_period": 10`, `{"name": "macd"`, `{"name": "bbands"`,
	}
	for _, symbol := range []string{"EUR/USD", "BTC/USD"} {
		for _, interval := range []string{"1min", "5min", "1h", "1day"} {
			candles := get("time_series", url.Values{"symbol": {symbol}, "interval": {interval}, "outputsize": {"600"}})
			for _, text := range specs {
				node, err := decode.Parse([]byte(text + `, "interval": "` + interval + `"}`))
				if err != nil {
					t.Fatal(err)
				}
				spec, err := indicator.NewCatalogue().Parse(node)
				if err != nil {
					t.Fatal(err)
				}
				query := url.Values{"symbol": {symbol}, "interval": {interval}, "outputsize": {"20"}, "dp": {"11"}}
				for name, value := range spec.Args {
					query.Set(name, value)
				}
				want := map[string]map[string]string{}
				for _, row := range get(spec.Name, query) {
					want[row["datetime"]] = row
				}
				calc, worst, compared := spec.NewCalculator(), 0.0, 0
				for i, c := range candles {
					price, err := strconv.ParseFloat(c["close"], 64)
					if err != nil {
						t.Fatal(err)
					}
					calc.Push(price)
					if i == len(candles)-1 {
						break // still open, so it may have moved between the calls
					}
					for output, value := range want[c["datetime"]] {
						if output == "datetime" {
							continue
						}
						expected, err := strconv.ParseFloat(value, 64)
						if err != nil {
							t.Fatal(err)
						}
						got, _ := calc.Value(output)
						compared++
						// Lines that swing around zero have no useful relative
						// error, so measure those against the price.
						if scale := math.Abs(expected); spec.Name == "macd" || spec.Name == "roc" {
							worst = max(worst, math.Abs(got-expected)/max(scale, price/1e5))
						} else {
							worst = max(worst, math.Abs(got-expected)/scale)
						}
					}
				}
				t.Logf("%s %s: %d values, worst error %.4f%%", symbol, spec.Label(), compared, 100*worst)
				if compared == 0 || worst > 0.005 {
					t.Errorf("%s %s differs from the API by %.3f%%", symbol, spec.Label(), 100*worst)
				}
			}
		}
	}
}
