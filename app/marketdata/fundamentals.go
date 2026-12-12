package marketdata

import (
	"maps"
	"slices"
)

// endpointCosts lists the endpoints a "field" may read and their price in
// credits. The track charges 1 for every call; Twelve Data's public price list
// says otherwise for some, and this is the only place to change.
var endpointCosts = map[string]int{
	"analyst_ratings/light":         1,
	"analyst_ratings/us_equities":   1,
	"balance_sheet":                 1,
	"balance_sheet/consolidated":    1,
	"cash_flow":                     1,
	"cash_flow/consolidated":        1,
	"dividends":                     1,
	"earnings":                      1,
	"earnings_estimate":             1,
	"eps_revisions":                 1,
	"eps_trend":                     1,
	"etfs/world":                    1,
	"etfs/world/composition":        1,
	"etfs/world/performance":        1,
	"etfs/world/risk":               1,
	"etfs/world/summary":            1,
	"fund_holders":                  1,
	"growth_estimates":              1,
	"income_statement":              1,
	"income_statement/consolidated": 1,
	"insider_transactions":          1,
	"institutional_holders":         1,
	"key_executives":                1,
	"market_cap":                    1,
	"mutual_funds/world":            1,
	"price_target":                  1,
	"profile":                       1,
	"quote":                         1,
	"recommendations":               1,
	"revenue_estimate":              1,
	"splits":                        1,
	"statistics":                    1,
}

func cost(endpoint string) int {
	if c, ok := endpointCosts[endpoint]; ok {
		return c
	}
	return 1
}

// FieldEndpoints returns the endpoints a "field" may read.
func FieldEndpoints() []string { return slices.Sorted(maps.Keys(endpointCosts)) }
