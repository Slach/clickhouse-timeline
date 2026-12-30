package utils

import (
	"fmt"
	"math"
)

func FormatReadable(value float64, digits uint64) string {
	magnitude := math.Abs(value)
	var divisor float64
	var suffix string
	switch {
	case magnitude >= 1e9:
		divisor, suffix = 1e9, "G"
	case magnitude >= 1e6:
		divisor, suffix = 1e6, "M"
	case magnitude >= 1e3:
		divisor, suffix = 1e3, "K"
	default:
		return fmt.Sprintf("%.1f", value)
	}

	scaled := value / divisor
	if divisor < 1e9 {
		maxBelowNextUnit := 1000 - math.Pow10(-int(digits))
		if math.Abs(scaled) > maxBelowNextUnit {
			scaled = math.Copysign(maxBelowNextUnit, scaled)
		}
	}
	return fmt.Sprintf("%.*f%s", int(digits), scaled, suffix)
}
