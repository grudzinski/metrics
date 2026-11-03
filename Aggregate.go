package metrics

// Aggregate is a set of values a metric keeps per series and per interval. Combine them with |.
// Each one is written as the field of its name: count, sum, avg, min, max, last.
type Aggregate uint8

const (
	// Count is the number of values added.
	Count Aggregate = 1 << iota
	// Sum is the sum of the values added.
	Sum
	// Avg is Sum divided by Count, truncated toward zero.
	Avg
	// Min is the smallest value added.
	Min
	// Max is the largest value added.
	Max
	// Last is the value added last.
	Last
)
