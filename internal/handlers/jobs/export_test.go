package jobs

// ValidLabelKey and ValidLabelValue expose the label checks to the external
// test package, which compares them with apimachinery's.
var (
	ValidLabelKey   = validLabelKey
	ValidLabelValue = validLabelValue
)
