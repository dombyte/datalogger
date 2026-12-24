package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Regression: a point without function_code on a coil device could have any type and
// decoded single bits as numbers.
func TestEveryPointOfACoilDeviceIsABool(t *testing.T) {
	t.Parallel()
	coil := Point{Name: "a", Register: 1, Type: "bool", FunctionCode: functionCodeCoils}
	require.NoError(t, validateModbusPoints([]Point{coil, {Name: "b", Type: "bool"}}))
	err := validateModbusPoints([]Point{{Name: "b", Type: "int32", Count: 2}, coil})
	assert.ErrorContains(t, err, "points[0] b")
}
