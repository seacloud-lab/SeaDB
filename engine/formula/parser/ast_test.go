package parser

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestConvertGeoLocation(t *testing.T) {
	cases := []struct {
		lat  float64
		lng  float64
		want string
	}{
		{
			lat:  0,
			lng:  0,
			want: "N0°0'0\", E0°0'0\"",
		},
		{
			lat:  36.789012,
			lng:  120.123456,
			want: "N36°47'20.4432\", E120°7'24.4416\"",
		},
	}

	for _, c := range cases {
		res, err := ConvertKindOtherToStr("geolocation", map[string]interface{}{
			"lng": c.lng,
			"lat": c.lat,
		}, map[string]interface{}{
			"geo_format": "lng_lat",
		})
		assert.NoError(t, err)
		assert.Equal(t, c.want, res)
	}
}
